// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.connector.iceberg;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.LocalTimeBounds;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.BoolLiteral;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LargeInPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperatorVisitor;
import com.starrocks.sql.optimizer.operator.scalar.SubfieldOperator;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates;
import com.starrocks.sql.optimizer.rewrite.FunctionPreimage;
import com.starrocks.sql.optimizer.rule.tree.VariantPathRewriteRule;
import com.starrocks.thrift.TFunctionBinaryType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarbinaryType;
import com.starrocks.type.VarcharType;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.math.BigInteger;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.iceberg.expressions.Expressions.and;
import static org.apache.iceberg.expressions.Expressions.equal;
import static org.apache.iceberg.expressions.Expressions.greaterThan;
import static org.apache.iceberg.expressions.Expressions.greaterThanOrEqual;
import static org.apache.iceberg.expressions.Expressions.in;
import static org.apache.iceberg.expressions.Expressions.isNull;
import static org.apache.iceberg.expressions.Expressions.lessThan;
import static org.apache.iceberg.expressions.Expressions.lessThanOrEqual;
import static org.apache.iceberg.expressions.Expressions.not;
import static org.apache.iceberg.expressions.Expressions.notEqual;
import static org.apache.iceberg.expressions.Expressions.notIn;
import static org.apache.iceberg.expressions.Expressions.notNull;
import static org.apache.iceberg.expressions.Expressions.or;
import static org.apache.iceberg.expressions.Expressions.startsWith;

/**
 * Expressions currently supported in Iceberg, maps to StarRocks:
 * <p>
 * Supported predicate expressions are:
 * isNull ->IsNullPredicateOperator(..., false)
 * notNull ->IsNullPredicateOperator(..., true)
 * equal -> BinaryPredicateOperator(BinaryPredicateOperator.BinaryType.EQ, ..., ...)
 * notEqual -> BinaryPredicateOperator(BinaryPredicateOperator.BinaryType.NE, ..., ...)
 * lessThan -> BinaryPredicateOperator(BinaryPredicateOperator.BinaryType.LT, ..., ...)
 * lessThanOrEqual -> BinaryPredicateOperator(BinaryPredicateOperator.BinaryType.LE, ..., ...)
 * greaterThan -> BinaryPredicateOperator(BinaryPredicateOperator.BinaryType.GT, ..., ...)
 * greaterThanOrEqual -> BinaryPredicateOperator(BinaryPredicateOperator.BinaryType.GE, ..., ...)
 * in -> InPredicateOperator(..., ..., false)
 * notIn -> InPredicateOperator(..., ..., true)
 * startWith -> LikePredicateOperator(LikePredicateOperator.LikeType.LIKE, ..., "prefix%")
 * <p>
 * Supported expression operations are:
 * and -> CompoundPredicateOperator(and, ..., ...)
 * or -> CompoundPredicateOperator(or, ..., ...)
 * not -> CompoundPredicateOperator(not, ...)
 * <p>
 */

public class ScalarOperatorToIcebergExpr {
    private static final Logger LOG = LogManager.getLogger(ScalarOperatorToIcebergExpr.class);

    public Expression convert(List<ScalarOperator> operators, IcebergContext context) {
        return convert(operators, context, false);
    }

    public Expression convertStrict(List<ScalarOperator> operators, IcebergContext context) {
        return convert(operators, context, true);
    }

    public Expression convert(List<ScalarOperator> operators, IcebergContext context, boolean strict) {
        IcebergExprVisitor visitor = new IcebergExprVisitor();
        IcebergContext effectiveContext = strict && !context.isStrict()
                ? new IcebergContext(context.getSchema(), context.isInsideNot(), true)
                : context;
        List<Expression> expressions = Lists.newArrayList();
        ExclusionRanges exclusionRanges = null;
        OrNotEqualRanges orNotEqualRanges = null;
        for (ScalarOperator operator : operators) {
            Expression filterExpr = operator.accept(visitor, effectiveContext);
            if (filterExpr == null) {
                if (strict) {
                    LOG.debug("Strict mode: cannot convert operator {}", operator.debugString());
                    return null;
                }
                orNotEqualRanges = OrNotEqualRanges.collect(orNotEqualRanges, operator, visitor,
                        effectiveContext, true);
                continue;
            }

            try {
                Binder.bind(context.getSchema(), filterExpr, false);
                expressions.add(filterExpr);
                exclusionRanges = ExclusionRanges.collect(exclusionRanges, operator, effectiveContext);
                orNotEqualRanges = OrNotEqualRanges.collect(orNotEqualRanges, operator, visitor,
                        effectiveContext, false);
            } catch (ValidationException e) {
                if (strict) {
                    LOG.debug("Strict mode: bind failed, {}", operator.debugString());
                    return null;
                }
                LOG.error("binding to the table schema failed, cannot be pushed down scanOperator: {}",
                        operator.debugString());
            }
        }
        if (usePreimage(effectiveContext)) {
            // preimages that need several conjuncts together, e.g. year(c) = 2024 and month(c) = 3
            for (ScalarOperator derived : FunctionPreimage.deriveConjuncts(operators, resolver(effectiveContext))) {
                Expression expr = derived.accept(visitor, effectiveContext);
                if (expr == null) {
                    continue;
                }
                try {
                    Binder.bind(context.getSchema(), expr, false);
                    expressions.add(expr);
                } catch (ValidationException e) {
                    LOG.debug("binding the conjunct preimage {} failed", expr);
                }
            }
        }

        Expression result = expressions.stream().reduce(Expressions.alwaysTrue(), Expressions::and);
        result = exclusionRanges == null ? result : exclusionRanges.appendTo(result);
        result = orNotEqualRanges == null ? result : orNotEqualRanges.appendTo(result);
        int recovered = orNotEqualRanges == null ? 0 : orNotEqualRanges.recoveredPredicates;
        LOG.debug("Number of predicates pushed down / Total number of predicates: {}/{}",
                expressions.size() + recovered, operators.size());
        return result;
    }

    /**
     * The columns of {@code schema} a function preimage may be put on, see {@link FunctionPreimage}.
     */
    public static FunctionPreimage.ColumnResolver preimageResolver(Types.StructType schema) {
        return resolver(new IcebergContext(schema));
    }

    /**
     * Plain {@code column op constant} predicates implied by the function predicates of an Iceberg scan, for the BE
     * to prune row groups (Parquet statistics and page index) with: {@code year(c) = 2024} prunes Iceberg files
     * through the preimage above but no row group inside them, since the BE only prunes on a bare column. Only DATE
     * and DATETIME columns of the scan are handled; the bounds are local times, which is also how the BE reads a
     * timestamptz column. See {@link ExternalScanPredicates#forBeConjuncts}.
     */
    public static List<ScalarOperator> scanPreimages(List<ScalarOperator> conjuncts, Types.StructType schema,
                                                     Map<ColumnRefOperator, Column> colRefToColumn) {
        FunctionPreimage.ColumnResolver scan = ExternalScanPredicates.scanTemporalColumns(colRefToColumn);
        FunctionPreimage.ColumnResolver iceberg = preimageResolver(schema);
        return ExternalScanPredicates.forBeConjuncts(ExternalScanPredicates.Connector.ICEBERG, conjuncts,
                (operand, kind) -> scan.accepts(operand, kind) && iceberg.accepts(operand, kind));
    }

    public static class IcebergContext {
        private final Types.StructType schema;
        private final boolean insideNot;
        private final boolean strict;

        public IcebergContext(Types.StructType schema) {
            this(schema, false, false);
        }

        public IcebergContext(Types.StructType schema, boolean insideNot, boolean strict) {
            this.schema = schema;
            this.insideNot = insideNot;
            this.strict = strict;
        }

        public Types.StructType getSchema() {
            return schema;
        }

        public boolean isInsideNot() {
            return insideNot;
        }

        public boolean isStrict() {
            return strict;
        }

        public IcebergContext withInsideNot() {
            return new IcebergContext(schema, true, strict);
        }
    }

    /**
     * Bounded SQL exclusion file-pruning supplements. Native conversion and BE predicates remain intact.
     * Only a successful positive conjunct can be collected; no collector is allocated for other predicates.
     */
    private static final class ExclusionRanges {
        private static final int MAX_STRING_VALUES = 16;
        private static final int MAX_INTEGER_VALUES = 32;
        private static final int MAX_STRING_LENGTH = 256;
        private final IcebergContext context;
        private List<InPredicateOperator> candidates;
        private List<ScalarOperator> singletons;
        private int remainingValues = 128;
        private int remainingStringChars = 4096;

        private ExclusionRanges(IcebergContext context) {
            this.context = context;
        }

        private static ExclusionRanges collect(ExclusionRanges ranges, ScalarOperator operator, IcebergContext context) {
            if (context.isStrict() || context.isInsideNot()) {
                return ranges;
            }
            if (operator instanceof CompoundPredicateOperator compound) {
                if (compound.getCompoundType() == CompoundPredicateOperator.CompoundType.AND) {
                    ranges = collect(ranges, compound.getChild(0), context);
                    ranges = collect(ranges, compound.getChild(1), context);
                }
            } else if (operator instanceof InPredicateOperator in && eligibleType(in, context) != null) {
                if (ranges == null) {
                    ranges = new ExclusionRanges(context);
                }
                if (in.getChildren().size() == 2) {
                    ranges.addSingleton(in);
                } else {
                    if (ranges.candidates == null) {
                        ranges.candidates = Lists.newArrayList();
                    }
                    ranges.candidates.add(in);
                }
            } else if (operator instanceof BinaryPredicateOperator binary && binary.getBinaryType() == BinaryType.NE
                    && eligibleType(binary, context) != null) {
                if (ranges == null) {
                    ranges = new ExclusionRanges(context);
                }
                ranges.addSingleton(binary);
            }
            return ranges;
        }

        private void addSingleton(ScalarOperator operator) {
            if (singletons == null) {
                singletons = Lists.newArrayList();
            }
            singletons.add(operator);
        }

        private Expression appendTo(Expression base) {
            if (base.op() == Expression.Operation.FALSE) {
                return base;
            }
            // All native predicates/preimages run first. One gate skips every supplement when they reject a file.
            List<Expression> supplements = Lists.newArrayList();
            // New singleton candidates must not consume the budget of previously supported multi-value predicates.
            if (candidates != null) {
                for (InPredicateOperator candidate : candidates) {
                    appendSupplement(ranges(candidate), supplements);
                }
            }
            if (singletons != null) {
                for (ScalarOperator candidate : singletons) {
                    Expression range = candidate instanceof InPredicateOperator in ? ranges(in)
                            : singleRange(candidate.getChild(0), (ConstantOperator) candidate.getChild(1),
                                    eligibleType((BinaryPredicateOperator) candidate, context));
                    appendSupplement(range, supplements);
                }
            }
            return supplements.isEmpty() ? base : and(base, conjunction(supplements, 0, supplements.size()));
        }

        private void appendSupplement(Expression range, List<Expression> supplements) {
            if (range == null) {
                return;
            }
            try {
                Binder.bind(context.getSchema(), range, false);
                supplements.add(range);
            } catch (ValidationException e) {
                // A failed supplement must not discard the already validated native predicate.
                LOG.debug("binding supplementary exclusion ranges {} failed", range);
            }
        }

        private static Expression conjunction(List<Expression> expressions, int start, int end) {
            if (end - start == 1) {
                return expressions.get(start);
            }
            int middle = start + (end - start) / 2;
            return and(conjunction(expressions, start, middle), conjunction(expressions, middle, end));
        }

        private static Type eligibleType(InPredicateOperator in, IcebergContext context) {
            if (!in.isNotIn() || in.isSubquery() || !(in.getChild(0) instanceof ColumnRefOperator column)) {
                return null;
            }
            int count = in.getChildren().size() - 1;
            PrimitiveType primitive = column.getType().getPrimitiveType();
            int limit = primitive == PrimitiveType.VARCHAR ? MAX_STRING_VALUES
                    : primitive == PrimitiveType.INT || primitive == PrimitiveType.BIGINT ? MAX_INTEGER_VALUES : 0;
            // Check the raw length before extracting literals, sorting, or allocating a supplemental tree.
            if (count < 1 || count > limit) {
                return null;
            }
            return columnType(column, context);
        }

        private static Type eligibleType(BinaryPredicateOperator binary, IcebergContext context) {
            if (binary.getBinaryType() != BinaryType.NE || !(binary.getChild(0) instanceof ColumnRefOperator column)
                    || !(binary.getChild(1) instanceof ConstantOperator constant)) {
                return null;
            }
            Type type = columnType(column, context);
            Object value = type == null ? null : literal(constant, type);
            return value == null || value instanceof String string && string.length() > MAX_STRING_LENGTH ? null : type;
        }

        private static Type columnType(ColumnRefOperator column, IcebergContext context) {
            PrimitiveType primitive = column.getType().getPrimitiveType();
            String name = getColumnName(column);
            Type type = name == null ? null : context.getSchema().fieldType(name);
            if (type == null) {
                return null;
            }
            boolean matches = primitive == PrimitiveType.VARCHAR && type.typeId() == Type.TypeID.STRING
                    || primitive == PrimitiveType.INT && type.typeId() == Type.TypeID.INTEGER
                    || primitive == PrimitiveType.BIGINT && type.typeId() == Type.TypeID.LONG;
            return matches ? type : null;
        }

        private static Expression nativeIntegerNotEqual(BinaryPredicateOperator binary, IcebergContext context) {
            if (context.isStrict() || context.isInsideNot()) {
                return null;
            }
            Type type = eligibleType(binary, context);
            if (type == null || type.typeId() == Type.TypeID.STRING) {
                return null;
            }
            return notEqual(getColumnName(binary.getChild(0)), literal((ConstantOperator) binary.getChild(1), type));
        }

        /**
         * Normalize only exact integer literals for a bounded NOT IN, without changing the generic literal converter.
         * The SQL column and constants are never modified; out-of-range or incompatible literals retain fallback.
         */
        private static Expression nativeIntegerNotIn(InPredicateOperator in, IcebergContext context) {
            if (context.isStrict() || context.isInsideNot()) {
                return null;
            }
            Type type = eligibleType(in, context);
            if (type == null || type.typeId() == Type.TypeID.STRING) {
                return null;
            }
            List<Object> values = Lists.newArrayListWithCapacity(in.getChildren().size() - 1);
            for (ScalarOperator child : in.getListChildren()) {
                if (!(child instanceof ConstantOperator constant)) {
                    return null;
                }
                Object value = literal(constant, type);
                if (value == null) {
                    return null;
                }
                values.add(value);
            }
            return notIn(getColumnName(in.getChild(0)), values);
        }

        private static Object literal(ConstantOperator constant, Type type) {
            if (constant.isNull()) {
                return null;
            }
            if (type.typeId() == Type.TypeID.STRING) {
                return constant.getType().isVarchar() ? constant.getVarchar() : null;
            }
            long value;
            switch (constant.getType().getPrimitiveType()) {
                case TINYINT:
                    value = constant.getTinyInt();
                    break;
                case SMALLINT:
                    value = constant.getSmallint();
                    break;
                case INT:
                    value = constant.getInt();
                    break;
                case BIGINT:
                    value = constant.getBigint();
                    break;
                case LARGEINT:
                    // A signed minimum literal may be parsed as LARGEINT before numeric simplification.
                    BigInteger large = constant.getLargeInt();
                    if (type.typeId() == Type.TypeID.INTEGER) {
                        if (large.compareTo(BigInteger.valueOf(Integer.MIN_VALUE)) < 0
                                || large.compareTo(BigInteger.valueOf(Integer.MAX_VALUE)) > 0) {
                            return null;
                        }
                        return Integer.valueOf(large.intValue());
                    }
                    if (large.compareTo(BigInteger.valueOf(Long.MIN_VALUE)) < 0
                            || large.compareTo(BigInteger.valueOf(Long.MAX_VALUE)) > 0) {
                        return null;
                    }
                    return Long.valueOf(large.longValue());
                default:
                    return null;
            }
            if (type.typeId() == Type.TypeID.INTEGER) {
                if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
                    return null;
                }
                return Integer.valueOf((int) value);
            }
            return Long.valueOf(value);
        }

        private Expression ranges(InPredicateOperator in) {
            int count = in.getChildren().size() - 1;
            if (count > remainingValues) {
                return null;
            }
            Type type = eligibleType(in, context);
            if (type == null) {
                return null;
            }
            if (count == 1) {
                return in.getChild(1) instanceof ConstantOperator constant
                        ? singleRange(in.getChild(0), constant, type) : null;
            }
            Object[] values = new Object[count];
            int stringChars = 0;
            for (int i = 0; i < count; ++i) {
                if (!(in.getChild(i + 1) instanceof ConstantOperator constant)) {
                    return null;
                }
                Object value = literal(constant, type);
                if (value == null) {
                    return null;
                }
                if (value instanceof String string) {
                    if (string.length() > MAX_STRING_LENGTH) {
                        return null;
                    }
                    stringChars += string.length();
                    if (stringChars > remainingStringChars) {
                        return null;
                    }
                }
                values[i] = value;
            }
            Comparator<Object> comparator = Comparators.forType(type.asPrimitiveType());
            Arrays.sort(values, comparator);
            for (int i = 1; i < count; ++i) {
                if (comparator.compare(values[i - 1], values[i]) == 0) {
                    return null;
                }
            }
            remainingValues -= count;
            remainingStringChars -= stringChars;
            String name = getColumnName(in.getChild(0));
            Expression ranges;
            if (count == 2) {
                // Tiny lists retain the cheap three-gap order for wide or unknown statistics.
                ranges = or(lessThan(name, values[0]),
                        or(and(greaterThan(name, values[0]), lessThan(name, values[1])),
                                greaterThan(name, values[1])));
            } else {
                Expression interior = and(greaterThan(name, values[0]), and(lessThan(name, values[count - 1]),
                        decision(name, values, 1, count - 1)));
                ranges = or(lessThan(name, values[0]), or(greaterThan(name, values[count - 1]), interior));
            }
            // NULL is outside the SQL WHERE matching domain; never rely on SDK LT(NULL, x).
            return and(notNull(name), ranges);
        }

        private Expression singleRange(ScalarOperator column, ConstantOperator constant, Type type) {
            if (remainingValues == 0 || type == null) {
                return null;
            }
            Object value = literal(constant, type);
            if (value == null) {
                return null;
            }
            if (value instanceof String string) {
                if (string.length() > MAX_STRING_LENGTH || string.length() > remainingStringChars) {
                    return null;
                }
                remainingStringChars -= string.length();
            }
            remainingValues--;
            String name = getColumnName(column);
            // The SQL WHERE matching domain excludes NULL, unlike the SDK's native negative predicates.
            return and(notNull(name), or(lessThan(name, value), greaterThan(name, value)));
        }

        private static Expression decision(String name, Object[] values, int start, int end) {
            if (start == end) {
                return Expressions.alwaysTrue();
            }
            int middle = start + (end - start) / 2;
            return or(and(lessThan(name, values[middle]), decision(name, values, start, middle)),
                    and(greaterThan(name, values[middle]), decision(name, values, middle + 1, end)));
        }
    }

    /**
     * A bounded, branch-preserving refinement for NE below a positive OR. The old native/preimage and
     * top-level NOT IN gates run first. In particular, an exclusion inside OR is never appended by itself
     * as a global conjunct: its sibling branches remain in the complete supplementary subtree.
     */
    private static final class OrNotEqualRanges {
        private static final int MAX_NODES = 128;
        private static final int MAX_EXCLUSIONS = 16;
        private static final int MAX_LIKE_PATTERN_CHARS = 4096;
        private final IcebergExprVisitor visitor;
        private final IcebergContext context;
        private final List<Expression> supplements = Lists.newArrayList();
        private int remainingNodes = MAX_NODES;
        private int remainingExclusions = MAX_EXCLUSIONS;
        private int remainingStringChars = 1024;
        private int remainingLikePatternChars = MAX_LIKE_PATTERN_CHARS;
        private int recoveredPredicates;
        private boolean truncated;
        private boolean refined;

        private OrNotEqualRanges(IcebergExprVisitor visitor, IcebergContext context) {
            this.visitor = visitor;
            this.context = context;
        }

        // Native-null roots may be recovered by a complete, bound subtree. Native binding failures
        // never call this hook, so a failed native binding cannot be bypassed by an optional supplement.
        private static OrNotEqualRanges collect(OrNotEqualRanges ranges, ScalarOperator operator,
                                               IcebergExprVisitor visitor, IcebergContext context,
                                               boolean recoverNative) {
            if (ranges != null && !ranges.hasBudget() || !mayRefine(operator, context)) {
                return ranges;
            }
            if (ranges == null) {
                ranges = new OrNotEqualRanges(visitor, context);
            }
            Expression refinement = ranges.refine(operator);
            if (refinement != null) {
                ranges.add(refinement, operator, recoverNative);
            }
            return ranges;
        }

        private boolean hasBudget() {
            return remainingNodes > 0 && remainingExclusions > 0;
        }

        private static boolean mayRefine(ScalarOperator operator, IcebergContext context) {
            // Ordinary scalar predicates allocate no helper and do not traverse a second time.
            return !context.isStrict() && !context.isInsideNot()
                    && operator instanceof CompoundPredicateOperator && probe(operator, false, MAX_NODES) < 0;
        }

        // Negative means a candidate was found; otherwise return the remaining allocation-free search budget.
        private static int probe(ScalarOperator operator, boolean insideOr, int remaining) {
            if (remaining == 0) {
                return 0;
            }
            --remaining;
            if (operator instanceof CompoundPredicateOperator compound) {
                if (compound.getCompoundType() == CompoundPredicateOperator.CompoundType.NOT) {
                    return remaining;
                }
                insideOr |= compound.getCompoundType() == CompoundPredicateOperator.CompoundType.OR;
                remaining = probe(compound.getChild(0), insideOr, remaining);
                return remaining < 0 ? remaining : probe(compound.getChild(1), insideOr, remaining);
            }
            boolean candidate = operator instanceof BinaryPredicateOperator binary
                    && binary.getBinaryType() == BinaryType.NE
                    || operator instanceof InPredicateOperator in && in.isNotIn()
                    && !in.isSubquery() && in.getChildren().size() == 2;
            return insideOr && candidate ? -1 : remaining;
        }

        private Expression refine(ScalarOperator operator) {
            truncated = false;
            Expression result = subtree(operator, false);
            return truncated || !refined ? null : result;
        }

        private Expression subtree(ScalarOperator operator, boolean insideOr) {
            refined = false;
            if (remainingNodes == 0) {
                truncated = true;
                return null;
            }
            --remainingNodes;
            if (operator instanceof CompoundPredicateOperator compound) {
                if (compound.getCompoundType() == CompoundPredicateOperator.CompoundType.NOT) {
                    // Do not refine below NOT: inclusive supersets cannot be negated safely.
                    return null;
                }
                boolean isOr = compound.getCompoundType() == CompoundPredicateOperator.CompoundType.OR;
                Expression left = subtree(compound.getChild(0), insideOr || isOr);
                boolean leftRefined = refined;
                if (isOr && left == null) {
                    // The OR cannot be completed. Charge the skipped branch's input/NE budgets as
                    // before, but do not convert or allocate a tree that would immediately be discarded.
                    consumeSkipped(compound.getChild(1), true);
                    refined = false;
                    return null;
                }
                Expression right = subtree(compound.getChild(1), insideOr || isOr);
                boolean rightRefined = refined;
                if (left != null && right != null) {
                    refined = leftRefined || rightRefined;
                    return isOr ? or(left, right) : and(left, right);
                }
                // Match native inclusive conversion: AND permits a weaker child; OR needs both branches.
                // A dropped branch must not make an unchanged surviving subtree look newly refined.
                refined = !isOr && (left != null ? leftRefined : rightRefined);
                return isOr ? null : left == null ? right : left;
            }
            if (!reserveChildren(operator) || !reserveLikePattern(operator)) {
                return null;
            }
            if (insideOr && remainingExclusions > 0) {
                Expression exclusion = exclusion(operator, true);
                if (exclusion != null) {
                    refined = true;
                    return exclusion;
                }
            }
            return operator.accept(visitor, context);
        }

        private void consumeSkipped(ScalarOperator operator, boolean insideOr) {
            if (remainingNodes == 0) {
                truncated = true;
                return;
            }
            --remainingNodes;
            if (operator instanceof CompoundPredicateOperator compound) {
                if (compound.getCompoundType() != CompoundPredicateOperator.CompoundType.NOT) {
                    boolean belowOr = insideOr || compound.getCompoundType() == CompoundPredicateOperator.CompoundType.OR;
                    consumeSkipped(compound.getChild(0), belowOr);
                    consumeSkipped(compound.getChild(1), belowOr);
                }
            } else if (reserveChildren(operator) && reserveLikePattern(operator)
                    && insideOr && remainingExclusions > 0) {
                exclusion(operator, false);
            }
        }

        private boolean reserveLikePattern(ScalarOperator operator) {
            if (!(operator instanceof LikePredicateOperator like)) {
                return true;
            }
            // A consolidated REGEXP proof may compare an equal-but-copied literal before exposing
            // its source LIKEs. Bound that validation before asking for the proof a second time.
            if (like.getChild(1) instanceof ConstantOperator literal && !literal.isNull()
                    && literal.getType().isStringType()
                    && literal.getVarchar().length() > remainingLikePatternChars) {
                return false;
            }
            List<String> sources = like.getSourceLikePatterns();
            if (!sources.isEmpty()) {
                // Consolidation preserves at most two source LIKEs. Their prefixes, rather than
                // the REGEXP literal, are copied again by the optional conversion.
                for (String source : sources) {
                    if (source.length() > remainingLikePatternChars) {
                        return false;
                    }
                    remainingLikePatternChars -= source.length();
                }
            } else if (like.getLikeType() == LikePredicateOperator.LikeType.LIKE
                    && like.getChild(1) instanceof ConstantOperator pattern
                    && !pattern.isNull() && pattern.getType().isStringType()) {
                int length = pattern.getVarchar().length();
                if (length > remainingLikePatternChars) {
                    return false;
                }
                remainingLikePatternChars -= length;
            }
            return true;
        }

        private boolean reserveChildren(ScalarOperator operator) {
            // Count leaf operands too: a huge IN list or function tree must not be converted a second time
            // merely because another OR branch contains an eligible NE. Raw length short-circuits first.
            List<ScalarOperator> children = operator.getChildren();
            if (children.size() > remainingNodes) {
                truncated = true;
                return false;
            }
            for (ScalarOperator child : children) {
                if (remainingNodes == 0) {
                    truncated = true;
                    return false;
                }
                --remainingNodes;
                if (!reserveChildren(child)) {
                    return false;
                }
            }
            return true;
        }

        private Expression exclusion(ScalarOperator operator, boolean build) {
            ScalarOperator lhs;
            ScalarOperator rhs;
            if (operator instanceof BinaryPredicateOperator binary && binary.getBinaryType() == BinaryType.NE) {
                lhs = binary.getChild(0);
                rhs = binary.getChild(1);
                if (lhs instanceof ConstantOperator) {
                    lhs = binary.getChild(1);
                    rhs = binary.getChild(0);
                }
            } else if (operator instanceof InPredicateOperator in && in.isNotIn()
                    && !in.isSubquery() && in.getChildren().size() == 2) {
                lhs = in.getChild(0);
                rhs = in.getChild(1);
            } else {
                return null;
            }
            if (!(lhs instanceof ColumnRefOperator column) || !(rhs instanceof ConstantOperator constant)) {
                return null;
            }
            Type type = ExclusionRanges.columnType(column, context);
            Object value = type == null ? null : ExclusionRanges.literal(constant, type);
            if (value == null) {
                return null;
            }
            if (value instanceof String string) {
                if (string.length() > ExclusionRanges.MAX_STRING_LENGTH || string.length() > remainingStringChars) {
                    return null;
                }
                remainingStringChars -= string.length();
            }
            --remainingExclusions;
            if (!build) {
                return null;
            }
            String name = column.getName();
            // Keep the exact native NE first. SQL NULL is not part of the NE branch's matching domain;
            // NULLs accepted by a sibling IS NULL branch are retained by the enclosing OR instead.
            return and(notEqual(name, value), and(notNull(name), or(lessThan(name, value), greaterThan(name, value))));
        }

        private void add(Expression refinement, ScalarOperator operator, boolean recoverNative) {
            try {
                Binder.bind(context.getSchema(), refinement, false);
                supplements.add(refinement);
                if (recoverNative) {
                    recoveredPredicates++;
                }
            } catch (ValidationException e) {
                // Preserve the original native failure diagnostic for a recovery; an optional refinement
                // of an already bound native predicate keeps its existing DEBUG-only fallback.
                if (recoverNative) {
                    LOG.error("binding to the table schema failed, cannot be pushed down scanOperator: {}",
                            operator.debugString());
                } else {
                    LOG.debug("binding branch-preserving exclusion ranges {} failed", refinement);
                }
            }
        }

        private Expression appendTo(Expression base) {
            return supplements.isEmpty() || base.op() == Expression.Operation.FALSE ? base
                    : and(base, ExclusionRanges.conjunction(supplements, 0, supplements.size()));
        }
    }

    private static class IcebergExprVisitor extends ScalarOperatorVisitor<Expression, IcebergContext> {

        private static Type getResultType(String columnName, IcebergContext context) {
            Preconditions.checkNotNull(context);
            return getColumnType(columnName, context);
        }

        private static Type getColumnType(String qualifiedName, IcebergContext context) {
            Types.StructType structType = context.getSchema().asStructType();
            Type type = structType.fieldType(qualifiedName);
            if (null != type) {
                return type;
            }
            if (qualifiedName.contains(".")) {
                type = context.getSchema();
                String[] paths = qualifiedName.split("\\.");
                for (String path : paths) {
                    type = type.asStructType().fieldType(path);
                }
            }
            if (qualifiedName.equals(IcebergTable.ROW_ID)
                    || qualifiedName.equals(IcebergTable.LAST_UPDATED_SEQUENCE_NUMBER)) {
                type = new Types.LongType();
            }
            return type;
        }

        @Override
        public Expression visitCompoundPredicate(CompoundPredicateOperator operator, IcebergContext context) {
            CompoundPredicateOperator.CompoundType op = operator.getCompoundType();
            if (op == CompoundPredicateOperator.CompoundType.NOT) {
                if (operator.getChild(0) instanceof LikePredicateOperator) {
                    return null;
                }
                Expression expression = operator.getChild(0).accept(this, context.withInsideNot());

                if (expression != null) {
                    return not(expression);
                }
            } else {
                Expression left = operator.getChild(0).accept(this, context);
                Expression right = operator.getChild(1).accept(this, context);
                if (left != null && right != null) {
                    return (op == CompoundPredicateOperator.CompoundType.OR) ? or(left, right) : and(left, right);
                }
                // For AND predicates outside of NOT, allow partial pushdown.
                // If only one side converts successfully, push down that side alone.
                // This is safe because AND(a, b) is more restrictive than just a (or just b),
                // so pushing down one side still correctly filters data.
                // This must NOT be done inside NOT, because NOT(AND(a, b)) = OR(NOT(a), NOT(b)),
                // and pushing down NOT(a) alone would over-filter.
                if (!context.isStrict() && !context.isInsideNot()
                        && op == CompoundPredicateOperator.CompoundType.AND) {
                    if (left != null) {
                        return left;
                    }
                    if (right != null) {
                        return right;
                    }
                }
            }
            return null;
        }

        @Override
        public Expression visitVariableReference(ColumnRefOperator operator, IcebergContext context) {
            if (context.isStrict() || context.isInsideNot() || !operator.getType().isBoolean()) {
                return null;
            }
            // The optimizer simplifies boolean_column = TRUE to the column itself. Only a resolved,
            // top-level BOOLEAN column is eligible; casts, subfields and other types retain the fallback.
            String columnName = getColumnName(operator);
            if (columnName == null) {
                return null;
            }
            Type type = context.getSchema().fieldType(columnName);
            return type != null && type.typeId() == Type.TypeID.BOOLEAN ? equal(columnName, true) : null;
        }

        @Override
        public Expression visitIsNullPredicate(IsNullPredicateOperator operator, IcebergContext context) {
            String columnName = getColumnName(operator.getChild(0));
            if (columnName == null || getResultType(columnName, context) == null) {
                return null;
            }
            if (operator.isNotNull()) {
                return notNull(columnName);
            } else {
                return isNull(columnName);
            }
        }

        @Override
        public Expression visitBinaryPredicate(BinaryPredicateOperator operator, IcebergContext context) {
            if (operator.getBinaryType() == BinaryType.NE) {
                Expression exactInteger = ExclusionRanges.nativeIntegerNotEqual(operator, context);
                if (exactInteger != null) {
                    return exactInteger;
                }
            }
            String columnName = getColumnName(operator.getChild(0));
            if (columnName == null) {
                Expression unixTime = convertFromUnixTimeComparison(operator, context);
                if (unixTime != null) {
                    return unixTime;
                }
                return derivePreimage(operator.getChild(0), operator.getBinaryType(),
                        List.of(operator.getChild(1)), context);
            }

            Type icebergType = getResultType(columnName, context);
            if (icebergType == null) {
                // not a column of the table schema (e.g. the _pos / _file metadata columns): the BE filters it
                return null;
            }
            LocalDateTime local = timestampTzLocalTime(operator.getChild(1), icebergType);
            if (local != null && LocalTimeBounds.isAmbiguous(local)) {
                // the superset covers both instants of an overlap; a strict or negated conversion needs a subset
                return context.isStrict() || context.isInsideNot() ? null
                        : toExpression(columnName, LocalTimeBounds.superset(operator.getBinaryType(), local));
            }
            Type.TypeID typeID = icebergType.typeId();
            Object literalValue = getLiteralValue(operator.getChild(1), icebergType);

            if (literalValue == null) {
                return null;
            }
            if (typeID == Type.TypeID.BOOLEAN) {
                literalValue = convertBoolLiteralValue(literalValue);
            }
            switch (operator.getBinaryType()) {
                case LT:
                    return lessThan(columnName, literalValue);
                case LE:
                    return lessThanOrEqual(columnName, literalValue);
                case GT:
                    return greaterThan(columnName, literalValue);
                case GE:
                    return greaterThanOrEqual(columnName, literalValue);
                case EQ:
                    return equal(columnName, literalValue);
                case NE:
                    return notEqual(columnName, literalValue);
                default:
                    return null;
            }
        }

        @Override
        public Expression visitLargeInPredicate(LargeInPredicateOperator operator, IcebergContext context) {
            throw new UnsupportedOperationException("not support large in predicate in the ScalarOperatorToIcebergExpr");
        }

        @Override
        public Expression visitInPredicate(InPredicateOperator operator, IcebergContext context) {
            Expression integerNotIn = ExclusionRanges.nativeIntegerNotIn(operator, context);
            if (integerNotIn != null) {
                return integerNotIn;
            }
            String columnName = getColumnName(operator.getChild(0));
            if (columnName == null) {
                return operator.isNotIn() ? null : derivePreimage(operator.getChild(0), BinaryType.EQ,
                        operator.getListChildren(), context);
            }

            Type icebergType = getResultType(columnName, context);
            if (icebergType == null) {
                return null;
            }
            if (operator.getListChildren().stream().anyMatch(child -> {
                LocalDateTime local = timestampTzLocalTime(child, icebergType);
                return local != null && LocalTimeBounds.isAmbiguous(local);
            })) {
                if (operator.isNotIn() || context.isStrict() || context.isInsideNot()) {
                    return null;
                }
                List<Object> instants = Lists.newArrayList();
                for (ScalarOperator child : operator.getListChildren()) {
                    LocalDateTime local = timestampTzLocalTime(child, icebergType);
                    if (local == null) {
                        return null;
                    }
                    instants.addAll(LocalTimeBounds.equalInstants(local));
                }
                return in(columnName, instants);
            }
            List<Object> literalValues = operator.getListChildren().stream()
                    .map(childOperator -> {
                        Type.TypeID typeID = icebergType.typeId();
                        Object literalValue = ScalarOperatorToIcebergExpr.getLiteralValue(childOperator, icebergType);
                        if (literalValue != null && typeID == Type.TypeID.BOOLEAN) {
                            literalValue = convertBoolLiteralValue(literalValue);
                        }
                        return literalValue;
                    }).collect(Collectors.toList());

            // It should not be pushed down if there is an implicit cast
            // TODO: Some functions within ScalarOperatorFunctions could be computed on frontends.
            // Maybe we can obtain the result first and then convert it into an Iceberg expression.
            if (literalValues.stream().anyMatch(Objects::isNull)) {
                return null;
            }

            if (operator.isNotIn()) {
                return notIn(columnName, literalValues);
            } else {
                return in(columnName, literalValues);
            }
        }

        @Override
        public Expression visitLikePredicateOperator(LikePredicateOperator operator, IcebergContext context) {
            String columnName = getColumnName(operator.getChild(0));
            if (columnName == null) {
                return null;
            }

            if (!operator.getSourceLikePatterns().isEmpty()) {
                if (!canPruneLikePrefix(operator, columnName, context)) {
                    return null;
                }
                Expression result = null;
                for (String pattern : operator.getSourceLikePatterns()) {
                    int prefixLength = fixedLikePrefixLength(pattern);
                    if (prefixLength <= 0) {
                        return null;
                    }
                    Expression branch = startsWith(columnName, pattern.substring(0, prefixLength));
                    result = result == null ? branch : Expressions.or(result, branch);
                }
                return result;
            }

            if (!operator.hasExplicitEscape() && operator.getLikeType() == LikePredicateOperator.LikeType.LIKE
                    && getResultType(columnName, context) != null) {
                if (operator.getChild(1).getType().isStringType()) {
                    String literal = (String) getLiteralValue(operator.getChild(1), getResultType(columnName, context));
                    if (literal == null) {
                        return null;
                    }
                    // Backslash can escape either wildcard: do not interpret such patterns here.
                    int firstPercent = literal.indexOf('%');
                    int firstUnderscore = literal.indexOf('_');
                    if ((firstPercent < 0 && firstUnderscore < 0) || literal.indexOf('\\') >= 0) {
                        return null;
                    }
                    if (firstUnderscore < 0 && firstPercent == literal.length() - 1) {
                        // A single trailing '%' is exactly startsWith, including the existing '%' case.
                        return startsWith(columnName, literal.substring(0, firstPercent));
                    }
                    int firstWildcard = firstPercent < 0 ? firstUnderscore
                            : firstUnderscore < 0 ? firstPercent : Math.min(firstPercent, firstUnderscore);
                    // A complex LIKE only implies startsWith: retain the complete row predicate and use
                    // this superset for inclusive pruning, never under NOT or for strict conversion.
                    if (firstWildcard > 0 && canPruneLikePrefix(operator, columnName, context)) {
                        return startsWith(columnName, literal.substring(0, firstWildcard));
                    }
                }
            }
            return null;
        }

        private static boolean canPruneLikePrefix(LikePredicateOperator operator, String columnName,
                                                  IcebergContext context) {
            return usePreimage(context) && operator.getChild(0) instanceof ColumnRefOperator
                    && operator.getChild(0).getType().isVarchar()
                    && getResultType(columnName, context) != null
                    && getResultType(columnName, context).typeId() == Type.TypeID.STRING;
        }

        private static int fixedLikePrefixLength(String pattern) {
            if (pattern.indexOf('\\') >= 0) {
                return -1;
            }
            int percent = pattern.indexOf('%');
            int underscore = pattern.indexOf('_');
            return percent < 0 ? underscore : underscore < 0 ? percent : Math.min(percent, underscore);
        }

        @Override
        public Expression visitCall(CallOperator call, IcebergContext context) {
            return usePreimage(context) ? startsWithPredicate(call, context) : null;
        }

        @Override
        public Expression visit(ScalarOperator scalarOperator, IcebergContext context) {
            return null;
        }

        /**
         * FROM_UNIXTIME returns a second-resolution string in the session time zone. Only its DATETIME cast over a
         * bare INT/INTEGER or BIGINT/LONG column is inverted here, for file pruning; the original BE predicate is
         * retained. A zone with transitions is deliberately left residual: local time is not monotone across an
         * overlap. An INT bound outside the int range is left residual as well.
         */
        private Expression convertFromUnixTimeComparison(BinaryPredicateOperator predicate, IcebergContext context) {
            ScalarOperator operand = predicate.getChild(0);
            ScalarOperator value = predicate.getChild(1);
            BinaryType op = predicate.getBinaryType();
            if (operand instanceof ConstantOperator) {
                operand = predicate.getChild(1);
                value = predicate.getChild(0);
                op = op.commutative();
            }
            if (!(operand instanceof CastOperator cast) || !cast.getType().isDatetime()
                    || !(cast.getChild(0) instanceof CallOperator call)
                    || !FunctionSet.FROM_UNIXTIME.equalsIgnoreCase(call.getFnName())
                    || !call.getType().isVarchar() || call.getChildren().size() != 1
                    || !(call.getChild(0) instanceof ColumnRefOperator column)
                    || !(column.getType().isBigint() || column.getType().isInt())
                    || !(value instanceof ConstantOperator constant) || constant.isNull()
                    || !constant.getType().isDatetime() || !usePreimage(context)
                    || call.getFunction() == null || call.getFunction().getBinaryType() != TFunctionBinaryType.BUILTIN) {
                return null;
            }
            boolean isInt = column.getType().isInt();
            String name = getColumnName(column);
            Type type = name == null ? null : getResultType(name, context);
            if (type == null || type.typeId() != (isInt ? Type.TypeID.INTEGER : Type.TypeID.LONG)) {
                return null;
            }
            ZoneId zone = TimeUtils.getTimeZone().toZoneId();
            if (!zone.getRules().isFixedOffset()) {
                return null;
            }
            LocalDateTime boundary = constant.getDatetime();
            // DateLiteral truncates nanos to micros when serializing the BE residual.
            if (boundary.getNano() % 1000 != 0) {
                return null;
            }
            long seconds = boundary.atZone(zone).toEpochSecond();
            boolean fractional = boundary.getNano() != 0;
            // The literal matches the Iceberg column type, so binding never clamps an out-of-range value.
            Object literal = seconds;
            if (isInt) {
                if (seconds < Integer.MIN_VALUE || seconds > Integer.MAX_VALUE) {
                    return null;
                }
                literal = (int) seconds;
            }
            // Invalid input epochs produce NULL in the BE. Leaving them in this pruning-only superset is safe.
            // Round in the integer-seconds domain without adding one (which would need overflow handling).
            switch (op) {
                case GE:
                    return fractional ? greaterThan(name, literal) : greaterThanOrEqual(name, literal);
                case GT:
                    return greaterThan(name, literal);
                case LT:
                    return fractional ? lessThanOrEqual(name, literal) : lessThan(name, literal);
                case LE:
                    return lessThanOrEqual(name, literal);
                case EQ:
                    return fractional ? null : equal(name, literal);
                default:
                    return null;
            }
        }

        /**
         * A function of a column compared with constants: prune on the preimage of the comparison on the column.
         */
        private Expression derivePreimage(ScalarOperator call, BinaryType op, List<ScalarOperator> values,
                                          IcebergContext context) {
            if (!usePreimage(context)) {
                return null;
            }
            ScalarOperator preimage = FunctionPreimage.deriveComparison(call, op, values, resolver(context));
            return preimage == null ? null : preimage.accept(this, context);
        }

        private static Expression toExpression(String columnName, List<LocalTimeBounds.Bound> bounds) {
            if (bounds == null) {
                return null;
            }
            Expression result = null;
            for (LocalTimeBounds.Bound bound : bounds) {
                Expression expr;
                switch (bound.op()) {
                    case EQ:
                        expr = equal(columnName, bound.micros());
                        break;
                    case GE:
                        expr = greaterThanOrEqual(columnName, bound.micros());
                        break;
                    case GT:
                        expr = greaterThan(columnName, bound.micros());
                        break;
                    case LT:
                        expr = lessThan(columnName, bound.micros());
                        break;
                    case LE:
                        expr = lessThanOrEqual(columnName, bound.micros());
                        break;
                    default:
                        return null;
                }
                result = result == null ? expr : and(result, expr);
            }
            return result;
        }
    }

    /**
     * A preimage is a pruning-only superset, so it is not valid under NOT or for strict conversion.
     */
    private static boolean usePreimage(IcebergContext context) {
        return !context.isStrict() && !context.isInsideNot()
                && ExternalScanPredicates.isFunctionPruningEnabled(ExternalScanPredicates.Connector.ICEBERG);
    }

    /**
     * Function preimages go on columns of the table whose Iceberg type orders like the preimage's bounds.
     */
    private static FunctionPreimage.ColumnResolver resolver(IcebergContext context) {
        return (operand, kind) -> {
            Type type = columnType(operand, context);
            if (type == null) {
                return false;
            }
            switch (kind) {
                case TEMPORAL:
                    return type.typeId() == Type.TypeID.DATE || type.typeId() == Type.TypeID.TIMESTAMP;
                case STRING:
                    return type.typeId() == Type.TypeID.STRING;
                default:
                    return false;
            }
        };
    }

    private static Type columnType(ScalarOperator operand, IcebergContext context) {
        String columnName = getColumnName(operand);
        return columnName == null ? null : IcebergExprVisitor.getResultType(columnName, context);
    }

    /**
     * {@code starts_with(s, 'abc')} on a string column.
     */
    private static Expression startsWithPredicate(CallOperator call, IcebergContext context) {
        if (!FunctionSet.STARTS_WITH.equalsIgnoreCase(call.getFnName()) || call.getChildren().size() != 2) {
            return null;
        }
        Type type = columnType(call.getChild(0), context);
        ScalarOperator prefix = call.getChild(1);
        if (type == null || type.typeId() != Type.TypeID.STRING || !(prefix instanceof ConstantOperator constant)
                || constant.isNull() || !constant.getType().isStringType()) {
            return null;
        }
        return startsWith(getColumnName(call.getChild(0)), constant.getVarchar());
    }

    private static Object getLiteralValue(ScalarOperator operator, Type icebergType) {
        if (operator == null) {
            return null;
        }

        return operator.accept(new ExtractLiteralValue(), icebergType);
    }

    /**
     * The local time a constant compared with a timestamptz column names in the session time zone, or null.
     */
    private static LocalDateTime timestampTzLocalTime(ScalarOperator operator, Type icebergType) {
        if (!Types.TimestampType.withZone().equals(icebergType) || !(operator instanceof ConstantOperator constant)
                || constant.isNull()) {
            return null;
        }
        if (!constant.getType().isDatetime()) {
            Optional<ConstantOperator> cast = constant.castTo(DateType.DATETIME);
            if (cast.isEmpty()) {
                return null;
            }
            constant = cast.get();
        }
        return constant.getDatetime();
    }

    private static Object convertBoolLiteralValue(Object literalValue) {
        try {
            return new BoolLiteral(String.valueOf(literalValue)).getValue();
        } catch (Exception e) {
            throw new StarRocksConnectorException("Failed to convert %s to boolean type", literalValue);
        }
    }

    private static class ExtractLiteralValue extends ScalarOperatorVisitor<Object, Type> {
        private boolean needCast(PrimitiveType sourceType, Type.TypeID dstTypeID) {
            switch (sourceType) {
                case BOOLEAN:
                    return dstTypeID != Type.TypeID.BOOLEAN;
                case TINYINT:
                case SMALLINT:
                case INT:
                    return dstTypeID != Type.TypeID.INTEGER;
                case BIGINT:
                    return dstTypeID != Type.TypeID.LONG;
                case FLOAT:
                    return dstTypeID != Type.TypeID.FLOAT;
                case DOUBLE:
                    return dstTypeID != Type.TypeID.DOUBLE;
                case DECIMALV2:
                case DECIMAL32:
                case DECIMAL64:
                case DECIMAL128:
                    return dstTypeID != Type.TypeID.DECIMAL;
                case HLL:
                case VARCHAR:
                case CHAR:
                    return dstTypeID != Type.TypeID.STRING;
                case DATE:
                    return dstTypeID != Type.TypeID.DATE;
                case DATETIME:
                    return dstTypeID != Type.TypeID.TIMESTAMP;
                case VARBINARY:
                case BINARY:
                    return dstTypeID != Type.TypeID.BINARY;
                default:
                    return true;
            }
        }

        private ConstantOperator tryCastToResultType(ConstantOperator operator, Type.TypeID resultTypeID) {

            Optional<ConstantOperator> res = Optional.empty();
            switch (resultTypeID) {
                case BOOLEAN:
                    res = operator.castTo(BooleanType.BOOLEAN);
                    break;
                case DATE:
                    res = operator.castTo(DateType.DATE);
                    break;
                case TIMESTAMP:
                    res = operator.castTo(DateType.DATETIME);
                    break;
                case STRING:
                case UUID:
                    // num and string has different comparator
                    if (operator.getType().isNumericType()) {
                        return null;
                    } else {
                        res = operator.castTo(VarcharType.VARCHAR);
                    }
                    break;
                case BINARY:
                    res = operator.castTo(VarbinaryType.VARBINARY);
                    break;
                // num usually don't need cast, and num and string has different comparator
                // cast is dangerous.
                case DECIMAL:
                    res = operator.castTo(TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 9, 0));
                    break;
                case INTEGER:
                case LONG:
                case FLOAT:
                case DOUBLE:
                case STRUCT:
                case LIST:
                case MAP:
                    // not supported
                case FIXED:
                case TIME:
                    return null;
            }

            return res.orElse(null);
        }

        @Override
        public Object visit(ScalarOperator scalarOperator, Type context) {
            return null;
        }

        @Override
        public Object visitConstant(ConstantOperator operator, Type context) {
            if (context != null && needCast(operator.getType().getPrimitiveType(), context.typeId())) {
                operator = tryCastToResultType(operator, context.typeId());
            }
            // the typed getters below turn a NULL into a stand-in value such as 0 or LocalDateTime.MIN
            if (operator == null || operator.isNull()) {
                return null;
            }
            switch (operator.getType().getPrimitiveType()) {
                case BOOLEAN:
                    return operator.getBoolean();
                case TINYINT:
                    return operator.getTinyInt();
                case SMALLINT:
                    return operator.getSmallint();
                case INT:
                    return operator.getInt();
                case BIGINT:
                    return operator.getBigint();
                case FLOAT:
                    return operator.getFloat();
                case DOUBLE:
                    return operator.getDouble();
                case DECIMALV2:
                case DECIMAL32:
                case DECIMAL64:
                case DECIMAL128:
                    if (context != null) {
                        //In iceberg transform expr, the decimal's scale will influence the result, like truncate and bucket...
                        //For column value 123.40 and const value 123.4, column = value should be true
                        //But in iceberg transform, 123.40 and 123.4 are not the same, and the partition may be pruned incorretly.
                        return operator.getDecimal().setScale(((Types.DecimalType) context).scale(),
                                RoundingMode.HALF_UP);
                    } else {
                        return operator.getDecimal().setScale(((ScalarType) operator.getType()).getScalarScale(),
                                RoundingMode.HALF_UP);
                    }
                case HLL:
                case VARCHAR:
                case CHAR:
                    return operator.getVarchar();
                case DATE:
                    return operator.getDate().toLocalDate().toEpochDay();
                case DATETIME:
                    ZoneId zoneId;
                    if (Types.TimestampType.withZone().equals(context)) {
                        zoneId = TimeUtils.getTimeZone().toZoneId();
                    } else {
                        zoneId = ZoneOffset.UTC;
                    }

                    // counting in nanoseconds would overflow before 1677 and after 2262
                    return LocalTimeBounds.toMicros(operator.getDatetime().atZone(zoneId).toInstant());
                case VARBINARY:
                case BINARY:
                    return operator.getBinary();
                default:
                    return null;
            }
        }
    }

    private static String getColumnName(ScalarOperator operator) {
        if (operator == null) {
            return null;
        }

        String columnName = operator.accept(new ExtractColumnName(), null);
        if (columnName == null || columnName.isEmpty()) {
            return null;
        }
        return columnName;
    }

    private static class ExtractColumnName extends ScalarOperatorVisitor<String, Void> {

        @Override
        public String visit(ScalarOperator scalarOperator, Void context) {
            return null;
        }

        @Override
        public String visitVariableReference(ColumnRefOperator operator, Void context) {
            if (operator.getHints().contains(VariantPathRewriteRule.COLUMN_REF_HINT)) {
                return null;
            }
            return operator.getName();
        }

        @Override
        public String visitCastOperator(CastOperator operator, Void context) {
            // Stripping a non-identity cast can change predicate semantics and incorrectly prune files.
            // Any non-identity cast that still reaches this converter must remain a residual predicate.
            if (!operator.getType().equals(operator.getChild(0).getType())) {
                return null;
            }
            return operator.getChild(0).accept(this, context);
        }

        @Override
        public String visitSubfield(SubfieldOperator operator, Void context) {
            ScalarOperator child = operator.getChild(0);
            if (!(child instanceof ColumnRefOperator)) {
                return null;
            }
            ColumnRefOperator columnRefChild = ((ColumnRefOperator) child);
            if (columnRefChild.getHints().contains(VariantPathRewriteRule.COLUMN_REF_HINT)) {
                return null;
            }
            List<String> paths = new ImmutableList.Builder<String>()
                    .add(columnRefChild.getName()).addAll(operator.getFieldNames())
                    .build();
            return String.join(".", paths);
        }
    }
}
