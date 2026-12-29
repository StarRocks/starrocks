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

package com.starrocks.connector.lance;

import com.starrocks.catalog.Column;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LargeInPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperatorVisitor;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Translates a StarRocks {@link ScalarOperator} predicate tree into a Lance filter string in
 * DataFusion SQL dialect, which the native Lance reader accepts via {@code Scanner::filter(&str)}.
 *
 * <p>The translation is <b>partial and best-effort</b>: only operators whose DataFusion rendering
 * has identical semantics to StarRocks are emitted; anything unsupported yields {@code null} and
 * is left for StarRocks to evaluate post-decode (the residual predicate). Because StarRocks always
 * re-checks the full predicate, a filter that prunes too little is harmless while one that prunes
 * too much is impossible by construction.
 *
 * <p>Only top-level columns are considered. Use the scan's source column mapping, never a
 * projected alias or the SQL spelling of a case-insensitive column reference.
 */
public class ScalarOperatorToLanceSql {
    // Bound the extra Thrift payload and the work done by the native SQL parser.
    private static final int MAX_FILTER_LENGTH = 16 * 1024;
    private static final int MAX_IN_VALUES = 256;

    public record Translation(String filter, Map<String, Set<String>> indexCandidates) {
    }

    /**
     * Translates a conjunction of predicates into a Lance SQL filter string. Each conjunct is
     * converted independently; successfully converted conjuncts are AND-joined. Returns empty if
     * nothing is pushable (the caller then pushes no filter and relies on post-decode evaluation).
     */
    public Optional<String> translate(List<ScalarOperator> conjuncts, Map<ColumnRefOperator, Column> columns) {
        return translateForScan(conjuncts, columns).map(Translation::filter);
    }

    public Optional<Translation> translateForScan(List<ScalarOperator> conjuncts, Map<ColumnRefOperator, Column> columns) {
        LanceSqlVisitor visitor = new LanceSqlVisitor(columns);
        Map<String, Set<String>> candidates = new HashMap<>();
        List<String> pushed = new ArrayList<>();
        int length = 0;
        for (ScalarOperator conjunct : conjuncts) {
            String sql = conjunct.accept(visitor, new Context(false));
            if (sql != null && sql.length() + length <= MAX_FILTER_LENGTH) {
                pushed.add(sql);
                collectCandidate(conjunct, columns, candidates);
                length += sql.length() + " AND ".length();
            }
        }
        if (pushed.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new Translation(String.join(" AND ", pushed), candidates));
    }

    // Only positive, successfully translated top-level conjuncts can direct scalar grouping.
    private static void collectCandidate(ScalarOperator predicate, Map<ColumnRefOperator, Column> columns,
                                         Map<String, Set<String>> candidates) {
        Set<String> types;
        if (predicate instanceof BinaryPredicateOperator binary) {
            types = switch (binary.getBinaryType()) {
                case EQ -> Set.of("SCALAR", "BTREE", "BITMAP", "ZONEMAP");
                case LT, LE, GT, GE -> Set.of("SCALAR", "BTREE", "ZONEMAP");
                default -> Set.of();
            };
        } else if (predicate instanceof InPredicateOperator in && !in.isNotIn()) {
            types = Set.of("SCALAR", "BTREE", "BITMAP");
        } else {
            return;
        }
        if (!types.isEmpty() && predicate.getChild(0) instanceof ColumnRefOperator ref) {
            candidates.computeIfAbsent(columns.get(ref).getName(), ignored -> new HashSet<>()).addAll(types);
        }
    }

    /** Visitor context; {@code insideNot} tracks whether we are under a logical NOT. */
    private record Context(boolean insideNot) {
        Context withInsideNot() {
            return new Context(true);
        }
    }

    private static class LanceSqlVisitor extends ScalarOperatorVisitor<String, Context> {

        private final Map<ColumnRefOperator, Column> columns;

        private LanceSqlVisitor(Map<ColumnRefOperator, Column> columns) {
            this.columns = columns;
        }

        private String columnName(ScalarOperator operator) {
            // Only an identity cast can be stripped without changing the comparison.
            while (operator instanceof CastOperator && operator.getType().equals(operator.getChild(0).getType())) {
                operator = operator.getChild(0);
            }
            if (!(operator instanceof ColumnRefOperator ref)) {
                return null;
            }
            Column column = columns.get(ref);
            if (column == null || !column.getType().equals(ref.getType()) || !ref.getType().isScalarType()) {
                return null;
            }
            String name = column.getName();
            // Lance parses double quotes as string literals. Avoid nested paths, system columns
            // and names that could terminate a backtick-quoted identifier.
            if (name.isEmpty() || name.startsWith("_") || name.contains(".") || name.contains("`")
                    || name.chars().anyMatch(Character::isISOControl)) {
                return null;
            }
            return "`" + name + "`";
        }

        @Override
        public String visit(ScalarOperator scalarOperator, Context context) {
            // Default: not pushable, leave as residual.
            return null;
        }

        @Override
        public String visitCompoundPredicate(CompoundPredicateOperator operator, Context context) {
            int expected = operator.getCompoundType() == CompoundPredicateOperator.CompoundType.NOT ? 1 : 2;
            if (operator.getChildren().size() != expected) {
                return null;
            }
            switch (operator.getCompoundType()) {
                case NOT:
                    return visitNot(operator, context);
                case AND:
                    return visitAnd(operator, context);
                case OR:
                    return visitOr(operator, context);
                default:
                    return null;
            }
        }

        private String visitNot(CompoundPredicateOperator operator, Context context) {
            String child = operator.getChild(0).accept(this, context.withInsideNot());
            return child == null ? null : "NOT (" + child + ")";
        }

        private String visitAnd(CompoundPredicateOperator operator, Context context) {
            String left = operator.getChild(0).accept(this, context);
            String right = operator.getChild(1).accept(this, context);
            if (left != null && right != null) {
                return "(" + left + " AND " + right + ")";
            }
            // Partial pushdown of AND is safe only outside a NOT: AND(a, b) is more restrictive
            // than either side, so pushing one side still correctly over-approximates. Inside a
            // NOT this would over-filter, since NOT(AND(a, b)) = OR(NOT a, NOT b).
            if (!context.insideNot()) {
                if (left != null) {
                    return left;
                }
                if (right != null) {
                    return right;
                }
            }
            return null;
        }

        private String visitOr(CompoundPredicateOperator operator, Context context) {
            String left = operator.getChild(0).accept(this, context);
            String right = operator.getChild(1).accept(this, context);
            // OR requires both sides to convert; a dropped disjunct would wrongly narrow the result.
            if (left == null || right == null) {
                return null;
            }
            return "(" + left + " OR " + right + ")";
        }

        @Override
        public String visitBinaryPredicate(BinaryPredicateOperator operator, Context context) {
            String op = binaryOperator(operator.getBinaryType());
            if (op == null) {
                return null;
            }
            String column = columnName(operator.getChild(0));
            String literal = formatLiteral(operator.getChild(0), operator.getChild(1));
            if (column == null || literal == null) {
                return null;
            }
            return column + " " + op + " " + literal;
        }

        @Override
        public String visitIsNullPredicate(IsNullPredicateOperator operator, Context context) {
            String column = columnName(operator.getChild(0));
            if (column == null) {
                return null;
            }
            return column + (operator.isNotNull() ? " IS NOT NULL" : " IS NULL");
        }

        @Override
        public String visitInPredicate(InPredicateOperator operator, Context context) {
            String column = columnName(operator.getChild(0));
            if (column == null) {
                return null;
            }
            // LargeInPredicateOperator keeps only the first value among its children.
            if (operator.isSubquery() || operator instanceof LargeInPredicateOperator
                    || operator.getListChildren().size() > MAX_IN_VALUES) {
                return null;
            }
            List<String> values = new ArrayList<>();
            for (ScalarOperator child : operator.getListChildren()) {
                String literal = formatLiteral(operator.getChild(0), child);
                if (literal == null) {
                    return null;
                }
                values.add(literal);
            }
            if (values.isEmpty()) {
                return null;
            }
            String keyword = operator.isNotIn() ? " NOT IN (" : " IN (";
            return column + keyword + String.join(", ", values) + ")";
        }
    }

    /** Maps a StarRocks binary operator to its DataFusion SQL form, or null if not pushable. */
    private static String binaryOperator(BinaryType type) {
        switch (type) {
            case EQ:
                return "=";
            case NE:
                return "<>";
            case LT:
                return "<";
            case LE:
                return "<=";
            case GT:
                return ">";
            case GE:
                return ">=";
            default:
                // EQ_FOR_NULL (<=>) has no safe DataFusion equivalent here.
                return null;
        }
    }

    private static String formatLiteral(ScalarOperator column, ScalarOperator value) {
        if (!(value instanceof ConstantOperator constant) || constant.isNull()
                || !column.getType().equals(constant.getType())) {
            return null;
        }
        // SMALLINT, INT and BIGINT also represent widened UInt8, UInt16 and UInt32 fields.
        // Without the Arrow type, only push literals in the intersection of the two domains.
        // Leave strings, floating point and timestamps to StarRocks (collation, NaN, precision).
        return switch (constant.getType().getPrimitiveType()) {
            case BOOLEAN -> constant.getBoolean() ? "TRUE" : "FALSE";
            case TINYINT -> Byte.toString(constant.getTinyInt());
            case SMALLINT -> unsignedLiteral(constant.getSmallint(), 0xffL);
            case INT -> unsignedLiteral(constant.getInt(), 0xffffL);
            case BIGINT -> unsignedLiteral(constant.getBigint(), 0xffffffffL);
            default -> null;
        };
    }

    private static String unsignedLiteral(long value, long max) {
        return value >= 0 && value <= max ? Long.toString(value) : null;
    }
}
