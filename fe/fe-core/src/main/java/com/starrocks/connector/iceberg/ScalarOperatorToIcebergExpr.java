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
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.qe.ConnectContext;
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
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.math.RoundingMode;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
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
        for (ScalarOperator operator : operators) {
            Expression filterExpr = operator.accept(visitor, effectiveContext);
            if (filterExpr == null) {
                if (strict) {
                    LOG.debug("Strict mode: cannot convert operator {}", operator.debugString());
                    return null;
                }
                continue;
            }

            try {
                Binder.bind(context.getSchema(), filterExpr, false);
                expressions.add(filterExpr);
            } catch (ValidationException e) {
                if (strict) {
                    LOG.debug("Strict mode: bind failed, {}", operator.debugString());
                    return null;
                }
                LOG.error("binding to the table schema failed, cannot be pushed down scanOperator: {}",
                        operator.debugString());
            }
        }

        LOG.debug("Number of predicates pushed down / Total number of predicates: {}/{}",
                expressions.size(), operators.size());
        return expressions.stream().reduce(Expressions.alwaysTrue(), Expressions::and);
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
            String columnName = getColumnName(operator.getChild(0));
            if (columnName == null) {
                return convertDateTruncDayEquality(operator, context);
            }

            Type icebergType = getResultType(columnName, context);
            if (icebergType == null) {
                // not a column of the table schema (e.g. the _pos / _file metadata columns): the BE filters it
                return null;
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

        private Expression convertDateTruncDayEquality(BinaryPredicateOperator operator, IcebergContext context) {
            // Leave NOT residual: Iceberg's two-valued negation must not turn a SQL UNKNOWN into a match.
            if (context.isStrict() || context.isInsideNot() || operator.getBinaryType() != BinaryType.EQ
                    || !(operator.getChild(0) instanceof CallOperator call)
                    || !FunctionSet.DATE_TRUNC.equalsIgnoreCase(call.getFnName())
                    || call.getChildren().size() != 2 || !call.getType().isDatetime()
                    || !call.getChild(1).getType().isDatetime()
                    || !(call.getChild(0) instanceof ConstantOperator unit)
                    || unit.isNull() || !unit.getType().isStringType() || !"day".equalsIgnoreCase(unit.getVarchar())
                    || !(operator.getChild(1) instanceof ConstantOperator value)
                    || value.isNull() || !value.getType().isDatetime()) {
                return null;
            }

            String columnName = getColumnName(call.getChild(1));
            if (columnName == null) {
                return null;
            }
            Type icebergType = getResultType(columnName, context);
            if (icebergType == null || icebergType.typeId() != Type.TypeID.TIMESTAMP) {
                return null;
            }

            LocalDateTime lower = value.getDatetime();
            if (!lower.toLocalTime().equals(LocalTime.MIDNIGHT)) {
                return null;
            }
            boolean timestampWithZone = Types.TimestampType.withZone().equals(icebergType);
            // A background planning thread has no query session time zone to interpret TIMESTAMPTZ.
            if (timestampWithZone && ConnectContext.get() == null) {
                return null;
            }
            ZoneId zone = timestampWithZone ? TimeUtils.getTimeZone().toZoneId() : ZoneOffset.UTC;
            // A BE may use parquet_fast_timezone_conversion, which reads TIMESTAMPTZ with the
            // current fixed offset instead of each value's historical offset. FE cannot observe that
            // per-BE setting, so only derive a range when both reading modes have identical semantics.
            if (!zone.getRules().isFixedOffset()) {
                return null;
            }
            try {
                LocalDateTime upper = lower.plusDays(1);
                long lowerMicros = Math.multiplyExact(lower.atZone(zone).toEpochSecond(), 1_000_000L);
                long upperMicros = Math.multiplyExact(upper.atZone(zone).toEpochSecond(), 1_000_000L);
                return and(greaterThanOrEqual(columnName, lowerMicros), lessThan(columnName, upperMicros));
            } catch (DateTimeException | ArithmeticException e) {
                return null;
            }
        }


        @Override
        public Expression visitLargeInPredicate(LargeInPredicateOperator operator, IcebergContext context) {
            throw new UnsupportedOperationException("not support large in predicate in the ScalarOperatorToIcebergExpr");
        }

        @Override
        public Expression visitInPredicate(InPredicateOperator operator, IcebergContext context) {
            String columnName = getColumnName(operator.getChild(0));
            if (columnName == null) {
                return null;
            }

            Type icebergType = getResultType(columnName, context);
            if (icebergType == null) {
                return null;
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

            if (operator.getLikeType() == LikePredicateOperator.LikeType.LIKE && getResultType(columnName, context) != null) {
                if (operator.getChild(1).getType().isStringType()) {
                    String literal = (String) getLiteralValue(operator.getChild(1), getResultType(columnName, context));
                    if (literal == null) {
                        return null;
                    }
                    // Do not interpret SQL escapes or '_' as literal prefix characters.
                    int firstWildcard = literal.indexOf('%');
                    if (firstWildcard < 0 || literal.indexOf('_') >= 0 || literal.indexOf('\\') >= 0) {
                        return null;
                    }
                    if (firstWildcard == literal.length() - 1) {
                        // A single trailing '%' is exactly startsWith, including the existing '%' case.
                        return startsWith(columnName, literal.substring(0, firstWildcard));
                    }
                    // A complex LIKE only implies startsWith: retain the complete row predicate and use
                    // this superset for inclusive pruning, never under NOT or for strict conversion.
                    if (firstWildcard > 0 && !context.isStrict() && !context.isInsideNot()
                            && operator.getChild(0) instanceof ColumnRefOperator
                            && operator.getChild(0).getType().isVarchar()
                            && getResultType(columnName, context).typeId() == Type.TypeID.STRING) {
                        return startsWith(columnName, literal.substring(0, firstWildcard));
                    }
                }
            }
            return null;
        }

        @Override
        public Expression visit(ScalarOperator scalarOperator, IcebergContext context) {
            return null;
        }
    }

    private static Object getLiteralValue(ScalarOperator operator, Type icebergType) {
        if (operator == null) {
            return null;
        }

        return operator.accept(new ExtractLiteralValue(), icebergType);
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
                    Instant instant = operator.getDatetime().atZone(zoneId).toInstant();
                    return Math.addExact(Math.multiplyExact(instant.getEpochSecond(), 1_000_000L),
                            instant.getNano() / 1000);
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
            List<String> paths = new ImmutableList.Builder<String>()
                    .add(columnRefChild.getName()).addAll(operator.getFieldNames())
                    .build();
            return String.join(".", paths);
        }
    }
}
