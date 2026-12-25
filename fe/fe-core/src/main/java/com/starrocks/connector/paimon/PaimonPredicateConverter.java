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


package com.starrocks.connector.paimon;

import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.sql.ast.expression.BoolLiteral;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LargeInPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperatorVisitor;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.StringType;
import com.starrocks.type.VarbinaryType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BinaryType;
import org.apache.paimon.types.BooleanType;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.SmallIntType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.TinyIntType;
import org.apache.paimon.types.VarCharType;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.paimon.data.Timestamp.fromLocalDateTime;

public class PaimonPredicateConverter extends ScalarOperatorVisitor<Predicate, PaimonPredicateContext> {
    private static final Logger LOG = LogManager.getLogger(PaimonPredicateConverter.class);
    private final PredicateBuilder builder;
    private final List<String> fieldNames;
    private final List<DataType> fieldTypes;

    public PaimonPredicateConverter(RowType rowType) {
        this.builder = new PredicateBuilder(rowType);
        this.fieldTypes = rowType.getFieldTypes();
        this.fieldNames = rowType.getFields().stream().map(DataField::name).collect(Collectors.toList());
    }

    public Predicate convert(ScalarOperator operator) {
        if (operator == null) {
            return null;
        }
        return operator.accept(this, null);
    }

    @Override
    public Predicate visit(ScalarOperator scalarOperator, PaimonPredicateContext context) {
        return null;
    }

    @Override
    public Predicate visitCompoundPredicate(CompoundPredicateOperator operator, PaimonPredicateContext context) {
        CompoundPredicateOperator.CompoundType op = operator.getCompoundType();
        if (op == CompoundPredicateOperator.CompoundType.NOT) {
            if (operator.getChild(0) instanceof LikePredicateOperator) {
                return null;
            }
            PaimonPredicateContext paimonPredicateContext = new PaimonPredicateContext();
            paimonPredicateContext.setParentPredicateOperator(operator);
            Predicate expression = operator.getChild(0).accept(this, paimonPredicateContext);
            if (expression != null) {
                return expression.negate().orElse(null);
            }
        } else {
            Predicate left = operator.getChild(0).accept(this, context);
            Predicate right = operator.getChild(1).accept(this, context);
            CompoundPredicateOperator parentPredicateOperator = null;
            if (context != null && context.getParentPredicateOperator() != null) {
                parentPredicateOperator = context.getParentPredicateOperator();
            }
            if (left != null && right != null) {
                return (op == CompoundPredicateOperator.CompoundType.OR) ? PredicateBuilder.or(left, right) :
                        PredicateBuilder.and(left, right);
            } else if (parentPredicateOperator != null &&
                    parentPredicateOperator.getCompoundType() == CompoundPredicateOperator.CompoundType.NOT) {
                return null;
            } else if (left != null && op == CompoundPredicateOperator.CompoundType.AND) {
                //if op=and, return the predicates that are not null.
                return left;
            } else if (right != null && op == CompoundPredicateOperator.CompoundType.AND) {
                return right;
            }
        }
        return null;
    }

    @Override
    public Predicate visitIsNullPredicate(IsNullPredicateOperator operator, PaimonPredicateContext context) {
        String columnName = getColumnName(operator.getChild(0));
        if (columnName == null) {
            return null;
        }
        int idx = fieldNames.indexOf(columnName);
        if (idx < 0) {
            return null;
        }
        if (operator.isNotNull()) {
            return builder.isNotNull(idx);
        } else {
            return builder.isNull(idx);
        }
    }

    @Override
    public Predicate visitBinaryPredicate(BinaryPredicateOperator operator, PaimonPredicateContext context) {
        ScalarOperator left = operator.getChild(0);
        ScalarOperator right = operator.getChild(1);
        var binaryType = operator.getBinaryType();
        String columnName = getColumnName(left);
        if (columnName == null) {
            columnName = getColumnName(right);
            if (columnName == null) {
                return null;
            }
            right = left;
            binaryType = binaryType.commutative();
        }
        int idx = fieldNames.indexOf(columnName);
        if (idx < 0) {
            return null;
        }
        Object literal = getLiteral(right, fieldTypes.get(idx));
        if (literal == null) {
            return null;
        }
        if (fieldTypes.get(idx) instanceof BooleanType) {
            literal = convertBoolLiteralValue(literal);
        }
        switch (binaryType) {
            case LT:
                return builder.lessThan(idx, literal);
            case LE:
                return builder.lessOrEqual(idx, literal);
            case GT:
                return builder.greaterThan(idx, literal);
            case GE:
                return builder.greaterOrEqual(idx, literal);
            case EQ:
                return builder.equal(idx, literal);
            case NE:
                return builder.notEqual(idx, literal);
            default:
                return null;
        }
    }

    @Override
    public Predicate visitLargeInPredicate(LargeInPredicateOperator operator, PaimonPredicateContext context) {
        // The constants are not represented by the normal IN children. Leave evaluation to StarRocks.
        return null;
    }

    @Override
    public Predicate visitInPredicate(InPredicateOperator operator, PaimonPredicateContext context) {
        String columnName = getColumnName(operator.getChild(0));
        if (columnName == null) {
            return null;
        }
        int idx = fieldNames.indexOf(columnName);
        if (idx < 0) {
            return null;
        }
        List<ScalarOperator> valuesOperatorList = operator.getListChildren();
        List<Object> literalValues = new ArrayList<>(valuesOperatorList.size());
        for (ScalarOperator valueOperator : valuesOperatorList) {
            Object value = getLiteral(valueOperator, fieldTypes.get(idx));
            if (value == null) {
                return null;
            }
            if (fieldTypes.get(idx) instanceof BooleanType) {
                value = convertBoolLiteralValue(value);
            }
            literalValues.add(value);
        }

        if (operator.isNotIn()) {
            return builder.notIn(idx, literalValues);
        } else {
            return builder.in(idx, literalValues);
        }
    }

    @Override
    public Predicate visitLikePredicateOperator(LikePredicateOperator operator, PaimonPredicateContext context) {
        String columnName = getColumnName(operator.getChild(0));
        if (columnName == null) {
            return null;
        }

        int idx = fieldNames.indexOf(columnName);
        if (idx < 0) {
            return null;
        }
        if (operator.getLikeType() == LikePredicateOperator.LikeType.LIKE) {
            if (operator.getChild(1).getType().isStringType()) {
                Object objectLiteral = getLiteral(operator.getChild(1), fieldTypes.get(idx));
                if (!(objectLiteral instanceof BinaryString prefix)) {
                    return null;
                }
                String literal = prefix.toString();
                // startsWith compares the prefix against the file statistics as a plain string, so a pattern
                // still holding SQL wildcards prunes data files that do hold matching rows: '_' matches any
                // single character, and '\' escapes the character behind it, including a trailing '%' that is
                // then not a wildcard at all. FlussPredicateConverter rejects the same two.
                if (literal.length() > 1 && literal.indexOf("%") == literal.length() - 1 && literal.charAt(0) != '%'
                        && literal.indexOf('_') < 0 && literal.indexOf('\\') < 0) {
                    return builder.startsWith(idx, BinaryString.fromString(literal.substring(0, literal.length() - 1)));
                }
            }
        }
        return null;
    }

    @Override
    public Predicate visitCall(CallOperator operator, PaimonPredicateContext context) {
        if (!"starts_with".equalsIgnoreCase(operator.getFnName()) || operator.getChildren().size() != 2) {
            return null;
        }
        String columnName = getColumnName(operator.getChild(0));
        if (columnName == null) {
            return null;
        }
        int idx = fieldNames.indexOf(columnName);
        if (idx < 0 || !(fieldTypes.get(idx) instanceof VarCharType)) {
            return null;
        }
        if (!operator.getChild(1).getType().isStringType()) {
            return null;
        }
        Object objectLiteral = getLiteral(operator.getChild(1), fieldTypes.get(idx));
        if (!(objectLiteral instanceof BinaryString)) {
            return null;
        }
        return builder.startsWith(idx, objectLiteral);
    }

    private Object getLiteral(ScalarOperator operator, DataType dataType) {
        if (operator == null) {
            return null;
        }

        return operator.accept(new PaimonPredicateConverter.ExtractLiteralValue(), dataType);
    }

    private static class ExtractLiteralValue extends ScalarOperatorVisitor<Object, DataType> {
        @Override
        public Object visit(ScalarOperator scalarOperator, DataType dataType) {
            return null;
        }

        @Override
        public Object visitConstant(ConstantOperator operator, DataType dataType) {
            if (operator.isNull()) {
                return null;
            }
            if (needCast(operator.getType().getPrimitiveType(), dataType)) {
                operator = tryCastToResultType(operator, dataType);
            }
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
                case DECIMAL128: {
                    // paimon serializes the literal with the column's precision/scale
                    if (!(dataType instanceof DecimalType)) {
                        return null;
                    }
                    DecimalType columnType = (DecimalType) dataType;
                    BigDecimal bigDecimal = operator.getDecimal();
                    if (bigDecimal.stripTrailingZeros().scale() > columnType.getScale()) {
                        return null;
                    }
                    return Decimal.fromBigDecimal(bigDecimal, columnType.getPrecision(), columnType.getScale());
                }
                case HLL:
                case VARCHAR:
                case CHAR:
                    return BinaryString.fromString(operator.getVarchar());
                case DATE:
                    LocalDate localDate = operator.getDate().toLocalDate();
                    LocalDate epochDay = Instant.ofEpochSecond(0).atOffset(ZoneOffset.UTC).toLocalDate();
                    return (int) ChronoUnit.DAYS.between(epochDay, localDate);
                case DATETIME:
                    return fromLocalDateTime(operator.getDatetime());
                default:
                    return null;
            }
        }

        private boolean needCast(PrimitiveType sourceType, DataType dataType) {
            return switch (sourceType) {
                case BOOLEAN -> !(dataType instanceof BooleanType);
                case TINYINT -> !(dataType instanceof TinyIntType);
                case SMALLINT -> !(dataType instanceof SmallIntType);
                case INT -> !(dataType instanceof IntType);
                case BIGINT -> !(dataType instanceof BigIntType);
                case FLOAT -> !(dataType instanceof FloatType);
                case DOUBLE -> !(dataType instanceof DoubleType);
                case DECIMALV2, DECIMAL32, DECIMAL64, DECIMAL128 -> !(dataType instanceof DecimalType);
                case HLL, VARCHAR -> !(dataType instanceof VarCharType);
                case CHAR -> !(dataType instanceof CharType);
                case DATE -> !(dataType instanceof DateType);
                case DATETIME -> !(dataType instanceof TimestampType);
                default -> true;
            };
        }

        private ConstantOperator tryCastToResultType(ConstantOperator operator, DataType dataType) {
            Optional<ConstantOperator> res = Optional.empty();
            if (dataType instanceof BooleanType) {
                res = operator.castTo(com.starrocks.type.BooleanType.BOOLEAN);
            } else if (dataType instanceof DateType) {
                res = operator.castTo(com.starrocks.type.DateType.DATE);
            } else if (dataType instanceof TimestampType) {
                res = operator.castTo(com.starrocks.type.DateType.DATETIME);
            } else if (dataType instanceof VarCharType) {
                res = operator.castTo(StringType.STRING);
            } else if (dataType instanceof CharType) {
                res = operator.castTo(com.starrocks.type.CharType.CHAR);
            } else if (dataType instanceof BinaryType) {
                res = operator.castTo(VarbinaryType.VARBINARY);
            } else if (dataType instanceof IntType) {
                res = operator.castTo(IntegerType.INT);
            } else if (dataType instanceof BigIntType) {
                res = operator.castTo(IntegerType.BIGINT);
            } else if (dataType instanceof TinyIntType) {
                res = operator.castTo(IntegerType.TINYINT);
            } else if (dataType instanceof SmallIntType) {
                res = operator.castTo(IntegerType.SMALLINT);
            } else if (dataType instanceof FloatType) {
                res = operator.castTo(com.starrocks.type.FloatType.FLOAT);
            } else if (dataType instanceof DoubleType) {
                res = operator.castTo(com.starrocks.type.FloatType.DOUBLE);
            } else if (dataType instanceof DecimalType) {
                res = operator.castTo(com.starrocks.type.DecimalType.DEFAULT_DECIMAL128);
            }
            // Never compare a partition value with a literal of the source type after a failed cast.
            return res.orElse(null);
        }
    }

    // Support both 0/1 and true/false for boolean type
    private static Object convertBoolLiteralValue(Object literalValue) {
        try {
            return new BoolLiteral(String.valueOf(literalValue)).getValue();
        } catch (Exception e) {
            throw new StarRocksConnectorException("Failed to convert %s to boolean type", literalValue);
        }
    }

    private String getColumnName(ScalarOperator operator) {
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

        public String visitVariableReference(ColumnRefOperator operator, Void context) {
            return operator.getName();
        }
    }
}
