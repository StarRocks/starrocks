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


package com.starrocks.sql.optimizer.rewrite.scalar;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionName;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.scalar.BetweenPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarcharType;
import mockit.Expectations;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.Month;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ImplicitCastRuleTest {

    @Test
    public void testCall() {
        Function fn = new Function(new FunctionName("add"), new Type[] {
                IntegerType.BIGINT, IntegerType.BIGINT}, IntegerType.BIGINT, true);

        CallOperator op = new CallOperator("add", IntegerType.BIGINT, Lists.newArrayList(
                ConstantOperator.createVarchar("1"),
                ConstantOperator.createBoolean(true),
                ConstantOperator.createBigint(1),
                ConstantOperator.createInt(1)
        ));

        new Expectations(op) {{
                op.getFunction();
                minTimes = 0;
                result = fn;
            }};

        ImplicitCastRule rule = new ImplicitCastRule();
        ScalarOperator result = rule.apply(op, null);

        assertEquals(OperatorType.CALL, result.getOpType());
        assertEquals(4, result.getChildren().size());

        assertTrue(result.getChild(0) instanceof CastOperator);
        assertTrue(result.getChild(1) instanceof CastOperator);
        assertFalse(result.getChild(2) instanceof CastOperator);
        assertTrue(result.getChild(3) instanceof CastOperator);

        assertEquals(IntegerType.BIGINT, result.getChild(0).getType());
        assertEquals(IntegerType.BIGINT, result.getChild(1).getType());
        assertEquals(IntegerType.BIGINT, result.getChild(2).getType());
        assertEquals(IntegerType.BIGINT, result.getChild(3).getType());

        assertEquals(VarcharType.VARCHAR, result.getChild(0).getChild(0).getType());
        assertEquals(BooleanType.BOOLEAN, result.getChild(1).getChild(0).getType());
        assertEquals(IntegerType.INT, result.getChild(3).getChild(0).getType());
    }

    @Test
    public void testBetweenPredicate() {
        BetweenPredicateOperator op = new BetweenPredicateOperator(false, ConstantOperator.createBigint(1),
                ConstantOperator.createVarchar("1"), ConstantOperator.createDate(LocalDateTime.now()));

        ImplicitCastRule rule = new ImplicitCastRule();
        ScalarOperator result = rule.apply(op, null);

        assertTrue(result.getChild(0) instanceof CastOperator);
        assertTrue(result.getChild(1) instanceof CastOperator);
        assertTrue(result.getChild(2) instanceof CastOperator);

        assertEquals(FloatType.DOUBLE, result.getChild(0).getType());
        assertEquals(FloatType.DOUBLE, result.getChild(1).getType());
        assertEquals(FloatType.DOUBLE, result.getChild(2).getType());

        assertEquals(VarcharType.VARCHAR, result.getChild(1).getChild(0).getType());
        assertEquals(DateType.DATE, result.getChild(2).getChild(0).getType());
    }

    @Test
    public void testBinaryPredicate() {
        BinaryPredicateOperator op =
                new BinaryPredicateOperator(BinaryType.EQ,
                        ConstantOperator.createVarchar("1"), ConstantOperator.createInt(1));

        ImplicitCastRule rule = new ImplicitCastRule();
        ScalarOperator result = rule.apply(op, null);

        assertTrue(result.getChild(0) instanceof ConstantOperator);
        assertTrue(result.getChild(1) instanceof CastOperator);

        assertEquals(PrimitiveType.VARCHAR, result.getChild(0).getType().getPrimitiveType());
        assertEquals(PrimitiveType.VARCHAR, result.getChild(1).getType().getPrimitiveType());

        assertTrue(result.getChild(1).getChild(0).getType().isInt());
    }

    @Test
    public void testEqualForNullBinaryPredicateWithConstNull() {
        BinaryPredicateOperator[] ops = new BinaryPredicateOperator[] {
                new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL,
                        ConstantOperator.createVarchar("a"),
                        ConstantOperator.createNull(FloatType.DOUBLE)),
                new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL,
                        ConstantOperator.createNull(FloatType.DOUBLE),
                        ConstantOperator.createVarchar("a")),
        };
        for (BinaryPredicateOperator op : ops) {
            ImplicitCastRule rule = new ImplicitCastRule();
            ScalarOperator result = rule.apply(op, null);

            assertTrue(result.getChild(0) instanceof ConstantOperator);
            assertTrue(result.getChild(1) instanceof ConstantOperator);

            assertEquals(PrimitiveType.VARCHAR, result.getChild(0).getType().getPrimitiveType());
            assertEquals(PrimitiveType.VARCHAR, result.getChild(1).getType().getPrimitiveType());
        }
    }

    @Test
    public void testEqualForNullBinaryPredicateWithoutConstNull() {
        BinaryPredicateOperator[] ops = new BinaryPredicateOperator[] {
                new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL,
                        ConstantOperator.createDate(LocalDateTime.of(2022, Month.JANUARY, 01, 0, 0, 0)),
                        new ColumnRefOperator(1, DateType.DATE, "date_col", true)
                ),
                new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL,
                        new ColumnRefOperator(1, DateType.DATE, "date_col", true),
                        ConstantOperator.createInt(20220111)
                ),
                new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL,
                        ConstantOperator.createVarchar("2022-01-01"),
                        new ColumnRefOperator(1, DateType.DATE, "date_col", true)
                ),
                new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL,
                        new ColumnRefOperator(1, DateType.DATE, "date_col", true),
                        ConstantOperator.createVarchar("2022-01-01")
                ),
        };
        for (BinaryPredicateOperator op : ops) {
            ImplicitCastRule rule = new ImplicitCastRule();
            ScalarOperator result = rule.apply(op, null);

            assertEquals(PrimitiveType.DATE, result.getChild(0).getType().getPrimitiveType());
            assertEquals(PrimitiveType.DATE, result.getChild(1).getType().getPrimitiveType());
        }
    }

    @Test
    public void testCompoundPredicate() {
        CompoundPredicateOperator op =
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                        ConstantOperator.createVarchar("1"), ConstantOperator.createInt(1));

        ImplicitCastRule rule = new ImplicitCastRule();
        ScalarOperator result = rule.apply(op, null);

        assertTrue(result.getChild(0) instanceof CastOperator);
        assertTrue(result.getChild(1) instanceof CastOperator);

        assertTrue(result.getChild(0).getType().isBoolean());
        assertTrue(result.getChild(1).getType().isBoolean());

        assertTrue(result.getChild(0).getChild(0).getType().isVarchar());
        assertTrue(result.getChild(1).getChild(0).getType().isInt());
    }

    @Test
    public void testInPredicate() {
        InPredicateOperator op = new InPredicateOperator(ConstantOperator.createBigint(1),
                ConstantOperator.createVarchar("1"), ConstantOperator.createDate(LocalDateTime.now()));

        ImplicitCastRule rule = new ImplicitCastRule();
        ScalarOperator result = rule.apply(op, null);

        assertTrue(result.getChild(0) instanceof CastOperator);
        assertTrue(result.getChild(1) instanceof ConstantOperator);
        assertTrue(result.getChild(2) instanceof CastOperator);

        assertEquals(VarcharType.VARCHAR, result.getChild(0).getType());
        assertEquals(VarcharType.VARCHAR, result.getChild(1).getType());
        assertEquals(VarcharType.VARCHAR, result.getChild(2).getType());

        assertTrue(result.getChild(0).getChild(0).getType().isBigint());
        assertTrue(result.getChild(2).getChild(0).getType().isDate());

        // date_format(str_to_date('20241209','%Y%m%d'),'%Y-%m-%d 00:00:00') in (str_to_date('20241209','%Y%m%d'),str_to_date('20241208','%Y%m%d'))
        InPredicateOperator op1 = new InPredicateOperator(ConstantOperator.createVarchar("2024-12-09 00:00:00"),
                ConstantOperator.createDate(LocalDate.of(2024, 12, 9).atStartOfDay()),
                ConstantOperator.createDate(LocalDateTime.now()));
        ScalarOperator result1 = rule.apply(op1, null);
        assertTrue(result1.getChild(0).getType().isDateType());
        assertTrue(result1.getChild(1).getType().isDateType());
        assertTrue(result1.getChild(2).getType().isDateType());

    }

    @Test
    public void testIntegralDecimalBinaryPredicates() {
        Type decimalType = TypeFactory.createDecimalV3NarrowestType(20, 1);
        ColumnRefOperator column = new ColumnRefOperator(1, IntegerType.BIGINT, "company_id", true);
        for (BinaryType binaryType : BinaryType.values()) {
            for (boolean constantFirst : new boolean[] {false, true}) {
                ConstantOperator constant = ConstantOperator.createDecimal(new BigDecimal("80940.0"), decimalType);
                BinaryPredicateOperator predicate = new BinaryPredicateOperator(binaryType,
                        constantFirst ? constant : column, constantFirst ? column : constant);
                ScalarOperator result = new ImplicitCastRule().apply(predicate, null);
                assertEquals(column, result.getChild(constantFirst ? 1 : 0));
                assertEquals(ConstantOperator.createBigint(80940), result.getChild(constantFirst ? 0 : 1));
                assertEquals(binaryType, ((BinaryPredicateOperator) result).getBinaryType());
            }
        }
        BinaryPredicateOperator positiveCount = new BinaryPredicateOperator(BinaryType.GT, column,
                ConstantOperator.createDecimal(new BigDecimal("0.0"), decimalType));
        ScalarOperator result = new ImplicitCastRule().apply(positiveCount, null);
        assertEquals(column, result.getChild(0));
        assertEquals(ConstantOperator.createBigint(0), result.getChild(1));
    }

    @Test
    public void testIntegralDecimalInAndNotInPreserveNull() {
        Type decimalType = TypeFactory.createDecimalV3NarrowestType(20, 1);
        ColumnRefOperator column = new ColumnRefOperator(1, IntegerType.BIGINT, "action", true);
        for (boolean notIn : new boolean[] {false, true}) {
            InPredicateOperator predicate = new InPredicateOperator(notIn, column,
                    ConstantOperator.createDecimal(new BigDecimal("21.0"), decimalType),
                    ConstantOperator.createDecimal(new BigDecimal("23.0"), decimalType),
                    ConstantOperator.createNull(decimalType));
            InPredicateOperator result = (InPredicateOperator) new ImplicitCastRule().apply(predicate, null);
            assertEquals(notIn, result.isNotIn());
            assertEquals(column, result.getChild(0));
            assertEquals(ConstantOperator.createBigint(21), result.getChild(1));
            assertEquals(ConstantOperator.createBigint(23), result.getChild(2));
            assertEquals(ConstantOperator.createNull(IntegerType.BIGINT), result.getChild(3));
        }
    }

    @Test
    public void testDecimalInDoesNotPartiallyNarrow() {
        Type decimalType = TypeFactory.createDecimalV3NarrowestType(20, 1);
        ColumnRefOperator column = new ColumnRefOperator(1, IntegerType.BIGINT, "action", true);
        for (boolean notIn : new boolean[] {false, true}) {
            for (String value : new String[] {"23.5", "9223372036854775808.0"}) {
                ConstantOperator fractionalOrOverflow = ConstantOperator.createDecimal(new BigDecimal(value), decimalType);
                InPredicateOperator predicate = new InPredicateOperator(notIn, column,
                        ConstantOperator.createDecimal(new BigDecimal("21.0"), decimalType),
                        fractionalOrOverflow, ConstantOperator.createNull(decimalType));
                InPredicateOperator result = (InPredicateOperator) new ImplicitCastRule().apply(predicate, null);
                assertEquals(notIn, result.isNotIn());
                assertTrue(result.getChild(0) instanceof CastOperator, value);
                assertEquals(column, result.getChild(0).getChild(0));
                assertEquals(fractionalOrOverflow, result.getChild(2));
                assertTrue(((ConstantOperator) result.getChild(3)).isNull());
                assertEquals(4, result.getChildren().size());
            }
        }
    }


    @Test
    public void testLikePredicateOperator() {
        LikePredicateOperator op =
                new LikePredicateOperator(ConstantOperator.createVarchar("1"), ConstantOperator.createInt(1));

        ImplicitCastRule rule = new ImplicitCastRule();
        ScalarOperator result = rule.apply(op, null);

        assertFalse(result.getChild(0) instanceof CastOperator);
        assertTrue(result.getChild(1) instanceof CastOperator);

        assertTrue(result.getChild(0).getType().isVarchar());
        assertTrue(result.getChild(1).getType().isVarchar());

        assertTrue(result.getChild(1).getChild(0).getType().isInt());
    }
}