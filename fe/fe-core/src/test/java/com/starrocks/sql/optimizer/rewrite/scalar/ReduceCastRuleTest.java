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
import com.starrocks.qe.GlobalVariable;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.CharType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ReduceCastRuleTest {

    @Test
    public void testWideIntegerComparisonWithDouble() {
        for (Type type : Arrays.asList(IntegerType.BIGINT, IntegerType.LARGEINT)) {
            ColumnRefOperator id = new ColumnRefOperator(1, type, "id", false);
            for (double value : new double[] {0x1.0p53, -0x1.0p53, 0x1.0p60, -0x1.0p60}) {
                ConstantOperator literal = ConstantOperator.createDouble(value);
                BinaryPredicateOperator explicit = new BinaryPredicateOperator(BinaryType.EQ,
                        new CastOperator(FloatType.DOUBLE, id), literal);
                assertEquals(FloatType.DOUBLE,
                        new ReduceCastRule().apply(explicit, null).getChild(0).getType());
                BinaryPredicateOperator implicit = new BinaryPredicateOperator(BinaryType.LT, id, literal);
                assertEquals(FloatType.DOUBLE,
                        new ImplicitCastRule().apply(implicit, null).getChild(0).getType());
            }
            for (long value : new long[] {9007199254740991L, -9007199254740991L}) {
                BinaryPredicateOperator safe = new BinaryPredicateOperator(BinaryType.EQ,
                        new CastOperator(FloatType.DOUBLE, id), ConstantOperator.createDouble(value));
                assertEquals(id, new ReduceCastRule().apply(safe, null).getChild(0));
            }
        }
    }

    @Test
    public void testDuplicateCastReduceFail() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();

        ScalarOperator operator =
                new CastOperator(IntegerType.BIGINT, new CastOperator(IntegerType.INT, ConstantOperator.createChar("hello")));

        ScalarOperator result = rule.apply(operator, null);

        assertEquals(OperatorType.CALL, result.getOpType());
        assertTrue(result instanceof CastOperator);

        assertTrue(result.getType().isBigint());
        assertEquals(OperatorType.CALL, result.getChild(0).getOpType());
        assertTrue(result.getChild(0).getChild(0).getType().isChar());
    }

    @Test
    public void testDuplicateCastReduceSuccess() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();

        ScalarOperator operator = new CastOperator(IntegerType.BIGINT,
                new CastOperator(IntegerType.INT, ConstantOperator.createSmallInt((short) 3)));

        ScalarOperator result = rule.apply(operator, null);

        assertEquals(OperatorType.CALL, result.getOpType());
        assertTrue(result instanceof CastOperator);

        assertTrue(result.getType().isBigint());
        assertEquals(OperatorType.CONSTANT, result.getChild(0).getOpType());
        assertTrue(result.getChild(0).getType().isNumericType());
    }

    @Test
    public void testBooleanWithDecreasingCast() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();

        ScalarOperator operator =
                new CastOperator(BooleanType.BOOLEAN, new CastOperator(IntegerType.INT,
                        ConstantOperator.createLargeInt(new BigInteger("1000000000000000000"))));

        ScalarOperator result = rule.apply(operator, null);

        assertEquals(OperatorType.CALL, result.getOpType());
        assertTrue(result instanceof CastOperator);

        assertTrue(result.getType().isBoolean());
        ScalarOperator child = result.getChild(0);
        assertEquals(OperatorType.CALL, child.getOpType());
        assertTrue(child instanceof CastOperator);
        ScalarOperator grandChild = child.getChild(0);
        assertEquals(OperatorType.CONSTANT, grandChild.getOpType());
    }

    @Test
    public void testCastToBooleanIsNotReduced() {
        // x -> boolean maps every non-zero value to 1, so the middle cast must stay (RB-1115, RB-1524)
        ScalarOperatorRewriteRule rule = new ReduceCastRule();
        ScalarOperator intColumn = new ColumnRefOperator(0, IntegerType.INT, "i", true);
        ScalarOperator tinyintColumn = new ColumnRefOperator(1, IntegerType.TINYINT, "v", true);
        ScalarOperator[] operators = {
                new CastOperator(IntegerType.TINYINT, new CastOperator(BooleanType.BOOLEAN, intColumn)),
                new CastOperator(IntegerType.INT, new CastOperator(BooleanType.BOOLEAN, tinyintColumn)),
                new CastOperator(IntegerType.BIGINT, new CastOperator(BooleanType.BOOLEAN, intColumn)),
                new CastOperator(VarcharType.VARCHAR, new CastOperator(BooleanType.BOOLEAN, intColumn)),
                new CastOperator(IntegerType.INT, new CastOperator(BooleanType.BOOLEAN, ConstantOperator.createInt(2))),
        };
        for (ScalarOperator operator : operators) {
            ScalarOperator result = rule.apply(operator, null);
            assertTrue(result instanceof CastOperator, result.toString());
            assertTrue(result.getChild(0) instanceof CastOperator, result.toString());
            assertTrue(result.getChild(0).getType().isBoolean(), result.toString());
        }

        // boolean -> tinyint -> int does not change the value and is still reduced
        ScalarOperator boolColumn = new ColumnRefOperator(2, BooleanType.BOOLEAN, "b", true);
        ScalarOperator result = rule.apply(
                new CastOperator(IntegerType.INT, new CastOperator(IntegerType.TINYINT, boolColumn)), null);
        assertTrue(result instanceof CastOperator);
        assertEquals(boolColumn, result.getChild(0));
    }

    @Test
    public void testFloatToIntegralCastIsNotReduced() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();
        ScalarOperator doubleColumn = new ColumnRefOperator(0, FloatType.DOUBLE, "id_double", false);
        ScalarOperator floatColumn = new ColumnRefOperator(1, FloatType.FLOAT, "id_float", false);

        // cast(cast(id_double as bigint) as varchar) keeps the truncating cast
        {
            ScalarOperator operator =
                    new CastOperator(VarcharType.VARCHAR, new CastOperator(IntegerType.BIGINT, doubleColumn));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getType().isVarchar());
            assertTrue(result.getChild(0) instanceof CastOperator);
            assertTrue(result.getChild(0).getType().isBigint());
            Assertions.assertSame(doubleColumn, result.getChild(0).getChild(0));
        }
        // cast(cast(id_double as bigint) as double) keeps the truncating cast
        {
            ScalarOperator operator =
                    new CastOperator(FloatType.DOUBLE, new CastOperator(IntegerType.BIGINT, doubleColumn));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getType().isDouble());
            assertTrue(result.getChild(0) instanceof CastOperator);
            assertTrue(result.getChild(0).getType().isBigint());
        }
        // float needs the same guard
        {
            ScalarOperator operator =
                    new CastOperator(VarcharType.VARCHAR, new CastOperator(IntegerType.BIGINT, floatColumn));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getChild(0) instanceof CastOperator);
            assertTrue(result.getChild(0).getType().isBigint());
        }
        // float -> boolean changes the value the same way
        {
            ScalarOperator operator =
                    new CastOperator(IntegerType.TINYINT, new CastOperator(BooleanType.BOOLEAN, doubleColumn));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getChild(0) instanceof CastOperator);
            assertTrue(result.getChild(0).getType().isBoolean());
        }
    }

    @Test
    public void testFloatToIntegralCastFoldsToTruncatedValue() {
        // cast(cast(100 / 3 as bigint) as varchar) -> '33', not '33.333333333333336'
        ScalarOperator operator = new CastOperator(VarcharType.VARCHAR,
                new CastOperator(IntegerType.BIGINT, ConstantOperator.createDouble(100.0 / 3)));

        ScalarOperator result = new ScalarOperatorRewriter().rewrite(operator,
                Lists.newArrayList(new ReduceCastRule(), new FoldConstantsRule()));

        assertTrue(result instanceof ConstantOperator);
        assertEquals("33", ((ConstantOperator) result).getVarchar());
    }

    @Test
    public void testIntegralToFloatCastIsNotReducedWhenItRounds() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();

        // bigint above 2^53 is rounded by the cast to double
        {
            ScalarOperator bigintColumn = new ColumnRefOperator(0, IntegerType.BIGINT, "id_bigint", false);
            ScalarOperator operator =
                    new CastOperator(VarcharType.VARCHAR, new CastOperator(FloatType.DOUBLE, bigintColumn));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getChild(0) instanceof CastOperator);
            assertTrue(result.getChild(0).getType().isDouble());
        }
        // int does not fit the 24 bit float mantissa either
        {
            ScalarOperator intColumn = new ColumnRefOperator(0, IntegerType.INT, "id_int", false);
            ScalarOperator operator =
                    new CastOperator(VarcharType.VARCHAR, new CastOperator(FloatType.FLOAT, intColumn));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getChild(0) instanceof CastOperator);
            assertTrue(result.getChild(0).getType().isFloat());
        }
        // double -> float rounds as well
        {
            ScalarOperator doubleColumn = new ColumnRefOperator(0, FloatType.DOUBLE, "id_double", false);
            ScalarOperator operator =
                    new CastOperator(VarcharType.VARCHAR, new CastOperator(FloatType.FLOAT, doubleColumn));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getChild(0) instanceof CastOperator);
            assertTrue(result.getChild(0).getType().isFloat());
        }
    }

    @Test
    public void testValuePreservingCastIsStillReduced() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();

        // cast(cast(id_int as bigint) as varchar) -> cast(id_int as varchar)
        {
            ScalarOperator intColumn = new ColumnRefOperator(0, IntegerType.INT, "id_int", false);
            ScalarOperator operator =
                    new CastOperator(VarcharType.VARCHAR, new CastOperator(IntegerType.BIGINT, intColumn));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getType().isVarchar());
            assertTrue(result.getChild(0) instanceof ColumnRefOperator);
            assertTrue(result.getChild(0).getType().isInt());
        }
        // int fits the 53 bit double mantissa exactly
        {
            ScalarOperator intColumn = new ColumnRefOperator(0, IntegerType.INT, "id_int", false);
            ScalarOperator operator =
                    new CastOperator(FloatType.DOUBLE, new CastOperator(FloatType.DOUBLE, intColumn));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getType().isDouble());
            assertTrue(result.getChild(0) instanceof ColumnRefOperator);
            assertTrue(result.getChild(0).getType().isInt());
        }
        // smallint fits the 24 bit float mantissa
        {
            ScalarOperator smallintColumn = new ColumnRefOperator(0, IntegerType.SMALLINT, "id_smallint", false);
            ScalarOperator operator =
                    new CastOperator(FloatType.FLOAT, new CastOperator(FloatType.FLOAT, smallintColumn));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getType().isFloat());
            assertTrue(result.getChild(0) instanceof ColumnRefOperator);
            assertTrue(result.getChild(0).getType().isSmallint());
        }
    }

    @Test
    public void testNarrowingIntegralCastIsNotReducedBelowFloat() {
        // a LARGEINT out of the range of BIGINT is NULL after the inner cast, but not after a cast to DOUBLE or FLOAT
        ScalarOperatorRewriteRule rule = new ReduceCastRule();
        ScalarOperator largeintColumn = new ColumnRefOperator(0, IntegerType.LARGEINT, "id_largeint", true);
        for (Type parent : new Type[] {FloatType.DOUBLE, FloatType.FLOAT}) {
            ScalarOperator result =
                    rule.apply(new CastOperator(parent, new CastOperator(IntegerType.BIGINT, largeintColumn)), null);

            assertEquals(parent, result.getType());
            assertTrue(result.getChild(0) instanceof CastOperator, result.toString());
            assertTrue(result.getChild(0).getType().isBigint());
            Assertions.assertSame(largeintColumn, result.getChild(0).getChild(0));
        }

        // the cast to INT overflows wherever the cast to BIGINT does, so it is enough
        ScalarOperator result = rule.apply(
                new CastOperator(IntegerType.INT, new CastOperator(IntegerType.BIGINT, largeintColumn)), null);
        assertTrue(result.getType().isInt());
        assertEquals(largeintColumn, result.getChild(0));
    }

    @Test
    public void testFloatToIntegralCastIsNotReducedBelowNarrowerIntegral() {
        // -128.5 is -128 as BIGINT, which fits TINYINT, but a direct cast of -128.5 to TINYINT overflows to NULL
        ScalarOperatorRewriteRule rule = new ReduceCastRule();
        ScalarOperator doubleColumn = new ColumnRefOperator(0, FloatType.DOUBLE, "id_double", true);
        for (Type parent : new Type[] {IntegerType.TINYINT, IntegerType.INT}) {
            ScalarOperator result =
                    rule.apply(new CastOperator(parent, new CastOperator(IntegerType.BIGINT, doubleColumn)), null);

            assertEquals(parent, result.getType());
            assertTrue(result.getChild(0) instanceof CastOperator, result.toString());
            assertTrue(result.getChild(0).getType().isBigint());
        }
    }

    @Test
    public void testSameTypeCast() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();

        ScalarOperator operator =
                new CastOperator(CharType.CHAR, ConstantOperator.createChar("hello"));

        ScalarOperator result = rule.apply(operator, null);

        assertTrue(result.getType().isChar());
        assertEquals(OperatorType.CONSTANT, result.getOpType());
    }

    @Test
    public void testComplexCastIsNotReducedWhenItChecksDecimalPrecision() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();
        Type decimal3 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 3, 0);
        Type decimal9 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 9, 0);
        ScalarOperator array = new ColumnRefOperator(0, new ArrayType(decimal9), "a", true);
        // An explicit cast turns an element with more than three digits into NULL, though the types match
        ScalarOperator explicit = new CastOperator(new ArrayType(decimal3), array);
        assertTrue(rule.apply(explicit, null) instanceof CastOperator);
        // An implicit one keeps the elements, so it is reduced as before
        ScalarOperator implicit = new CastOperator(new ArrayType(decimal3), array, true);
        Assertions.assertFalse(rule.apply(implicit, null) instanceof CastOperator);
    }

    @Test
    public void testBoundedCharCastIsNotReducedWhenTruncating() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();

        // CAST(varchar(20) AS CHAR(5)) truncates to 5 chars (MySQL semantics) -> must NOT be reduced away.
        ScalarOperator truncating = new CastOperator(new CharType(5),
                new ColumnRefOperator(0, TypeFactory.createVarcharType(20), "s", false));
        ScalarOperator kept = rule.apply(truncating, null);
        assertTrue(kept instanceof CastOperator);
        assertTrue(kept.getType().isChar());
        assertEquals(5, ((ScalarType) kept.getType()).getLength());

        // Wildcard CHAR (no length) does not truncate -> still reducible.
        ScalarOperator wildcard = new CastOperator(CharType.CHAR,
                new ColumnRefOperator(1, TypeFactory.createVarcharType(20), "s2", false));
        Assertions.assertFalse(rule.apply(wildcard, null) instanceof CastOperator);

        // A source whose declared length fits in N is still kept: the declared length is not an
        // upper bound on the runtime value, so it cannot be used to prove the cast is a no-op.
        ScalarOperator shorterSource = new CastOperator(new CharType(10),
                new ColumnRefOperator(2, TypeFactory.createVarcharType(3), "s3", false));
        ScalarOperator keptShorter = rule.apply(shorterSource, null);
        assertTrue(keptShorter instanceof CastOperator);
        assertEquals(10, ((ScalarType) keptShorter.getType()).getLength());
    }

    @Test
    public void testBoundedCharCastIsNotReducedOverNonTruncatingVarcharCast() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();

        // CAST(CAST(s AS VARCHAR(10)) AS CHAR(10)): the inner VARCHAR cast does not enforce its
        // length, so the outer CHAR(10) cast is the only thing that truncates and must survive.
        ScalarOperator nested = new CastOperator(new CharType(10),
                new CastOperator(TypeFactory.createVarcharType(10),
                        new ColumnRefOperator(3, TypeFactory.createVarcharType(50), "s", false)));
        ScalarOperator kept = rule.apply(nested, null);
        assertTrue(kept instanceof CastOperator);
        assertTrue(kept.getType().isChar());
        assertEquals(10, ((ScalarType) kept.getType()).getLength());

        // Same shape with a non-string leaf: CAST(CAST(n AS VARCHAR(10)) AS CHAR(10)) where a BIGINT
        // formats to up to 20 characters.
        ScalarOperator nestedNumeric = new CastOperator(new CharType(10),
                new CastOperator(TypeFactory.createVarcharType(10),
                        new ColumnRefOperator(4, IntegerType.BIGINT, "n", false)));
        ScalarOperator keptNumeric = rule.apply(nestedNumeric, null);
        assertTrue(keptNumeric instanceof CastOperator);
        assertTrue(keptNumeric.getType().isChar());
        assertEquals(10, ((ScalarType) keptNumeric.getType()).getLength());
    }

    @Test
    public void testImplicitCharCastStillReducesAsTypeAdaptation() {
        ColumnRefOperator source = new ColumnRefOperator(5, VarcharType.VARCHAR, "s", false);
        CastOperator implicit = new CastOperator(new CharType(5), source, true);
        Assertions.assertFalse(new ReduceCastRule().apply(implicit, null) instanceof CastOperator);
    }

    @Test
    public void testVarcharLengthIsNotInheritedByDefault() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();
        ScalarOperator child =
                new ColumnRefOperator(0, TypeFactory.createVarcharType(3), "id_varchar", false);
        ScalarOperator operator = new CastOperator(TypeFactory.createVarcharType(10), child);

        ScalarOperator result = rule.apply(operator, null);

        assertTrue(result instanceof ColumnRefOperator);
        assertEquals(3, ((ScalarType) result.getType()).getLength());
        assertEquals(3, ((ScalarType) child.getType()).getLength());
    }

    @Test
    public void testVarcharLengthCanBeInheritedAfterReduceCast() {
        boolean prevInheritance = GlobalVariable.isEnableReduceCastVarcharLengthInheritance();
        GlobalVariable.setEnableReduceCastVarcharLengthInheritance(true);

        try {
            ScalarOperatorRewriteRule rule = new ReduceCastRule();
            ScalarOperator child =
                    new ColumnRefOperator(0, TypeFactory.createVarcharType(3), "id_varchar", false);
            ScalarOperator operator = new CastOperator(TypeFactory.createVarcharType(10), child);

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result instanceof ColumnRefOperator);
            assertEquals(10, ((ScalarType) result.getType()).getLength());
            assertEquals(10, ((ScalarType) child.getType()).getLength());
            Assertions.assertSame(child, result);
        } finally {
            GlobalVariable.setEnableReduceCastVarcharLengthInheritance(prevInheritance);
        }
    }

    @Test
    public void testReduceCastToVarcharInDatetimeCast() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();
        {
            // cast(cast(id_date as varchar) as datetime) -> cast(id_date as datetime)
            ScalarOperator operator = new CastOperator(DateType.DATETIME,
                    new CastOperator(VarcharType.VARCHAR, new ColumnRefOperator(0, DateType.DATE, "id_date", false)));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getType().isDatetime());
            assertEquals(DateType.DATE, result.getChild(0).getType());
        }
        {
            // cast(cast(id_datetime as varchar) as date) -> cast(id_datetime as date)
            ScalarOperator operator = new CastOperator(DateType.DATE,
                    new CastOperator(VarcharType.VARCHAR,
                            new ColumnRefOperator(0, DateType.DATETIME, "id_datetime", false)));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getType().isDate());
            assertEquals(DateType.DATETIME, result.getChild(0).getType());
        }
        {
            // cast(cast(id_datetime as varchar) as datetime) -> id_datetime
            ScalarOperator operator = new CastOperator(DateType.DATETIME,
                    new CastOperator(VarcharType.VARCHAR,
                            new ColumnRefOperator(0, DateType.DATETIME, "id_datetime", false)));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getType().isDatetime());
            assertTrue(result instanceof ColumnRefOperator);
        }
        {
            // cast(cast(id_date as varchar) as date) -> id_date
            ScalarOperator operator = new CastOperator(DateType.DATE,
                    new CastOperator(VarcharType.VARCHAR, new ColumnRefOperator(0, DateType.DATE, "id_date", false)));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getType().isDate());
            assertTrue(result instanceof ColumnRefOperator);
        }
    }

    private ConstantOperator createConstOperatorFromType(Type type) {
        if (type.isTinyint()) {
            return ConstantOperator.createTinyInt(Byte.MAX_VALUE);
        }
        if (type.isSmallint()) {
            return ConstantOperator.createSmallInt(Short.MAX_VALUE);
        }
        if (type.isInt()) {
            return ConstantOperator.createInt(Integer.MAX_VALUE);
        }
        if (type.isBigint()) {
            return ConstantOperator.createBigint(Long.MAX_VALUE);
        }
        if (type.isLargeint()) {
            return ConstantOperator.createLargeInt(BigInteger.ONE);
        }
        if (type.isDecimalV3()) {
            return ConstantOperator.createDecimal(BigDecimal.ONE, type);
        }
        return ConstantOperator.createNull(type);
    }

    @Test
    public void testBinaryPredicateInvolvingDecimalSuccess() {
        Type[][] typeListList = new Type[][] {
                {IntegerType.TINYINT, IntegerType.SMALLINT, TypeFactory.createDecimalV3NarrowestType(16, 9)},
                {IntegerType.TINYINT, IntegerType.SMALLINT, TypeFactory.createDecimalV3NarrowestType(9, 0)},
                {TypeFactory.createDecimalV3NarrowestType(4, 0), IntegerType.SMALLINT, IntegerType.BIGINT},
                {TypeFactory.createDecimalV3NarrowestType(18, 0), IntegerType.BIGINT, IntegerType.LARGEINT},
                {TypeFactory.createDecimalV3NarrowestType(2, 0), IntegerType.TINYINT, IntegerType.INT},
        };

        ScalarOperatorRewriteRule reduceCastRule = new ReduceCastRule();
        ScalarOperatorRewriteRule foldConstantsRule = new FoldConstantsRule();
        for (Type[] types : typeListList) {
            ScalarOperator binPredRhs = createConstOperatorFromType(types[0]);
            ScalarOperator castChild = createConstOperatorFromType(types[1]);
            CastOperator binPredLhs = new CastOperator(types[2], castChild);
            BinaryPredicateOperator binPred = new BinaryPredicateOperator(
                    BinaryType.GE, binPredLhs, binPredRhs);
            ScalarOperator result = reduceCastRule.apply(binPred, null);
            result = foldConstantsRule.apply(result, null);
            Assertions.assertTrue(result instanceof ConstantOperator);
        }
    }

    @Test
    public void testBinaryPredicateInvolvingDecimalFail() {
        Type[][] typeListList = new Type[][] {
                {IntegerType.TINYINT, IntegerType.SMALLINT, TypeFactory.createDecimalV3NarrowestType(13, 9)},
                {IntegerType.INT, IntegerType.SMALLINT, TypeFactory.createDecimalV3NarrowestType(9, 0)},
        };

        ScalarOperatorRewriteRule reduceCastRule = new ReduceCastRule();
        ScalarOperatorRewriteRule foldConstantsRule = new FoldConstantsRule();
        for (Type[] types : typeListList) {
            ScalarOperator binPredRhs = createConstOperatorFromType(types[0]);
            ScalarOperator castChild = createConstOperatorFromType(types[1]);
            CastOperator binPredLhs = new CastOperator(types[2], castChild);
            BinaryPredicateOperator binPred = new BinaryPredicateOperator(
                    BinaryType.GE, binPredLhs, binPredRhs);
            ScalarOperator result = reduceCastRule.apply(binPred, null);
            result = foldConstantsRule.apply(result, null);
            Assertions.assertFalse(result instanceof ConstantOperator, Arrays.toString(types));
        }

        typeListList = new Type[][] {
                {TypeFactory.createDecimalV3NarrowestType(6, 0), IntegerType.SMALLINT, IntegerType.BIGINT},
                {TypeFactory.createDecimalV3NarrowestType(19, 0), IntegerType.BIGINT, IntegerType.LARGEINT},
                {TypeFactory.createDecimalV3NarrowestType(10, 0), IntegerType.TINYINT, IntegerType.INT},
        };

        for (Type[] types : typeListList) {
            ScalarOperator binPredRhs = createConstOperatorFromType(types[0]);
            ScalarOperator castChild = createConstOperatorFromType(types[1]);
            CastOperator binPredLhs = new CastOperator(types[2], castChild);
            BinaryPredicateOperator binPred = new BinaryPredicateOperator(
                    BinaryType.GE, binPredLhs, binPredRhs);
            ScalarOperator result = reduceCastRule.apply(binPred, null);
            result = foldConstantsRule.apply(result, null);
            Assertions.assertTrue(result instanceof ConstantOperator, Arrays.toString(types));
        }
    }

    @Test
    public void testReduceIntegralDecimalComparison() {
        Type decimalType = TypeFactory.createDecimalV3NarrowestType(20, 1);
        ColumnRefOperator column = new ColumnRefOperator(1, IntegerType.BIGINT, "company_id", true);
        for (BinaryType binaryType : BinaryType.values()) {
            BinaryPredicateOperator predicate = new BinaryPredicateOperator(binaryType,
                    new CastOperator(decimalType, column),
                    ConstantOperator.createDecimal(new BigDecimal("80940.0"), decimalType));
            ScalarOperator result = new ReduceCastRule().apply(predicate, null);
            assertEquals(column, result.getChild(0));
            assertEquals(ConstantOperator.createBigint(80940), result.getChild(1));
            assertEquals(binaryType, ((BinaryPredicateOperator) result).getBinaryType());
        }
    }

    @Test
    public void testRetainLossyDecimalComparisons() {
        Type decimalType = TypeFactory.createDecimalV3NarrowestType(20, 1);
        ColumnRefOperator column = new ColumnRefOperator(1, IntegerType.BIGINT, "company_id", true);
        for (String value : new String[] {"80940.1", "9223372036854775808.0"}) {
            BinaryPredicateOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                    new CastOperator(decimalType, column),
                    ConstantOperator.createDecimal(new BigDecimal(value), decimalType));
            assertEquals(predicate, new ReduceCastRule().apply(predicate, null));
        }

        // Even an integral constant cannot make a narrowing column cast safe to remove.
        Type narrowDecimal = TypeFactory.createDecimalV3NarrowestType(9, 1);
        BinaryPredicateOperator narrowing = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(narrowDecimal, column),
                ConstantOperator.createDecimal(new BigDecimal("80940.0"), narrowDecimal));
        assertEquals(narrowing, new ReduceCastRule().apply(narrowing, null));
    }

    @Test
    public void testReduceDateToDatetimeCast() {
        DateTimeFormatter dateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
        DateTimeFormatter dateFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd");

        ReduceCastRule reduceCastRule = new ReduceCastRule();
        {
            CastOperator castOperator =
                    new CastOperator(DateType.DATETIME, new ColumnRefOperator(0, DateType.DATE, "id_date", false));
            ConstantOperator constantOperator =
                    ConstantOperator.createDatetime(LocalDateTime.parse("2021-12-28 11:11:11", dateTimeFormatter));
            BinaryPredicateOperator beforeOptimize =
                    new BinaryPredicateOperator(BinaryType.GE, castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(
                    beforeOptimize,
                    null);

            Assertions.assertTrue(afterOptimize instanceof BinaryPredicateOperator);
            Assertions.assertEquals(BinaryType.GE,
                    ((BinaryPredicateOperator) afterOptimize).getBinaryType());
            Assertions.assertTrue(afterOptimize.getChild(0) instanceof ColumnRefOperator);
            Assertions.assertTrue(afterOptimize.getChild(1) instanceof ConstantOperator);
            Assertions.assertEquals("2021-12-29",
                    ((ConstantOperator) afterOptimize.getChild(1)).getDate().format(dateFormat));
        }
        {
            CastOperator castOperator =
                    new CastOperator(DateType.DATETIME, new ColumnRefOperator(0, DateType.DATE, "id_date", false));
            ConstantOperator constantOperator =
                    ConstantOperator.createDatetime(LocalDateTime.parse("2021-12-28 00:00:00", dateTimeFormatter));
            BinaryPredicateOperator beforeOptimize =
                    new BinaryPredicateOperator(BinaryType.GE, castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(
                    beforeOptimize,
                    null);

            Assertions.assertTrue(afterOptimize instanceof BinaryPredicateOperator);
            Assertions.assertEquals(BinaryType.GE,
                    ((BinaryPredicateOperator) afterOptimize).getBinaryType());
            Assertions.assertTrue(afterOptimize.getChild(0) instanceof ColumnRefOperator);
            Assertions.assertTrue(afterOptimize.getChild(1) instanceof ConstantOperator);
            Assertions.assertEquals("2021-12-28",
                    ((ConstantOperator) afterOptimize.getChild(1)).getDate().format(dateFormat));
        }
        {
            CastOperator castOperator =
                    new CastOperator(DateType.DATETIME, new ColumnRefOperator(0, DateType.DATE, "id_date", false));
            ConstantOperator constantOperator =
                    ConstantOperator.createDatetime(LocalDateTime.parse("2021-12-28 00:00:00", dateTimeFormatter));
            BinaryPredicateOperator beforeOptimize =
                    new BinaryPredicateOperator(BinaryType.LE, castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(
                    beforeOptimize,
                    null);

            Assertions.assertTrue(afterOptimize instanceof BinaryPredicateOperator);
            Assertions.assertEquals(BinaryType.LE,
                    ((BinaryPredicateOperator) afterOptimize).getBinaryType());
            Assertions.assertTrue(afterOptimize.getChild(0) instanceof ColumnRefOperator);
            Assertions.assertTrue(afterOptimize.getChild(1) instanceof ConstantOperator);
            Assertions.assertEquals("2021-12-28",
                    ((ConstantOperator) afterOptimize.getChild(1)).getDate().format(dateFormat));
        }
        {
            CastOperator castOperator =
                    new CastOperator(DateType.DATETIME, new ColumnRefOperator(0, DateType.DATE, "id_date", false));
            ConstantOperator constantOperator =
                    ConstantOperator.createDatetime(LocalDateTime.parse("2021-12-28 11:11:11", dateTimeFormatter));
            BinaryPredicateOperator beforeOptimize =
                    new BinaryPredicateOperator(BinaryType.LT, castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(
                    beforeOptimize,
                    null);

            Assertions.assertTrue(afterOptimize instanceof BinaryPredicateOperator);
            Assertions.assertEquals(BinaryType.LE,
                    ((BinaryPredicateOperator) afterOptimize).getBinaryType());
            Assertions.assertTrue(afterOptimize.getChild(0) instanceof ColumnRefOperator);
            Assertions.assertTrue(afterOptimize.getChild(1) instanceof ConstantOperator);
            Assertions.assertEquals("2021-12-28",
                    ((ConstantOperator) afterOptimize.getChild(1)).getDate().format(dateFormat));
        }
        {
            CastOperator castOperator =
                    new CastOperator(DateType.DATETIME, new ColumnRefOperator(0, DateType.DATE, "id_date", false));
            ConstantOperator constantOperator =
                    ConstantOperator.createDatetime(LocalDateTime.parse("2021-12-28 00:00:00", dateTimeFormatter));
            BinaryPredicateOperator beforeOptimize =
                    new BinaryPredicateOperator(BinaryType.LT, castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(
                    beforeOptimize,
                    null);

            Assertions.assertTrue(afterOptimize instanceof BinaryPredicateOperator);
            Assertions.assertEquals(BinaryType.LE,
                    ((BinaryPredicateOperator) afterOptimize).getBinaryType());
            Assertions.assertTrue(afterOptimize.getChild(0) instanceof ColumnRefOperator);
            Assertions.assertTrue(afterOptimize.getChild(1) instanceof ConstantOperator);
            Assertions.assertEquals("2021-12-27",
                    ((ConstantOperator) afterOptimize.getChild(1)).getDate().format(dateFormat));
        }
        {
            CastOperator castOperator =
                    new CastOperator(DateType.DATETIME, new ColumnRefOperator(0, DateType.DATE, "id_date", false));
            ConstantOperator constantOperator =
                    ConstantOperator.createDatetime(LocalDateTime.parse("2021-12-28 00:00:00", dateTimeFormatter));
            BinaryPredicateOperator beforeOptimize =
                    new BinaryPredicateOperator(BinaryType.EQ, castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(
                    beforeOptimize,
                    null);

            Assertions.assertTrue(afterOptimize instanceof BinaryPredicateOperator);
            Assertions.assertEquals(BinaryType.EQ,
                    ((BinaryPredicateOperator) afterOptimize).getBinaryType());
            Assertions.assertTrue(afterOptimize.getChild(0) instanceof ColumnRefOperator);
            Assertions.assertTrue(afterOptimize.getChild(1) instanceof ConstantOperator);
            Assertions.assertEquals("2021-12-28",
                    ((ConstantOperator) afterOptimize.getChild(1)).getDate().format(dateFormat));
        }
        {
            CastOperator castOperator =
                    new CastOperator(DateType.DATETIME, new ColumnRefOperator(0, DateType.DATE, "id_date", false));
            ConstantOperator constantOperator =
                    ConstantOperator.createDatetime(LocalDateTime.parse("2021-12-29 11:11:11", dateTimeFormatter));
            BinaryPredicateOperator beforeOptimize =
                    new BinaryPredicateOperator(BinaryType.EQ, castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(
                    beforeOptimize,
                    null);

            Assertions.assertSame(beforeOptimize, afterOptimize);
        }
        {
            CastOperator castOperator =
                    new CastOperator(DateType.DATETIME, new ColumnRefOperator(0, DateType.DATE, "id_date", false));
            ConstantOperator constantOperator = ConstantOperator.createNull(DateType.DATETIME);
            BinaryPredicateOperator beforeOptimize = BinaryPredicateOperator.ge(castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(
                    beforeOptimize,
                    null);
            Assertions.assertSame(beforeOptimize, afterOptimize);
        }
    }

    @Test
    public void testReduceDatetimeToDateCast() {
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

        ReduceCastRule reduceCastRule = new ReduceCastRule();
        {
            CastOperator castOperator =
                    new CastOperator(DateType.DATE, new ColumnRefOperator(0, DateType.DATETIME, "id_datetime", false));
            ConstantOperator constantOperator =
                    ConstantOperator.createDate(LocalDate.parse("2021-12-28").atTime(0, 0, 0, 0));
            BinaryPredicateOperator beforeOptimize =
                    new BinaryPredicateOperator(BinaryType.GE, castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(
                    beforeOptimize,
                    null);

            Assertions.assertTrue(afterOptimize instanceof BinaryPredicateOperator);
            Assertions.assertEquals(BinaryType.GE,
                    ((BinaryPredicateOperator) afterOptimize).getBinaryType());
            Assertions.assertTrue(afterOptimize.getChild(0) instanceof ColumnRefOperator);
            Assertions.assertTrue(afterOptimize.getChild(1) instanceof ConstantOperator);
            Assertions.assertEquals("2021-12-28 00:00:00",
                    ((ConstantOperator) afterOptimize.getChild(1)).getDatetime().format(formatter));
        }
        {
            CastOperator castOperator =
                    new CastOperator(DateType.DATE, new ColumnRefOperator(0, DateType.DATETIME, "id_datetime", false));
            ConstantOperator constantOperator =
                    ConstantOperator.createDate(LocalDate.parse("2021-12-28").atTime(0, 0, 0, 0));
            BinaryPredicateOperator beforeOptimize =
                    new BinaryPredicateOperator(BinaryType.GT, castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(
                    beforeOptimize,
                    null);

            Assertions.assertTrue(afterOptimize instanceof BinaryPredicateOperator);
            Assertions.assertEquals(BinaryType.GE,
                    ((BinaryPredicateOperator) afterOptimize).getBinaryType());
            Assertions.assertTrue(afterOptimize.getChild(0) instanceof ColumnRefOperator);
            Assertions.assertTrue(afterOptimize.getChild(1) instanceof ConstantOperator);
            Assertions.assertEquals("2021-12-29 00:00:00",
                    ((ConstantOperator) afterOptimize.getChild(1)).getDatetime().format(formatter));
        }
        {
            CastOperator castOperator =
                    new CastOperator(DateType.DATE, new ColumnRefOperator(0, DateType.DATETIME, "id_datetime", false));
            ConstantOperator constantOperator =
                    ConstantOperator.createDate(LocalDate.parse("2021-12-28").atTime(0, 0, 0, 0));
            BinaryPredicateOperator beforeOptimize =
                    new BinaryPredicateOperator(BinaryType.LE, castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(
                    beforeOptimize,
                    null);

            Assertions.assertTrue(afterOptimize instanceof BinaryPredicateOperator);
            Assertions.assertEquals(BinaryType.LT,
                    ((BinaryPredicateOperator) afterOptimize).getBinaryType());
            Assertions.assertTrue(afterOptimize.getChild(0) instanceof ColumnRefOperator);
            Assertions.assertTrue(afterOptimize.getChild(1) instanceof ConstantOperator);
            Assertions.assertEquals("2021-12-29 00:00:00",
                    ((ConstantOperator) afterOptimize.getChild(1)).getDatetime().format(formatter));
        }
        {
            CastOperator castOperator =
                    new CastOperator(DateType.DATE, new ColumnRefOperator(0, DateType.DATETIME, "id_datetime", false));
            ConstantOperator constantOperator =
                    ConstantOperator.createDate(LocalDate.parse("2021-12-28").atTime(0, 0, 0, 0));
            BinaryPredicateOperator beforeOptimize =
                    new BinaryPredicateOperator(BinaryType.LT, castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(
                    beforeOptimize,
                    null);

            Assertions.assertTrue(afterOptimize instanceof BinaryPredicateOperator);
            Assertions.assertEquals(BinaryType.LT,
                    ((BinaryPredicateOperator) afterOptimize).getBinaryType());
            Assertions.assertTrue(afterOptimize.getChild(0) instanceof ColumnRefOperator);
            Assertions.assertTrue(afterOptimize.getChild(1) instanceof ConstantOperator);
            Assertions.assertEquals("2021-12-28 00:00:00",
                    ((ConstantOperator) afterOptimize.getChild(1)).getDatetime().format(formatter));
        }
        {
            CastOperator castOperator =
                    new CastOperator(DateType.DATE, new ColumnRefOperator(0, DateType.DATETIME, "id_datetime", false));
            ConstantOperator constantOperator =
                    ConstantOperator.createDate(LocalDate.parse("2021-12-28").atTime(0, 0, 0, 0));
            BinaryPredicateOperator beforeOptimize =
                    new BinaryPredicateOperator(BinaryType.EQ, castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(
                    beforeOptimize,
                    null);

            Assertions.assertTrue(afterOptimize instanceof CompoundPredicateOperator);
            Assertions.assertTrue(((CompoundPredicateOperator) afterOptimize).isAnd());
            ScalarOperator left = afterOptimize.getChild(0);
            ScalarOperator right = afterOptimize.getChild(1);
            Assertions.assertTrue(left instanceof BinaryPredicateOperator);
            Assertions.assertTrue(right instanceof BinaryPredicateOperator);
            Assertions.assertEquals(BinaryType.GE,
                    ((BinaryPredicateOperator) left).getBinaryType());
            Assertions.assertTrue(left.getChild(0) instanceof ColumnRefOperator);
            Assertions.assertTrue(left.getChild(1) instanceof ConstantOperator);
            Assertions.assertEquals("2021-12-28 00:00:00",
                    ((ConstantOperator) left.getChild(1)).getDatetime().format(formatter));
            Assertions.assertEquals(BinaryType.LT,
                    ((BinaryPredicateOperator) right).getBinaryType());
            Assertions.assertTrue(right.getChild(0) instanceof ColumnRefOperator);
            Assertions.assertTrue(right.getChild(1) instanceof ConstantOperator);
            Assertions.assertEquals("2021-12-29 00:00:00",
                    ((ConstantOperator) right.getChild(1)).getDatetime().format(formatter));
        }
        {
            CastOperator castOperator =
                    new CastOperator(DateType.DATE, new ColumnRefOperator(0, DateType.DATETIME, "id_datetime", false));
            ConstantOperator constantOperator = ConstantOperator.createNull(DateType.DATE);
            BinaryPredicateOperator beforeOptimize = BinaryPredicateOperator.lt(castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(beforeOptimize, null);
            Assertions.assertSame(beforeOptimize, afterOptimize);
        }
    }

    @Test
    public void testPrecisionLoss() {
        ReduceCastRule rule = new ReduceCastRule();
        // cast(96.1) as int = 96, we can't change it into 96.1 = cast(96) as double
        ScalarOperator castOperator = new CastOperator(IntegerType.INT, ConstantOperator.createDouble(96.1));
        BinaryPredicateOperator beforeOptimize =
                BinaryPredicateOperator.eq(castOperator, ConstantOperator.createInt(96));
        ScalarOperator result = rule.apply(beforeOptimize, null);
        Assertions.assertTrue(result.getChild(0) instanceof CastOperator);
    }
}
