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

import com.starrocks.analysis.BinaryType;
import com.starrocks.catalog.ScalarType;
import com.starrocks.catalog.Type;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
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
                new CastOperator(Type.BIGINT, new CastOperator(Type.INT, ConstantOperator.createChar("hello")));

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

        ScalarOperator operator =
                new CastOperator(Type.BIGINT, new CastOperator(Type.INT, ConstantOperator.createSmallInt((short) 3)));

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
                new CastOperator(Type.BOOLEAN, new CastOperator(Type.INT,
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
        // x -> boolean maps every non-zero value to 1, so the middle cast must stay
        ScalarOperatorRewriteRule rule = new ReduceCastRule();
        ScalarOperator intColumn = new ColumnRefOperator(0, Type.INT, "i", true);
        ScalarOperator tinyintColumn = new ColumnRefOperator(1, Type.TINYINT, "v", true);
        ScalarOperator[] operators = {
                new CastOperator(Type.TINYINT, new CastOperator(Type.BOOLEAN, intColumn)),
                new CastOperator(Type.INT, new CastOperator(Type.BOOLEAN, tinyintColumn)),
                new CastOperator(Type.BIGINT, new CastOperator(Type.BOOLEAN, intColumn)),
                new CastOperator(Type.VARCHAR, new CastOperator(Type.BOOLEAN, intColumn)),
                new CastOperator(Type.INT, new CastOperator(Type.BOOLEAN, ConstantOperator.createInt(2))),
        };
        for (ScalarOperator operator : operators) {
            ScalarOperator result = rule.apply(operator, null);
            assertTrue(result instanceof CastOperator, result.toString());
            assertTrue(result.getChild(0) instanceof CastOperator, result.toString());
            assertTrue(result.getChild(0).getType().isBoolean(), result.toString());
        }

        // boolean -> tinyint -> int does not change the value and is still reduced
        ScalarOperator boolColumn = new ColumnRefOperator(2, Type.BOOLEAN, "b", true);
        ScalarOperator result = rule.apply(
                new CastOperator(Type.INT, new CastOperator(Type.TINYINT, boolColumn)), null);
        assertTrue(result instanceof CastOperator);
        assertEquals(boolColumn, result.getChild(0));
    }

    @Test
    public void testSameTypeCast() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();

        ScalarOperator operator =
                new CastOperator(Type.CHAR, ConstantOperator.createChar("hello"));

        ScalarOperator result = rule.apply(operator, null);

        assertTrue(result.getType().isChar());
        assertEquals(OperatorType.CONSTANT, result.getOpType());
    }

    @Test
    public void testBoundedCharCastIsNotReducedWhenTruncating() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();

        // CAST(varchar(20) AS CHAR(5)) truncates to 5 chars (MySQL semantics) -> must NOT be reduced away.
        ScalarOperator truncating = new CastOperator(ScalarType.createCharType(5),
                new ColumnRefOperator(0, ScalarType.createVarcharType(20), "s", false));
        ScalarOperator kept = rule.apply(truncating, null);
        assertTrue(kept instanceof CastOperator);
        assertTrue(kept.getType().isChar());
        assertEquals(5, ((ScalarType) kept.getType()).getLength());

        // Wildcard CHAR (no length) does not truncate -> still reducible.
        ScalarOperator wildcard = new CastOperator(Type.CHAR,
                new ColumnRefOperator(1, ScalarType.createVarcharType(20), "s2", false));
        Assertions.assertFalse(rule.apply(wildcard, null) instanceof CastOperator);

        // A source whose declared length fits in N is still kept: the declared length is not an
        // upper bound on the runtime value, so it cannot be used to prove the cast is a no-op.
        ScalarOperator shorterSource = new CastOperator(ScalarType.createCharType(10),
                new ColumnRefOperator(2, ScalarType.createVarcharType(3), "s3", false));
        ScalarOperator keptShorter = rule.apply(shorterSource, null);
        assertTrue(keptShorter instanceof CastOperator);
        assertEquals(10, ((ScalarType) keptShorter.getType()).getLength());
    }

    @Test
    public void testBoundedCharCastIsNotReducedOverNonTruncatingVarcharCast() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();

        // CAST(CAST(s AS VARCHAR(10)) AS CHAR(10)): the inner VARCHAR cast does not enforce its
        // length, so the outer CHAR(10) cast is the only thing that truncates and must survive.
        ScalarOperator nested = new CastOperator(ScalarType.createCharType(10),
                new CastOperator(ScalarType.createVarcharType(10),
                        new ColumnRefOperator(3, ScalarType.createVarcharType(50), "s", false)));
        ScalarOperator kept = rule.apply(nested, null);
        assertTrue(kept instanceof CastOperator);
        assertTrue(kept.getType().isChar());
        assertEquals(10, ((ScalarType) kept.getType()).getLength());

        // Same shape with a non-string leaf: CAST(CAST(n AS VARCHAR(10)) AS CHAR(10)) where a BIGINT
        // formats to up to 20 characters.
        ScalarOperator nestedNumeric = new CastOperator(ScalarType.createCharType(10),
                new CastOperator(ScalarType.createVarcharType(10),
                        new ColumnRefOperator(4, Type.BIGINT, "n", false)));
        ScalarOperator keptNumeric = rule.apply(nestedNumeric, null);
        assertTrue(keptNumeric instanceof CastOperator);
        assertTrue(keptNumeric.getType().isChar());
        assertEquals(10, ((ScalarType) keptNumeric.getType()).getLength());
    }

    @Test
    public void testImplicitCharCastStillReducesAsTypeAdaptation() {
        ColumnRefOperator source = new ColumnRefOperator(5, Type.VARCHAR, "s", false);
        CastOperator implicit = new CastOperator(ScalarType.createCharType(5), source, true);
        Assertions.assertFalse(new ReduceCastRule().apply(implicit, null) instanceof CastOperator);
    }

    @Test
    public void testVarcharLengthIsNotInheritedByDefault() {
        ScalarOperatorRewriteRule rule = new ReduceCastRule();
        ScalarOperator child =
                new ColumnRefOperator(0, ScalarType.createVarcharType(3), "id_varchar", false);
        ScalarOperator operator = new CastOperator(ScalarType.createVarcharType(10), child);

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
                    new ColumnRefOperator(0, ScalarType.createVarcharType(3), "id_varchar", false);
            ScalarOperator operator = new CastOperator(ScalarType.createVarcharType(10), child);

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
            ScalarOperator operator = new CastOperator(Type.DATETIME,
                    new CastOperator(Type.VARCHAR, new ColumnRefOperator(0, Type.DATE, "id_date", false)));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getType().isDatetime());
            assertEquals(Type.DATE, result.getChild(0).getType());
        }
        {
            // cast(cast(id_datetime as varchar) as date) -> cast(id_datetime as date)
            ScalarOperator operator = new CastOperator(Type.DATE,
                    new CastOperator(Type.VARCHAR, new ColumnRefOperator(0, Type.DATETIME, "id_datetime", false)));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getType().isDate());
            assertEquals(Type.DATETIME, result.getChild(0).getType());
        }
        {
            // cast(cast(id_datetime as varchar) as datetime) -> id_datetime
            ScalarOperator operator = new CastOperator(Type.DATETIME,
                    new CastOperator(Type.VARCHAR, new ColumnRefOperator(0, Type.DATETIME, "id_datetime", false)));

            ScalarOperator result = rule.apply(operator, null);

            assertTrue(result.getType().isDatetime());
            assertTrue(result instanceof ColumnRefOperator);
        }
        {
            // cast(cast(id_date as varchar) as date) -> id_date
            ScalarOperator operator = new CastOperator(Type.DATE,
                    new CastOperator(Type.VARCHAR, new ColumnRefOperator(0, Type.DATE, "id_date", false)));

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
                {Type.TINYINT, Type.SMALLINT, ScalarType.createDecimalV3NarrowestType(16, 9)},
                {Type.TINYINT, Type.SMALLINT, ScalarType.createDecimalV3NarrowestType(9, 0)},
                {ScalarType.createDecimalV3NarrowestType(4, 0), Type.SMALLINT, Type.BIGINT},
                {ScalarType.createDecimalV3NarrowestType(18, 0), Type.BIGINT, Type.LARGEINT},
                {ScalarType.createDecimalV3NarrowestType(2, 0), Type.TINYINT, Type.INT},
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
                {Type.TINYINT, Type.SMALLINT, ScalarType.createDecimalV3NarrowestType(13, 9)},
                {Type.INT, Type.SMALLINT, ScalarType.createDecimalV3NarrowestType(9, 0)},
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
                {ScalarType.createDecimalV3NarrowestType(6, 0), Type.SMALLINT, Type.BIGINT},
                {ScalarType.createDecimalV3NarrowestType(19, 0), Type.BIGINT, Type.LARGEINT},
                {ScalarType.createDecimalV3NarrowestType(10, 0), Type.TINYINT, Type.INT},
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
    public void testReduceDateToDatetimeCast() {
        DateTimeFormatter dateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
        DateTimeFormatter dateFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd");

        ReduceCastRule reduceCastRule = new ReduceCastRule();
        {
            CastOperator castOperator =
                    new CastOperator(Type.DATETIME, new ColumnRefOperator(0, Type.DATE, "id_date", false));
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
                    new CastOperator(Type.DATETIME, new ColumnRefOperator(0, Type.DATE, "id_date", false));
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
                    new CastOperator(Type.DATETIME, new ColumnRefOperator(0, Type.DATE, "id_date", false));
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
                    new CastOperator(Type.DATETIME, new ColumnRefOperator(0, Type.DATE, "id_date", false));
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
                    new CastOperator(Type.DATETIME, new ColumnRefOperator(0, Type.DATE, "id_date", false));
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
                    new CastOperator(Type.DATETIME, new ColumnRefOperator(0, Type.DATE, "id_date", false));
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
                    new CastOperator(Type.DATETIME, new ColumnRefOperator(0, Type.DATE, "id_date", false));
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
                    new CastOperator(Type.DATETIME, new ColumnRefOperator(0, Type.DATE, "id_date", false));
            ConstantOperator constantOperator = ConstantOperator.createNull(Type.DATETIME);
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
                    new CastOperator(Type.DATE, new ColumnRefOperator(0, Type.DATETIME, "id_datetime", false));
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
                    new CastOperator(Type.DATE, new ColumnRefOperator(0, Type.DATETIME, "id_datetime", false));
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
                    new CastOperator(Type.DATE, new ColumnRefOperator(0, Type.DATETIME, "id_datetime", false));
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
                    new CastOperator(Type.DATE, new ColumnRefOperator(0, Type.DATETIME, "id_datetime", false));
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
                    new CastOperator(Type.DATE, new ColumnRefOperator(0, Type.DATETIME, "id_datetime", false));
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
                    new CastOperator(Type.DATE, new ColumnRefOperator(0, Type.DATETIME, "id_datetime", false));
            ConstantOperator constantOperator = ConstantOperator.createNull(Type.DATE);
            BinaryPredicateOperator beforeOptimize = BinaryPredicateOperator.lt(castOperator, constantOperator);
            ScalarOperator afterOptimize = reduceCastRule.apply(beforeOptimize, null);
            Assertions.assertSame(beforeOptimize, afterOptimize);
        }
    }

    @Test
    public void testPrecisionLoss() {
        ReduceCastRule rule = new ReduceCastRule();
        // cast(96.1) as int = 96, we can't change it into 96.1 = cast(96) as double
        ScalarOperator castOperator = new CastOperator(Type.INT, ConstantOperator.createDouble(96.1));
        BinaryPredicateOperator beforeOptimize =
                BinaryPredicateOperator.eq(castOperator, ConstantOperator.createInt(96));
        ScalarOperator result = rule.apply(beforeOptimize, null);
        Assertions.assertTrue(result.getChild(0) instanceof CastOperator);
    }

    @Test
    public void testReduceIntegralDecimalComparison() {
        Type decimalType = ScalarType.createDecimalV3NarrowestType(20, 1);
        ColumnRefOperator column = new ColumnRefOperator(1, Type.BIGINT, "company_id", true);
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
        Type decimalType = ScalarType.createDecimalV3NarrowestType(20, 1);
        ColumnRefOperator column = new ColumnRefOperator(1, Type.BIGINT, "company_id", true);
        for (String value : new String[] {"80940.1", "9223372036854775808.0"}) {
            BinaryPredicateOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                    new CastOperator(decimalType, column),
                    ConstantOperator.createDecimal(new BigDecimal(value), decimalType));
            assertEquals(predicate, new ReduceCastRule().apply(predicate, null));
        }

        // Even an integral constant cannot make a narrowing column cast safe to remove.
        Type narrowDecimal = ScalarType.createDecimalV3NarrowestType(9, 1);
        BinaryPredicateOperator narrowing = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(narrowDecimal, column),
                ConstantOperator.createDecimal(new BigDecimal("80940.0"), narrowDecimal));
        assertEquals(narrowing, new ReduceCastRule().apply(narrowing, null));
    }

}
