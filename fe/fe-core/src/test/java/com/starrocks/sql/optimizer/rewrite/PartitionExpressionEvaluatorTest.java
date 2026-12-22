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

package com.starrocks.sql.optimizer.rewrite;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Function;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PartitionExpressionEvaluatorTest {
    private final ColumnRefOperator p = new ColumnRefOperator(1, VarcharType.VARCHAR, "p", true);

    private static CallOperator fn(String name, Type returnType, ScalarOperator... args) {
        Type[] argTypes = Arrays.stream(args).map(ScalarOperator::getType).toArray(Type[]::new);
        Function function = ExprUtils.getBuiltinFunction(name, argTypes, Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        assertNotNull(function, name);
        return new CallOperator(name, returnType, Lists.newArrayList(args), function);
    }

    private static ScalarOperator eq(ScalarOperator left, String right) {
        return new BinaryPredicateOperator(BinaryType.EQ, left, ConstantOperator.createVarchar(right));
    }

    private Map<ColumnRefOperator, ConstantOperator> bind(String value) {
        return Map.of(p, ConstantOperator.createVarchar(value));
    }

    @Test
    public void testFoldsAsciiValues() {
        ScalarOperator prefix = eq(fn("substr", VarcharType.VARCHAR, p, ConstantOperator.createInt(1),
                ConstantOperator.createInt(1)), "a");
        assertEquals(Boolean.TRUE, PartitionExpressionEvaluator.fold(prefix, bind("ab")));
        assertEquals(Boolean.FALSE, PartitionExpressionEvaluator.fold(prefix, bind("ba")));
        assertEquals(false, PartitionExpressionEvaluator.mayMatch(prefix, bind("ba")));
        ScalarOperator lower = eq(fn("lower", VarcharType.VARCHAR, p), "abc");
        assertEquals(Boolean.TRUE, PartitionExpressionEvaluator.fold(lower, bind("ABC")));
    }

    @Test
    public void testFoldsCompoundPredicates() {
        ScalarOperator first = fn("substr", VarcharType.VARCHAR, p, ConstantOperator.createInt(1),
                ConstantOperator.createInt(1));
        ScalarOperator isA = eq(first, "a");
        ScalarOperator isB = eq(first, "b");
        ScalarOperator or = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, isA, isB);
        ScalarOperator and = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, isA,
                new BinaryPredicateOperator(BinaryType.EQ, fn("length", IntegerType.INT, p),
                        ConstantOperator.createInt(2)));
        ScalarOperator not = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT, isA);
        assertTrue(PartitionExpressionEvaluator.isFoldSafe(or));
        assertEquals(Boolean.TRUE, PartitionExpressionEvaluator.evaluate(or, bind("bx")));
        assertEquals(Boolean.FALSE, PartitionExpressionEvaluator.evaluate(or, bind("cx")));
        assertFalse(PartitionExpressionEvaluator.mayMatch(or, bind("cx")));
        assertEquals(Boolean.TRUE, PartitionExpressionEvaluator.fold(or, bind("ax")));
        assertEquals(Boolean.FALSE, PartitionExpressionEvaluator.fold(or, bind("cx")));
        assertEquals(Boolean.TRUE, PartitionExpressionEvaluator.evaluate(and, bind("ax")));
        assertEquals(Boolean.FALSE, PartitionExpressionEvaluator.evaluate(and, bind("axy")));
        assertEquals(Boolean.FALSE, PartitionExpressionEvaluator.evaluate(not, bind("ax")));
        assertEquals(Boolean.TRUE, PartitionExpressionEvaluator.evaluate(not, bind("bx")));

        // three-valued logic: NULL OR FALSE is NULL, NULL OR TRUE is TRUE, NULL AND FALSE is FALSE
        ScalarOperator isNull = new BinaryPredicateOperator(BinaryType.EQ, first,
                ConstantOperator.createNull(VarcharType.VARCHAR));
        ScalarOperator nullOr = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, isNull, isA);
        ScalarOperator nullAnd = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, isNull, isA);
        assertTrue(PartitionExpressionEvaluator.evaluateConstant(nullOr, bind("bx")).isNull());
        assertEquals(Boolean.TRUE, PartitionExpressionEvaluator.evaluate(nullOr, bind("ax")));
        assertEquals(Boolean.FALSE, PartitionExpressionEvaluator.evaluateConstant(nullAnd, bind("bx")).getBoolean());
        assertTrue(PartitionExpressionEvaluator.evaluateConstant(nullAnd, bind("ax")).isNull());
    }

    @Test
    public void testKeepsNonAsciiStrings() {
        // substr counts UTF-16 code units in the FE but UTF-8 characters in the backend: an emoji is two in the FE
        ScalarOperator emoji = eq(fn("substr", VarcharType.VARCHAR, p, ConstantOperator.createInt(1),
                ConstantOperator.createInt(1)), "😀");
        assertFalse(PartitionExpressionEvaluator.isFoldSafe(emoji));
        assertTrue(PartitionExpressionEvaluator.mayMatch(emoji, bind("😀x")));
        // the backend converts only ASCII letters by default (lower_upper_support_utf8 = false)
        ScalarOperator lower = eq(fn("lower", VarcharType.VARCHAR, p), "a");
        assertTrue(PartitionExpressionEvaluator.isFoldSafe(lower));
        assertTrue(PartitionExpressionEvaluator.mayMatch(lower, bind("Ä")));
        // a non-ASCII constant in the conjunct keeps the partition, whatever its value
        ScalarOperator mixed = eq(fn("substr", VarcharType.VARCHAR,
                fn("concat", VarcharType.VARCHAR, p, ConstantOperator.createVarchar("😀x")),
                ConstantOperator.createInt(3), ConstantOperator.createInt(1)), "x");
        assertTrue(PartitionExpressionEvaluator.mayMatch(mixed, bind("a")));
        // a non-string partition value is unaffected
        ColumnRefOperator i = new ColumnRefOperator(2, IntegerType.INT, "i", true);
        ScalarOperator plusOne = new BinaryPredicateOperator(BinaryType.EQ,
                fn("add", IntegerType.BIGINT, new CastOperator(IntegerType.BIGINT, i), ConstantOperator.createBigint(1)),
                ConstantOperator.createBigint(2));
        assertTrue(PartitionExpressionEvaluator.isFoldSafe(plusOne));
        assertFalse(PartitionExpressionEvaluator.mayMatch(plusOne, Map.of(i, ConstantOperator.createInt(5))));
    }

    @Test
    public void testKeepsExpressionsTheBackendEvaluatesDifferently() {
        // Java regex vs RE2: on 'ab', RE2 replaces the longest alternative ('x'), Java the first ('xb')
        ScalarOperator regex = eq(fn("regexp_replace", VarcharType.VARCHAR, p, ConstantOperator.createVarchar("a|ab"),
                ConstantOperator.createVarchar("x")), "x");
        assertFalse(PartitionExpressionEvaluator.isFoldSafe(regex));
        assertTrue(PartitionExpressionEvaluator.mayMatch(regex, bind("ab")));
        // the FE decodes the query key, the backend matches it as written
        ScalarOperator url = new IsNullPredicateOperator(fn("url_extract_parameter", VarcharType.VARCHAR, p,
                ConstantOperator.createVarchar("q")));
        assertFalse(PartitionExpressionEvaluator.isFoldSafe(url));
        assertTrue(PartitionExpressionEvaluator.mayMatch(url, bind("https://example.com/?%71=x")));
        // the FE keeps a FLOAT as a double, the backend rounds it to single precision
        ScalarOperator floatCast = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(FloatType.DOUBLE, new CastOperator(FloatType.FLOAT, p)),
                ConstantOperator.createDouble(16777217));
        assertFalse(PartitionExpressionEvaluator.isFoldSafe(floatCast));
        assertTrue(PartitionExpressionEvaluator.mayMatch(floatCast, bind("16777217")));
        // a TIME cast to DATETIME takes the current date in the FE, the query start date in the backend
        ColumnRefOperator dt = new ColumnRefOperator(3, DateType.DATETIME, "dt", true);
        ScalarOperator time = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(DateType.DATETIME, new CastOperator(DateType.TIME, dt)), dt);
        assertFalse(PartitionExpressionEvaluator.isFoldSafe(time));
        // a string to DATETIME cast: the FE applies a time zone suffix that the backend ignores
        assertFalse(PartitionExpressionEvaluator.isFoldSafe(new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(DateType.DATETIME, p), dt)));
        // casts both sides convert alike
        assertTrue(PartitionExpressionEvaluator.isFoldSafe(new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(IntegerType.INT, fn("concat", VarcharType.VARCHAR, p, p)),
                ConstantOperator.createInt(1))));
        assertTrue(PartitionExpressionEvaluator.isFoldSafe(new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(DateType.DATE, p), ConstantOperator.createDate(dt0()))));
    }

    @Test
    public void testKeepsInputsTheBackendParsesDifferently() {
        ScalarOperator castInt = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(IntegerType.INT, fn("concat", VarcharType.VARCHAR, ConstantOperator.createVarchar("0"), p)),
                ConstantOperator.createInt(2));
        assertTrue(PartitionExpressionEvaluator.isFoldSafe(castInt));
        // a plain integer string folds
        assertFalse(PartitionExpressionEvaluator.mayMatch(castInt, bind("1")));
        // the FE trims a trailing control character, the backend rejects it
        ScalarOperator castIntIsNull = new IsNullPredicateOperator(
                new CastOperator(IntegerType.INT, fn("concat", VarcharType.VARCHAR, ConstantOperator.createVarchar("0"), p)));
        assertTrue(PartitionExpressionEvaluator.mayMatch(castIntIsNull, bind("1\u0001")));
        assertFalse(PartitionExpressionEvaluator.mayMatch(castIntIsNull, bind("1")));
        // the same nested in an enclosing cast: the inner input is checked as bound, before the outer one is folded
        ScalarOperator nested = new IsNullPredicateOperator(new CastOperator(IntegerType.INT,
                fn("concat", VarcharType.VARCHAR, ConstantOperator.createVarchar("0"),
                        new CastOperator(VarcharType.VARCHAR, new CastOperator(IntegerType.INT, p)))));
        assertTrue(PartitionExpressionEvaluator.isFoldSafe(nested));
        assertTrue(PartitionExpressionEvaluator.mayMatch(nested, bind("1\u0001")));
        assertFalse(PartitionExpressionEvaluator.mayMatch(nested, bind("1")));

        // a DATE string folds; one with a time zone suffix (converted by the FE, ignored by the backend) does not
        ScalarOperator castDate = new BinaryPredicateOperator(BinaryType.EQ, new CastOperator(DateType.DATE, p),
                ConstantOperator.createDate(dt0()));
        assertFalse(PartitionExpressionEvaluator.mayMatch(castDate, bind("2026-09-02")));
        assertFalse(PartitionExpressionEvaluator.mayMatch(castDate, bind("20260902")));
        assertTrue(PartitionExpressionEvaluator.mayMatch(castDate, bind("2026-09-01T23:00:00-08:00")));

        // the FE overflows computing the end of substr(p, 2, 2147483647), the backend returns the suffix
        ScalarOperator suffix = eq(fn("substr", VarcharType.VARCHAR, p, ConstantOperator.createInt(2),
                ConstantOperator.createInt(Integer.MAX_VALUE)), "bc");
        assertTrue(PartitionExpressionEvaluator.mayMatch(suffix, bind("abc")));
        assertTrue(PartitionExpressionEvaluator.mayMatch(suffix, bind("xyz")));

        // a string to DOUBLE (Java also reads "1d") and LARGEINT arithmetic (unbounded in the FE) are not folded
        assertFalse(PartitionExpressionEvaluator.isFoldSafe(new IsNullPredicateOperator(
                new CastOperator(FloatType.DOUBLE, p))));
        assertFalse(PartitionExpressionEvaluator.isFoldSafe(new BinaryPredicateOperator(BinaryType.LT,
                new CastOperator(IntegerType.LARGEINT, p), ConstantOperator.createLargeInt(BigInteger.ZERO))));
    }

    private static LocalDateTime dt0() {
        return LocalDateTime.of(2026, 9, 1, 0, 0);
    }
}
