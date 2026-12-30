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
import com.starrocks.catalog.FunctionSet;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.scalar.ArrayOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriteContext;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.CharType;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.NullType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarcharType;
import mockit.Expectations;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class FoldConstantsRuleTest {
    private final FoldConstantsRule rule = new FoldConstantsRule();

    private static final ConstantOperator OB_TRUE = ConstantOperator.createBoolean(true);
    private static final ConstantOperator OB_FALSE = ConstantOperator.createBoolean(false);
    private static final ConstantOperator OB_NULL = ConstantOperator.createNull(BooleanType.BOOLEAN);

    @Test
    public void testFoldDatetimeCastWithNanosecondFractions() {
        for (boolean implicit : new boolean[] {false, true}) {
            for (String fraction : new String[] {"2638326", "26383261", "263832618", "263832000"}) {
                CastOperator cast = new CastOperator(DateType.DATETIME,
                        ConstantOperator.createVarchar("2026-11-18 18:17:00." + fraction), implicit);
                ScalarOperator result = rule.apply(cast, new ScalarOperatorRewriteContext());
                assertEquals(ConstantOperator.createDatetime(LocalDateTime.of(2026, 11, 18, 18, 17, 0, 263832000)),
                        result);
            }
        }
    }

    @Test
    public void arrayElementAdaptationPreservesFullCharValues() {
        ArrayOperator input = new ArrayOperator(new ArrayType(VarcharType.VARCHAR), false,
                Lists.newArrayList(ConstantOperator.createVarchar("hello world")));
        for (boolean implicit : new boolean[] {false, true}) {
            ScalarOperator result = rule.apply(new CastOperator(new ArrayType(new CharType(5)), input, implicit), null);
            assertEquals("hello world", ((ConstantOperator) result.getChild(0)).getVarchar());
        }
    }

    @Test
    public void arrayFunctionResultAdaptationPreservesFullCharValue() {
        ArrayOperator input = new ArrayOperator(new ArrayType(new CharType(5)), false,
                Lists.newArrayList(ConstantOperator.createChar("hello world", new CharType(5))));
        ScalarOperator result = rule.apply(new CallOperator("array_min", new CharType(5), List.of(input)), null);
        assertEquals("hello world", ((ConstantOperator) result).getVarchar());
    }

    @Test
    public void applyCall() {

        CallOperator root = new CallOperator(FunctionSet.CONCAT, VarcharType.VARCHAR, Lists.newArrayList(
                ConstantOperator.createVarchar("1"),
                ConstantOperator.createVarchar("2"),
                ConstantOperator.createVarchar("3")
        ));

        Function fn = new Function(new FunctionName(FunctionSet.CONCAT),
                new Type[] {VarcharType.VARCHAR}, VarcharType.VARCHAR, false);

        new Expectations(root) {
            {
                root.getFunction();
                result = fn;
            }
        };

        ScalarOperator operator = rule.apply(root, new ScalarOperatorRewriteContext());

        assertEquals(OperatorType.CONSTANT, operator.getOpType());
        assertEquals("123", ((ConstantOperator) operator).getVarchar());
    }

    @Test
    public void applyIn() {
        InPredicateOperator ipo1 = new InPredicateOperator(ConstantOperator.createNull(BooleanType.BOOLEAN));
        assertEquals(OB_NULL, rule.apply(ipo1, null));

        InPredicateOperator ipo2 = new InPredicateOperator(new ColumnRefOperator(1, VarcharType.VARCHAR, "name", true),
                ConstantOperator.createVarchar("test"));
        assertEquals(ipo2, rule.apply(ipo2, null));

        InPredicateOperator ipo3 = new InPredicateOperator(ConstantOperator.createVarchar("test1"),
                ConstantOperator.createVarchar("test2"),
                ConstantOperator.createVarchar("test3"),
                ConstantOperator.createVarchar("test4"),
                ConstantOperator.createVarchar("test1"));
        assertEquals(OB_TRUE, rule.apply(ipo3, null));

        InPredicateOperator ipo4 = new InPredicateOperator(true, ConstantOperator.createVarchar("test1"),
                ConstantOperator.createVarchar("test2"),
                ConstantOperator.createVarchar("test3"),
                ConstantOperator.createVarchar("test4"),
                ConstantOperator.createVarchar("test1"));
        assertEquals(OB_FALSE, rule.apply(ipo4, null));

        InPredicateOperator ipo5 = new InPredicateOperator(true, ConstantOperator.createVarchar("test1"),
                ConstantOperator.createVarchar("test2"),
                ConstantOperator.createVarchar("test3"),
                ConstantOperator.createVarchar("test4"),
                ConstantOperator.createNull(BooleanType.BOOLEAN));

        assertEquals(OB_NULL, rule.apply(ipo5, null));

        InPredicateOperator ipo6 = new InPredicateOperator(true, ConstantOperator.createTime(-1077590.0),
                ConstantOperator.createNull(DateType.TIME));
        assertEquals(OB_NULL, rule.apply(ipo6, null));
    }

    @Test
    public void applyInNull() {
        InPredicateOperator ipo2 = new InPredicateOperator(ConstantOperator.createInt(0),
                ConstantOperator.createNull(IntegerType.INT));
        assertEquals(ConstantOperator.createNull(BooleanType.BOOLEAN), rule.apply(ipo2, null));
    }

    @Test
    public void applyIsNull() {
        IsNullPredicateOperator inpo1 =
                new IsNullPredicateOperator(new ColumnRefOperator(1, BooleanType.BOOLEAN, "name", true));
        assertEquals(inpo1, rule.apply(inpo1, null));

        IsNullPredicateOperator inpo2 = new IsNullPredicateOperator(ConstantOperator.createNull(BooleanType.BOOLEAN));
        assertEquals(OB_TRUE, rule.apply(inpo2, null));

        IsNullPredicateOperator inpo3 = new IsNullPredicateOperator(true, ConstantOperator.createNull(BooleanType.BOOLEAN));
        assertEquals(OB_FALSE, rule.apply(inpo3, null));
    }

    @Test
<<<<<<< HEAD
=======
    public void applyCastForWriteOfDecimal() {
        Type decimal72 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 7, 2);
        ArrayType arrayType = new ArrayType(decimal72);
        assertEquals(ConstantOperator.createNull(decimal72),
                rule.apply(new CastOperator(decimal72, ConstantOperator.createInt(45447405), true), null));
        // The BE does not make an overflow of a cast for a write NULL
        ConstantOperator overflow = ConstantOperator.createInt(45447405);
        CastOperator scalar = new CastOperator(decimal72, overflow, true, true);
        assertEquals(scalar, rule.apply(scalar, null));
        CastOperator array = new CastOperator(arrayType, new ArrayOperator(new ArrayType(IntegerType.INT), false,
                Lists.newArrayList(ConstantOperator.createInt(1), overflow)), true, true);
        assertEquals(array, rule.apply(array, null));
        // The sink sees a value that is past the precision only
        for (int value : List.of(1, 123456)) {
            assertEquals(ConstantOperator.createDecimal(new BigDecimal(value), decimal72),
                    rule.apply(new CastOperator(decimal72, ConstantOperator.createInt(value), true, true), null));
        }
        assertEquals(ConstantOperator.createNull(decimal72), rule.apply(
                new CastOperator(decimal72, ConstantOperator.createNull(IntegerType.INT), true, true), null));
    }

    @Test
    public void applyCastToDecimalPastPrecision() {
        Type decimal3 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 3, 0);
        Type decimal5 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 5, 2);
        // A DECIMAL holds as many digits as its precision: an explicit cast of a value with more is NULL, as in
        // the BE, though the type's storage (DECIMAL32) holds more
        assertEquals(ConstantOperator.createNull(decimal3),
                rule.apply(new CastOperator(decimal3, ConstantOperator.createVarchar("99999")), null));
        assertEquals(ConstantOperator.createNull(decimal5),
                rule.apply(new CastOperator(decimal5, ConstantOperator.createInt(100003)), null));
        // 999.995 rounds to 1000.00
        assertEquals(ConstantOperator.createNull(decimal5),
                rule.apply(new CastOperator(decimal5, ConstantOperator.createVarchar("999.995")), null));
        assertEquals(ConstantOperator.createDecimal(new BigDecimal("999.99"), decimal5),
                rule.apply(new CastOperator(decimal5, ConstantOperator.createVarchar("999.994")), null));
        // An implicit cast keeps the value, for the sink to check
        assertEquals(ConstantOperator.createDecimal(new BigDecimal("99999"), decimal3),
                rule.apply(new CastOperator(decimal3, ConstantOperator.createVarchar("99999"), true), null));
        // The BE rounds the binary value of a DOUBLE, 9.99499..., to 9.99, so the FE, which rounds 9.995 to 10.00,
        // leaves that cast to the BE
        Type decimal32 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 3, 2);
        CastOperator doubleCast = new CastOperator(decimal32, ConstantOperator.createDouble(9.995));
        assertEquals(doubleCast, rule.apply(doubleCast, null));
        // As in the BE, a cast between fully compatible types is not checked: the planner takes it for one that
        // gives no NULL
        Type decimal53 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 5, 3);
        assertEquals(ConstantOperator.createDecimal(new BigDecimal("999.99"), decimal53),
                rule.apply(new CastOperator(decimal53,
                        ConstantOperator.createDecimal(new BigDecimal("999.99"), decimal5)), null));
    }

    @Test
    public void applyCastToDecimalArrayPastPrecision() {
        Type decimal3 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 3, 0);
        ArrayOperator input = new ArrayOperator(new ArrayType(IntegerType.INT), false,
                Lists.newArrayList(ConstantOperator.createInt(9999), ConstantOperator.createInt(999)));
        // An explicit cast checks each element against the precision, as the BE does
        ScalarOperator explicit = rule.apply(new CastOperator(new ArrayType(decimal3), input), null);
        assertEquals(ConstantOperator.createNull(decimal3), explicit.getChild(0));
        assertEquals(ConstantOperator.createDecimal(new BigDecimal("999"), decimal3), explicit.getChild(1));
        // An implicit cast keeps the values, for the sink to check
        ScalarOperator implicit = rule.apply(new CastOperator(new ArrayType(decimal3), input, true), null);
        assertEquals(ConstantOperator.createDecimal(new BigDecimal("9999"), decimal3), implicit.getChild(0));
    }

    @Test
    public void arrayFunctionKeepsDecimalCastLeftToTheBe() {
        // An explicit cast of 9999 to DECIMAL(3, 0) still here was left for the BE (with ERROR_IF_OVERFLOW it raises
        // an error): array_min must not fold the INT elements under it
        Type decimal3 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 3, 0);
        ArrayOperator input = new ArrayOperator(new ArrayType(IntegerType.INT), false,
                Lists.newArrayList(ConstantOperator.createInt(9999)));
        ScalarOperator cast = new CastOperator(new ArrayType(decimal3), input);
        ScalarOperator result = rule.apply(new CallOperator("array_min", decimal3, List.of(cast)), null);
        assertTrue(isArrayMin(result), result.toString());
        // An implicit cast keeps the values, so the elements are folded as before
        ScalarOperator implicit = new CastOperator(new ArrayType(decimal3), input, true);
        ScalarOperator folded = rule.apply(new CallOperator("array_min", decimal3, List.of(implicit)), null);
        assertFalse(isArrayMin(folded), folded.toString());
    }

    private static boolean isArrayMin(ScalarOperator operator) {
        return operator instanceof CallOperator && "array_min".equals(((CallOperator) operator).getFnName());
    }

    @Test
>>>>>>> 0efefc9 ([BugFix] Check the declared precision of DECIMAL columns when writing Iceberg and Hive tables (#88763))
    public void applyCast() {
        CastOperator cast1 = new CastOperator(BooleanType.BOOLEAN, ConstantOperator.createNull(NullType.NULL));
        assertEquals(OB_NULL, rule.apply(cast1, null));

        CastOperator cast2 = new CastOperator(BooleanType.BOOLEAN,
                new ColumnRefOperator(1, VarcharType.VARCHAR, "test", true));
        assertEquals(cast2, rule.apply(cast2, null));

        CastOperator cast3 = new CastOperator(BooleanType.BOOLEAN, ConstantOperator.createChar("true"));
        assertEquals(ConstantOperator.createBoolean(true), rule.apply(cast3, null));

        CastOperator cast4 = new CastOperator(VarcharType.VARCHAR, ConstantOperator.createBigint(123));
        assertEquals(ConstantOperator.createVarchar("123"), rule.apply(cast4, null));

        CastOperator cast5 = new CastOperator(DateType.DATE, ConstantOperator.createVarchar("2020-02-12 12:23:00"));
        assertEquals(ConstantOperator.createDate(LocalDateTime.of(2020, 2, 12, 0, 0, 0)), rule.apply(cast5, null));

        CastOperator cast6 = new CastOperator(
                IntegerType.BIGINT, ConstantOperator.createDate(LocalDateTime.of(2020, 2, 12, 0, 0, 0)));
        assertEquals(ConstantOperator.createBigint(20200212), rule.apply(cast6, null));

        CastOperator cast7 = new CastOperator(TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 1, 1),
                ConstantOperator.createDecimal(BigDecimal.valueOf(0.00008),
                TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 6, 6))
        );
        assertEquals("0.0", rule.apply(cast7, null).toString());

        // cast(96.1 as int)-> 96
        CastOperator cast8 = new CastOperator(IntegerType.INT, ConstantOperator.createDouble(96.1));
        assertEquals(ConstantOperator.createInt(96), rule.apply(cast8, null));
    }

    @Test
    public void foldSpaceSeparatedTimestampWithOffsetPreservesWallClock() {
        for (String offset : List.of("+00:00", "+05:30", "-07:00")) {
            for (boolean implicit : new boolean[] {false, true}) {
                for (String fraction : List.of("", ".2", ".205", ".205260")) {
                    String value = "2026-10-20 08:42:44" + fraction + offset;
                    ScalarOperator cast = new CastOperator(DateType.DATETIME,
                            ConstantOperator.createVarchar(value), implicit);
                    LocalDateTime expected = LocalDateTime.parse("2026-10-20T08:42:44" + fraction);
                    assertEquals(ConstantOperator.createDatetime(expected), rule.apply(cast, null), value);
                }
            }
        }
    }

    @Test
    public void unsupportedSpaceSeparatedTimestampCastsRemainUnfolded() {
        for (String value : List.of(
                "2026-02-30 08:42:44.205260+00:00",
                "2026-10-20 24:42:44.205260+00:00",
                "2026-10-20 08:42:44.205260+19:00",
                "2026-10-20 08:42:44.205260+00:60",
                "+02026-10-20 08:42:44.205260+00:00",
                "2026-10-20 08:42:44.205260+00:00junk",
                "2026-10-20 08:42:44.2052601+00:00")) {
            CastOperator cast = new CastOperator(DateType.DATETIME, ConstantOperator.createVarchar(value));
            assertEquals(cast, rule.apply(cast, null), value);
        }
    }

    @Test
    public void foldUtcTimestampCastsPreservesWallClock() {
        for (String fraction : List.of("", ".2", ".20", ".205", ".2052", ".20526", ".205260")) {
            String value = "2026-10-20 08:42:44" + fraction + " UTC";
            LocalDateTime expected = LocalDateTime.parse("2026-10-20T08:42:44" + fraction);
            for (boolean implicit : new boolean[] {false, true}) {
                ScalarOperator cast = new CastOperator(DateType.DATETIME, ConstantOperator.createVarchar(value), implicit);
                assertEquals(ConstantOperator.createDatetime(expected), rule.apply(cast, null), value);
                ScalarOperator dateCast = new CastOperator(DateType.DATE, ConstantOperator.createVarchar(value), implicit);
                assertEquals(ConstantOperator.createDate(expected.toLocalDate().atStartOfDay()),
                        rule.apply(dateCast, null), value);
            }
        }
    }

    @Test
    public void foldDateOnlyUtcCastsToMidnight() {
        for (String date : List.of("0001-01-01", "2000-02-29", "2026-10-27", "2026-11-03", "9999-12-31")) {
            LocalDateTime expected = LocalDate.parse(date).atStartOfDay();
            for (boolean implicit : new boolean[] {false, true}) {
                for (DateType type : List.of(DateType.DATE, DateType.DATETIME)) {
                    CastOperator cast = new CastOperator(type, ConstantOperator.createVarchar(date + " UTC"), implicit);
                    assertEquals(type.isDate() ? ConstantOperator.createDate(expected)
                                    : ConstantOperator.createDatetime(expected), rule.apply(cast, null), date);
                }
            }
        }
    }

    @Test
    public void unsupportedDateOnlyUtcCastsRemainUnfolded() {
        for (String value : List.of("2026-02-29 UTC", "1900-02-29 UTC", "0000-01-01 UTC", "2026-10-27 utc",
                "2026-10-27 UTCjunk", "2026-10-27 UTC+00:00", "2026-10-27  UTC", "2026-10-27 Asia/Kolkata")) {
            CastOperator cast = new CastOperator(DateType.DATETIME, ConstantOperator.createVarchar(value));
            assertEquals(cast, rule.apply(cast, null), value);
        }
    }

    @Test
    public void unsupportedUtcTimestampCastsRemainUnfolded() {
        for (String value : List.of("2026-02-30 08:42:44 UTC", "2026-10-20 24:00:00 UTC",
                "2026-10-20 08:42:44.2052601 UTC", "2026-10-20 08:42:44 UTCjunk",
                "0000-01-01 00:00:00 UTC", "2026-10-20 08:42:44 America/Los_Angeles")) {
            CastOperator cast = new CastOperator(DateType.DATETIME, ConstantOperator.createVarchar(value));
            assertEquals(cast, rule.apply(cast, null), value);
        }
    }

    @Test
    public void explicitCharCastTruncatesButAssignmentCastPreservesValue() {
        ConstantOperator value = ConstantOperator.createBigint(1775580223839L);
        CharType target = new CharType(10);
        assertEquals("1775580223", ((ConstantOperator) rule.apply(new CastOperator(target, value), null)).getVarchar());
        assertEquals("1775580223839",
                ((ConstantOperator) rule.apply(new CastOperator(target, value, true), null)).getVarchar());
        assertEquals(ConstantOperator.createNull(target),
                rule.apply(new CastOperator(target, ConstantOperator.createNull(VarcharType.VARCHAR)), null));
        CastOperator numeric = new CastOperator(IntegerType.BIGINT,
                rule.apply(new CastOperator(target, value), null));
        assertEquals(ConstantOperator.createBigint(1775580223L), rule.apply(numeric, null));
    }

    @Test
    public void applyBinary() {
        BinaryPredicateOperator bpo1 = new BinaryPredicateOperator(BinaryType.EQ,
                ConstantOperator.createNull(IntegerType.INT), ConstantOperator.createInt(1));
        assertEquals(OB_NULL, rule.apply(bpo1, null));

        BinaryPredicateOperator bpo2 = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, IntegerType.INT, "name", true), ConstantOperator.createInt(1));
        assertEquals(bpo2, rule.apply(bpo2, null));

        BinaryPredicateOperator bpo3 = new BinaryPredicateOperator(BinaryType.EQ,
                ConstantOperator.createInt(1), ConstantOperator.createInt(1));
        assertEquals(OB_TRUE, rule.apply(bpo3, null));

        BinaryPredicateOperator bpo4 = new BinaryPredicateOperator(BinaryType.NE,
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 1, 0, 0)),
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 1, 0, 0)));
        assertEquals(OB_FALSE, rule.apply(bpo4, null));

        BinaryPredicateOperator bpo5 = new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL,
                ConstantOperator.createNull(BooleanType.BOOLEAN), ConstantOperator.createNull(BooleanType.BOOLEAN));
        assertEquals(OB_TRUE, rule.apply(bpo5, null));

        BinaryPredicateOperator bpo6 = new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL,
                ConstantOperator.createNull(BooleanType.BOOLEAN), ConstantOperator.createInt(1));
        assertEquals(OB_FALSE, rule.apply(bpo6, null));

        BinaryPredicateOperator bpo7 = new BinaryPredicateOperator(BinaryType.GE,
                ConstantOperator.createInt(1), ConstantOperator.createInt(1));
        assertEquals(OB_TRUE, rule.apply(bpo7, null));

        BinaryPredicateOperator bpo8 = new BinaryPredicateOperator(BinaryType.GT,
                ConstantOperator.createInt(1), ConstantOperator.createInt(1));
        assertEquals(OB_FALSE, rule.apply(bpo8, null));

        BinaryPredicateOperator bpo9 = new BinaryPredicateOperator(BinaryType.LE,
                ConstantOperator.createInt(1), ConstantOperator.createInt(1));
        assertEquals(OB_TRUE, rule.apply(bpo9, null));

        BinaryPredicateOperator bpo10 = new BinaryPredicateOperator(BinaryType.LT,
                ConstantOperator.createInt(1), ConstantOperator.createInt(1));
        assertEquals(OB_FALSE, rule.apply(bpo10, null));

    }

    @Test
    public void applyBinaryNegativeZeroDouble() {
        // Regression for #80066: folding a DOUBLE comparison against a negative zero must follow
        // IEEE-754, i.e. match what the BE computes for the same value read from a column. Before the
        // fix Double.compare ordered -0.0 below +0.0, so "-0.0 = 0.0" folded to false and "-0.0 < 0"
        // to true -- the opposite of runtime evaluation.
        ConstantOperator negZero = ConstantOperator.createDouble(-0.0);
        ConstantOperator posZero = ConstantOperator.createDouble(0.0);

        assertEquals(OB_TRUE, rule.apply(new BinaryPredicateOperator(BinaryType.EQ, negZero, posZero), null));
        assertEquals(OB_FALSE, rule.apply(new BinaryPredicateOperator(BinaryType.NE, negZero, posZero), null));
        assertEquals(OB_FALSE, rule.apply(new BinaryPredicateOperator(BinaryType.LT, negZero, posZero), null));
        assertEquals(OB_TRUE, rule.apply(new BinaryPredicateOperator(BinaryType.LE, negZero, posZero), null));
        assertEquals(OB_FALSE, rule.apply(new BinaryPredicateOperator(BinaryType.GT, negZero, posZero), null));
        assertEquals(OB_TRUE, rule.apply(new BinaryPredicateOperator(BinaryType.GE, negZero, posZero), null));
        assertEquals(OB_TRUE, rule.apply(new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL, negZero, posZero), null));
        // -0.0 IN (0.0) must fold to true.
        assertEquals(OB_TRUE, rule.apply(new InPredicateOperator(negZero, posZero), null));

        // Non-zero values keep their normal ordering after the fix.
        assertEquals(OB_TRUE, rule.apply(new BinaryPredicateOperator(BinaryType.LT,
                ConstantOperator.createDouble(-1.0), posZero), null));
        assertEquals(OB_TRUE, rule.apply(new BinaryPredicateOperator(BinaryType.GT,
                ConstantOperator.createDouble(2.0), ConstantOperator.createDouble(1.0)), null));
    }

    @Test
    public void applyBinaryNegativeZeroFloat() {
        // Same as above but for FLOAT, which shares the double comparison path.
        ConstantOperator negZero = ConstantOperator.createFloat(-0.0);
        ConstantOperator posZero = ConstantOperator.createFloat(0.0);

        assertEquals(OB_TRUE, rule.apply(new BinaryPredicateOperator(BinaryType.EQ, negZero, posZero), null));
        assertEquals(OB_FALSE, rule.apply(new BinaryPredicateOperator(BinaryType.LT, negZero, posZero), null));
        assertEquals(OB_TRUE, rule.apply(new BinaryPredicateOperator(BinaryType.GE, negZero, posZero), null));
    }

    @Test
    public void applyLikeFolding() {
        // Values below are what the FE Parser produces after the first layer of string-literal
        // escaping (AstBuilderUtils.decodeStringLiteral). Java string mapping:
        //   SQL 'a\\b'   → Java "a\\b"  (3 chars: a, \, b)
        //   SQL 'a\\\\b' → Java "a\\\\b" (4 chars: a, \, \, b)
        //   SQL '100\\%' → Java "100\\%" (5 chars: 1,0,0,\,%) — Parser keeps \% intact
        //   SQL 'a\\_b'  → Java "a\\_b"  (4 chars: a,\,_,b)   — Parser keeps \_ intact

        // Bug regression: 'a\\b' LIKE 'a\\\\b' must return 1 (MySQL), was 0 before fix
        assertEquals(OB_TRUE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("a\\b"),
                ConstantOperator.createVarchar("a\\\\b")), null));

        // Bug regression: 'a\\b' LIKE 'a\\b' must return 0 (MySQL), was 1 before fix
        assertEquals(OB_FALSE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("a\\b"),
                ConstantOperator.createVarchar("a\\b")), null));

        // Escaped % as literal: '100%' LIKE '100\%' → 1 (\% matches the literal % in text)
        assertEquals(OB_TRUE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("100%"),
                ConstantOperator.createVarchar("100\\%")), null));

        // Escaped % must NOT act as wildcard: '100abc' LIKE '100\%' → 0
        assertEquals(OB_FALSE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("100abc"),
                ConstantOperator.createVarchar("100\\%")), null));

        // Plain equals (no backslash) — existing behavior preserved
        assertEquals(OB_TRUE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("hello"),
                ConstantOperator.createVarchar("hello")), null));

        // Plain startsWith — existing behavior preserved
        assertEquals(OB_TRUE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("abcdef"),
                ConstantOperator.createVarchar("abc%")), null));

        // Pattern with _ wildcard: not a fast-path pattern, returned to BE as-is
        LikePredicateOperator withUnderscore = new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("abc"),
                ConstantOperator.createVarchar("a_c"));
        assertEquals(withUnderscore, rule.apply(withUnderscore, null));

        // Non-constant text: not folded, returned as-is
        LikePredicateOperator nonConst = new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                new ColumnRefOperator(1, VarcharType.VARCHAR, "col", true),
                ConstantOperator.createVarchar("a\\\\b"));
        assertEquals(nonConst, rule.apply(nonConst, null));

        // endsWith path: 'xyzabc' LIKE '%abc' → 1
        assertEquals(OB_TRUE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("xyzabc"),
                ConstantOperator.createVarchar("%abc")), null));

        // contains path: 'xyzabcdef' LIKE '%abc%' → 1
        assertEquals(OB_TRUE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("xyzabcdef"),
                ConstantOperator.createVarchar("%abc%")), null));

        // Trailing lone backslash — invalid LIKE escape, not folded → return predicate
        LikePredicateOperator trailingSlash = new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("a\\"),
                ConstantOperator.createVarchar("a\\"));
        assertEquals(trailingSlash, rule.apply(trailingSlash, null));

        // startsWith with escaped % in body: text must start with literal "a%xy"
        // SQL pattern 'a\%xy%': Parser keeps \% → Java "a\\%xy%"; trailing % is the real wildcard
        assertEquals(OB_TRUE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("a%xyz"),
                ConstantOperator.createVarchar("a\\%xy%")), null));

        // \% in body is NOT a wildcard: "aXxyz" does not start with "a%xy"
        assertEquals(OB_FALSE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("aXxyz"),
                ConstantOperator.createVarchar("a\\%xy%")), null));

        // --- Escaped wildcard directly adjacent to a real wildcard (regression for the
        //     stripStart/stripEnd over-strip bug; only passes with the capture-group fix) ---

        // startsWith: SQL 'abc\%%' → Java "abc\\%%": literal "abc%" + trailing wildcard %.
        // Must match text starting with "abc%".
        assertEquals(OB_TRUE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("abc%xyz"),
                ConstantOperator.createVarchar("abc\\%%")), null));
        assertEquals(OB_FALSE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("abcXyz"),
                ConstantOperator.createVarchar("abc\\%%")), null));

        // endsWith: SQL '%\%abc' → Java "%\\%abc": leading wildcard % + literal "%abc".
        // Must match text ending with "%abc".
        assertEquals(OB_TRUE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("xyz%abc"),
                ConstantOperator.createVarchar("%\\%abc")), null));
        assertEquals(OB_FALSE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("xyzabc"),
                ConstantOperator.createVarchar("%\\%abc")), null));

        // contains: SQL '%a\%b%' → Java "%a\\%b%": wildcards on both ends, literal "a%b" inside.
        // Must match text containing "a%b".
        assertEquals(OB_TRUE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("xa%by"),
                ConstantOperator.createVarchar("%a\\%b%")), null));
        assertEquals(OB_FALSE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("xaXby"),
                ConstantOperator.createVarchar("%a\\%b%")), null));

        // --- Other escape forms ---

        // Double backslash + wildcard: SQL 'a\\%' → Java "a\\\\%": literal "a\" + wildcard %.
        // Must match text starting with "a\".
        assertEquals(OB_TRUE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("a\\xyz"),
                ConstantOperator.createVarchar("a\\\\%")), null));

        // Trailing escaped backslash (EQUALS): SQL 'abc\\' → Java "abc\\\\": literal "abc\".
        assertEquals(OB_TRUE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("abc\\"),
                ConstantOperator.createVarchar("abc\\\\")), null));

        // Escaped underscore as a literal: SQL 'a\_b' → Java "a\\_b": literal "a_b".
        assertEquals(OB_TRUE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("a_b"),
                ConstantOperator.createVarchar("a\\_b")), null));
        assertEquals(OB_FALSE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("aXb"),
                ConstantOperator.createVarchar("a\\_b")), null));

        // --- Cases that are intentionally NOT folded (returned to BE) ---

        // Pure wildcards have no literal body → not folded
        LikePredicateOperator pureWildcard = new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("anything"),
                ConstantOperator.createVarchar("%"));
        assertEquals(pureWildcard, rule.apply(pureWildcard, null));

        // Empty pattern → not folded
        LikePredicateOperator emptyPattern = new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("x"),
                ConstantOperator.createVarchar(""));
        assertEquals(emptyPattern, rule.apply(emptyPattern, null));

        // REGEXP (not LIKE) type → not folded by this rule
        LikePredicateOperator regexp = new LikePredicateOperator(
                LikePredicateOperator.LikeType.REGEXP,
                ConstantOperator.createVarchar("abc"),
                ConstantOperator.createVarchar("abc"));
        assertEquals(regexp, rule.apply(regexp, null));

        // --- Other correctness checks ---

        // NULL operand → NULL
        assertEquals(OB_NULL, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createNull(VarcharType.VARCHAR),
                ConstantOperator.createVarchar("abc")), null));

        // LIKE folding is case-sensitive (binary collation): 'ABC' LIKE 'abc' → 0
        assertEquals(OB_FALSE, rule.apply(new LikePredicateOperator(
                LikePredicateOperator.LikeType.LIKE,
                ConstantOperator.createVarchar("ABC"),
                ConstantOperator.createVarchar("abc")), null));
    }
}
