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
import com.starrocks.catalog.FunctionName;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.BitmapType;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.JsonType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import mockit.Expectations;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ScalarOperatorEvaluatorTest {
    private static Function aiCompleteFunction() {
        FunctionSet functionSet = new FunctionSet();
        functionSet.init();
        Function fn = functionSet.getFunction(new Function(new FunctionName("ai_complete"),
                new Type[] {VarcharType.VARCHAR, VarcharType.VARCHAR, VarcharType.VARCHAR, JsonType.JSON},
                VarcharType.VARCHAR, false), Function.CompareMode.IS_IDENTICAL);
        Assertions.assertNotNull(fn);
        return fn;
    }

    @Test
    public void evaluationPreservesAiCallsIncludingNullArguments() {
        Function fn = aiCompleteFunction();
        for (ConstantOperator argument : List.of(ConstantOperator.createNull(VarcharType.VARCHAR),
                ConstantOperator.createVarchar("prompt"))) {
            CallOperator call = new CallOperator(fn.functionName(), fn.getReturnType(),
                    List.of(argument, ConstantOperator.createVarchar(""), ConstantOperator.createVarchar(""),
                            ConstantOperator.createNull(JsonType.JSON)), fn);
            Assertions.assertSame(call, ScalarOperatorEvaluator.INSTANCE.evaluation(call));
            Assertions.assertSame(call, ScalarOperatorEvaluator.INSTANCE.evaluation(call, true));
            assertTrue(Utils.isNotAlwaysNullResultWithNullScalarOperator(call));
        }
    }

    @Test
    public void foldingAiArgumentsPreservesTheAiCall() {
        Function lower = new Function(new FunctionName(FunctionSet.LOWER),
                new Type[] {VarcharType.VARCHAR}, VarcharType.VARCHAR, false);
        CallOperator argument = new CallOperator(FunctionSet.LOWER, VarcharType.VARCHAR,
                List.of(ConstantOperator.createVarchar("PROMPT")), lower);
        Function ai = aiCompleteFunction();
        CallOperator call = new CallOperator(ai.functionName(), ai.getReturnType(),
                List.of(argument, ConstantOperator.createVarchar(""), ConstantOperator.createVarchar(""),
                        ConstantOperator.createNull(JsonType.JSON)), ai);

        ScalarOperator result = new ScalarOperatorRewriter().rewrite(call, ScalarOperatorRewriter.FOLD_CONSTANT_RULES);

        Assertions.assertInstanceOf(CallOperator.class, result);
        assertTrue(((CallOperator) result).getFunction().isAI());
        assertEquals(ConstantOperator.createVarchar("prompt"), result.getChild(0));
    }

    @Test
    public void evaluationNotConstant() {
        CallOperator operator = new CallOperator(FunctionSet.IFNULL, IntegerType.INT,
                Lists.newArrayList(new ColumnRefOperator(1, IntegerType.INT, "test", true), ConstantOperator.createInt(2)));

        ScalarOperator result = ScalarOperatorEvaluator.INSTANCE.evaluation(operator);

        assertEquals(result, operator);
    }

    @Test
    public void evaluationNull() {
        CallOperator operator = new CallOperator(FunctionSet.CONCAT, VarcharType.VARCHAR,
                Lists.newArrayList(ConstantOperator.createVarchar("test"), ConstantOperator.createNull(VarcharType.VARCHAR)));

        Function fn = new Function(new FunctionName(FunctionSet.CONCAT),
                new Type[] {VarcharType.VARCHAR}, VarcharType.VARCHAR, false);

        new Expectations(operator) {
            {
                operator.getFunction();
                result = fn;
            }
        };

        ScalarOperator result = ScalarOperatorEvaluator.INSTANCE.evaluation(operator);

        assertEquals(OperatorType.CONSTANT, result.getOpType());
        assertTrue(((ConstantOperator) result).isNull());
    }

    @Test
    public void evaluationArrayArgs() {
        CallOperator operator = new CallOperator(FunctionSet.CONCAT, VarcharType.VARCHAR,
                Lists.newArrayList(ConstantOperator.createVarchar("test"), ConstantOperator.createVarchar("123")));

        Function fn = new Function(new FunctionName(FunctionSet.CONCAT),
                new Type[] {VarcharType.VARCHAR}, VarcharType.VARCHAR, false);

        new Expectations(operator) {
            {
                operator.getFunction();
                result = fn;
            }
        };

        ScalarOperator result = ScalarOperatorEvaluator.INSTANCE.evaluation(operator);

        assertEquals(OperatorType.CONSTANT, result.getOpType());
        assertEquals("test123", ((ConstantOperator) result).getVarchar());
    }

    @Test
    public void evaluationRegexpReplace() {
        CallOperator operator = new CallOperator(FunctionSet.REGEXP_REPLACE, VarcharType.VARCHAR,
                Lists.newArrayList(
                        ConstantOperator.createVarchar("a b c"),
                        ConstantOperator.createVarchar("(b)"),
                        ConstantOperator.createVarchar("<\\1>")));

        Function fn = new Function(new FunctionName(FunctionSet.REGEXP_REPLACE),
                new Type[] {VarcharType.VARCHAR, VarcharType.VARCHAR, VarcharType.VARCHAR}, VarcharType.VARCHAR, false);

        new Expectations(operator) {
            {
                operator.getFunction();
                result = fn;
            }
        };

        ScalarOperator result = ScalarOperatorEvaluator.INSTANCE.evaluation(operator);
        assertEquals(OperatorType.CONSTANT, result.getOpType());
        assertEquals("a <b> c", ((ConstantOperator) result).getVarchar());
    }

    @Test
    public void evaluationRegexpReplaceFallbackToBE() {
        CallOperator operator = new CallOperator(FunctionSet.REGEXP_REPLACE, VarcharType.VARCHAR,
                Lists.newArrayList(
                        ConstantOperator.createVarchar("abcd"),
                        ConstantOperator.createVarchar("(unclosed"),
                        ConstantOperator.createVarchar("xx")));

        Function fn = new Function(new FunctionName(FunctionSet.REGEXP_REPLACE),
                new Type[] {VarcharType.VARCHAR, VarcharType.VARCHAR, VarcharType.VARCHAR}, VarcharType.VARCHAR, false);

        new Expectations(operator) {
            {
                operator.getFunction();
                result = fn;
            }
        };

        ScalarOperator result = ScalarOperatorEvaluator.INSTANCE.evaluation(operator);
        assertEquals(operator, result);
    }

    @Test
    public void evaluationRegexpReplaceEmptyPatternFallbackToBE() {
        CallOperator operator = new CallOperator(FunctionSet.REGEXP_REPLACE, VarcharType.VARCHAR,
                Lists.newArrayList(
                        ConstantOperator.createVarchar(""),
                        ConstantOperator.createVarchar(""),
                        ConstantOperator.createVarchar("xx")));

        Function fn = new Function(new FunctionName(FunctionSet.REGEXP_REPLACE),
                new Type[] {VarcharType.VARCHAR, VarcharType.VARCHAR, VarcharType.VARCHAR}, VarcharType.VARCHAR, false);

        new Expectations(operator) {
            {
                operator.getFunction();
                result = fn;
            }
        };

        ScalarOperator result = ScalarOperatorEvaluator.INSTANCE.evaluation(operator);
        assertEquals(operator, result);
    }

    @Test
    public void evaluationRegexpReplaceGlobal() {
        CallOperator operator = new CallOperator(FunctionSet.REGEXP_REPLACE, VarcharType.VARCHAR,
                Lists.newArrayList(
                        ConstantOperator.createVarchar("xxxx"),
                        ConstantOperator.createVarchar("xx"),
                        ConstantOperator.createVarchar("-")));

        Function fn = new Function(new FunctionName(FunctionSet.REGEXP_REPLACE),
                new Type[] {VarcharType.VARCHAR, VarcharType.VARCHAR, VarcharType.VARCHAR}, VarcharType.VARCHAR, false);

        new Expectations(operator) {
            {
                operator.getFunction();
                result = fn;
            }
        };

        ScalarOperator result = ScalarOperatorEvaluator.INSTANCE.evaluation(operator);
        assertEquals(OperatorType.CONSTANT, result.getOpType());
        assertEquals("--", ((ConstantOperator) result).getVarchar());
    }

    @Test
    public void evaluationFromUtc() {
        CallOperator operator = new CallOperator(FunctionSet.STR_TO_DATE, VarcharType.VARCHAR, Lists.newArrayList(
                ConstantOperator.createVarchar("2003-10-11 23:56:25"),
                ConstantOperator.createVarchar("%Y-%m-%d %H:%i:%s")
        ));

        Function fn =
                new Function(new FunctionName(FunctionSet.STR_TO_DATE), new Type[] {VarcharType.VARCHAR, VarcharType.VARCHAR},
                        DateType.DATETIME,
                        false);

        new Expectations(operator) {
            {
                operator.getFunction();
                result = fn;
            }
        };

        ScalarOperator result = ScalarOperatorEvaluator.INSTANCE.evaluation(operator);
        assertEquals(LocalDateTime.of(2003, 10, 11, 23, 56, 25), ((ConstantOperator) result).getDatetime());
    }

    @Test
    public void evaluationNonNullableFunc() {
        CallOperator operator = new CallOperator(FunctionSet.BITMAP_COUNT, IntegerType.BIGINT,
                Lists.newArrayList(ConstantOperator.createNull(BitmapType.BITMAP)));

        Function fn = new Function(new FunctionName(FunctionSet.BITMAP_COUNT),
                new Type[] {BitmapType.BITMAP}, IntegerType.BIGINT, false);
        new Expectations(operator) {
            {
                operator.getFunction();
                result = fn;
            }
        };

        ScalarOperator result = ScalarOperatorEvaluator.INSTANCE.evaluation(operator);

        assertEquals(result, operator);
    }

    @Test
    public void evaluationVariadicHashFunctions() {
        ConstantOperator first = ConstantOperator.createVarchar("hello");
        ConstantOperator second = ConstantOperator.createVarchar("world");
        ConstantOperator third = ConstantOperator.createVarchar("starrocks");

        CallOperator xxHash32 = constantFunctionCall(FunctionSet.XX_HASH32, IntegerType.INT, first, second, third);
        Assertions.assertTrue(ScalarOperatorEvaluator.INSTANCE.isFEConstantFunction(xxHash32));
        ScalarOperator result = ScalarOperatorEvaluator.INSTANCE.evaluation(xxHash32);
        assertEquals(OperatorType.CONSTANT, result.getOpType());
        assertEquals(ScalarOperatorFunctions.xxHash32(first, second, third).getInt(),
                ((ConstantOperator) result).getInt());

        CallOperator xxHash64 = constantFunctionCall(FunctionSet.XX_HASH64, IntegerType.BIGINT, first, second, third);
        Assertions.assertTrue(ScalarOperatorEvaluator.INSTANCE.isFEConstantFunction(xxHash64));
        result = ScalarOperatorEvaluator.INSTANCE.evaluation(xxHash64);
        assertEquals(OperatorType.CONSTANT, result.getOpType());
        assertEquals(ScalarOperatorFunctions.xxHash64(first, second, third).getBigint(),
                ((ConstantOperator) result).getBigint());

        CallOperator xxHash3Bigint = constantFunctionCall(
                FunctionSet.XX_HASH3_64, IntegerType.BIGINT, first, second, third);
        Assertions.assertTrue(ScalarOperatorEvaluator.INSTANCE.isFEConstantFunction(xxHash3Bigint));
        result = ScalarOperatorEvaluator.INSTANCE.evaluation(xxHash3Bigint);
        assertEquals(OperatorType.CONSTANT, result.getOpType());
        assertEquals(ScalarOperatorFunctions.xxHash3_64(first, second, third).getBigint(),
                ((ConstantOperator) result).getBigint());
    }

    @Test
    public void evaluationSubstringOverflow() {
        // Expected values follow BE StringFunctions::substring (issue 85040):
        // substr/substring constant folding must not overflow when position + length exceeds INT_MAX.
        for (String fnName : List.of(FunctionSet.SUBSTR, FunctionSet.SUBSTRING)) {
            CallOperator posCall = constantFunctionCall(fnName, VarcharType.VARCHAR,
                    ConstantOperator.createVarchar("abcdefghij"),
                    ConstantOperator.createInt(3),
                    ConstantOperator.createInt(2147483646));
            ScalarOperator posResult = ScalarOperatorEvaluator.INSTANCE.evaluation(posCall);
            assertEquals(OperatorType.CONSTANT, posResult.getOpType());
            assertEquals("cdefghij", ((ConstantOperator) posResult).getVarchar());

            CallOperator negCall = constantFunctionCall(fnName, VarcharType.VARCHAR,
                    ConstantOperator.createVarchar("abcdefghij"),
                    ConstantOperator.createInt(-1),
                    ConstantOperator.createInt(2147483646));
            ScalarOperator negResult = ScalarOperatorEvaluator.INSTANCE.evaluation(negCall);
            assertEquals(OperatorType.CONSTANT, negResult.getOpType());
            assertEquals("j", ((ConstantOperator) negResult).getVarchar());
        }
    }

    @Test
    public void testCreateConstantValue() {
        ConstantOperator tinyInt = ConstantOperator.createExampleValueByType(IntegerType.TINYINT);
        Assertions.assertTrue(tinyInt.getTinyInt() == 1);
        ConstantOperator smallInt = ConstantOperator.createExampleValueByType(IntegerType.SMALLINT);
        Assertions.assertTrue(smallInt.getSmallint() == 1);
        ConstantOperator intValue = ConstantOperator.createExampleValueByType(IntegerType.INT);
        Assertions.assertTrue(intValue.getInt() == 1);
        ConstantOperator bigInt = ConstantOperator.createExampleValueByType(IntegerType.BIGINT);
        Assertions.assertTrue(bigInt.getBigint() == 1L);
        ConstantOperator largeInt = ConstantOperator.createExampleValueByType(IntegerType.LARGEINT);
        Assertions.assertTrue(largeInt.getLargeInt().equals(new BigInteger("1")));
    }

    private static CallOperator constantFunctionCall(String fnName, Type returnType, ConstantOperator... args) {
        Type[] argTypes = Arrays.stream(args).map(ConstantOperator::getType).toArray(Type[]::new);
        Function fn = new Function(new FunctionName(fnName), argTypes, returnType, false);
        List<ScalarOperator> arguments = Lists.newArrayList(args);
        return new CallOperator(fnName, returnType, arguments, fn);
    }

}
