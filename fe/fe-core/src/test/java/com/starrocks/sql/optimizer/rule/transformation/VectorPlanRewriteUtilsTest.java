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

package com.starrocks.sql.optimizer.rule.transformation;

import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.ArrayType;
import com.starrocks.type.FloatType;
import com.starrocks.type.Type;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class VectorPlanRewriteUtilsTest {
    private static List<String> parse(String literal, Type elementType) {
        List<String> out = new ArrayList<>();
        VectorPlanRewriteUtils.parseStringAsFloatList(literal, elementType, out);
        return out;
    }

    @Test
    void roundsAccordingToTheCastElementType() throws Exception {
        String text = "[1.0000000596046448, -0.0, 2]";
        Method extract = RewriteToVectorPlanRule.class.getDeclaredMethod(
                "extractValuesFromConstantArray", ScalarOperator.class, List.class);
        extract.setAccessible(true);
        for (Type type : List.of(FloatType.FLOAT, FloatType.DOUBLE)) {
            float expected = type.isDouble() ? 1.0f : Math.nextUp(1.0f);
            var arrayType = new ArrayType(type);
            var literal = new CastOperator(arrayType, ConstantOperator.createVarchar(text));
            List<String> nativeVector = new ArrayList<>();
            // The implicit outer cast must preserve the inner DOUBLE cast's rounding.
            extract.invoke(new RewriteToVectorPlanRule(),
                    new CastOperator(new ArrayType(FloatType.FLOAT), literal), nativeVector);
            assertEquals(List.of(Float.toString(expected), "-0.0", "2.0"), nativeVector);
            assertEquals(List.of(expected, -0.0f, 2.0f),
                    VectorPlanRewriteUtils.extractQueryVectorFloats(literal, arrayType));
        }
    }

    @Test
    void matchesJdkRoundingForLongDecimals() {
        Random random = new Random(20261222L);
        List<String> tokens = new ArrayList<>();
        tokens.add("1.0000000596046448");
        for (int i = 0; i < 4096; i++) {
            tokens.add(String.format(Locale.ROOT, "%.17g", random.nextGaussian() * Math.pow(10, random.nextInt(20) - 10)));
        }
        for (Type type : List.of(FloatType.FLOAT, FloatType.DOUBLE)) {
            List<String> result = parse("[" + String.join(",", tokens) + "]", type);
            assertEquals(tokens.size(), result.size());
            for (int i = 0; i < tokens.size(); i++) {
                float expected = type.isDouble() ? (float) Double.parseDouble(tokens.get(i)) : Float.parseFloat(tokens.get(i));
                assertEquals(Float.floatToRawIntBits(expected),
                        Float.floatToRawIntBits(Float.parseFloat(result.get(i))), tokens.get(i));
            }
        }
    }

    @Test
    void preservesValidationAndLiteralForms() {
        for (Type type : List.of(FloatType.FLOAT, FloatType.DOUBLE)) {
            assertEquals(List.of(), parse(" [ ] ", type));
            assertEquals(List.of("8.0", "1.0", "2.0"), parse("[0x1p3,1.0f,2d]", type));
            for (String invalid : List.of("no-array", "prefix[1]", "[1]suffix", "[1,,2]", "[1, ]", "[oops]",
                    "[NaN]", "[Infinity]", "[3.5e38]", "[-3.5e38]")) {
                assertThrows(SemanticException.class, () -> parse(invalid, type), invalid);
                var arrayType = new ArrayType(type);
                assertNull(VectorPlanRewriteUtils.extractQueryVectorFloats(
                        new CastOperator(arrayType, ConstantOperator.createVarchar(invalid)), arrayType), invalid);
            }
            assertThrows(SemanticException.class, () -> parse(null, type));
        }
    }
}
