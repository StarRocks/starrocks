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

import com.fasterxml.jackson.core.io.NumberInput;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.common.VectorIndexParams;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.optimizer.operator.scalar.ArrayOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.ArrayType;
import com.starrocks.type.FloatType;
import com.starrocks.type.Type;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Shared vector Top-N pattern helpers across native and connector vector plan rewrite rules.
 */
public final class VectorPlanRewriteUtils {
    private VectorPlanRewriteUtils() {
    }

    public static VectorIndexParams.MetricsType resolveMetricType(String fnName, boolean isAscending) {
        if (fnName == null) {
            return null;
        }
        return switch (fnName.toLowerCase(Locale.ROOT)) {
            case FunctionSet.APPROX_L2_DISTANCE ->
                    isAscending ? VectorIndexParams.MetricsType.L2_DISTANCE : null;
            case FunctionSet.APPROX_COSINE_SIMILARITY ->
                    isAscending ? null : VectorIndexParams.MetricsType.COSINE_SIMILARITY;
            case FunctionSet.APPROX_INNER_PRODUCT ->
                    isAscending ? null : VectorIndexParams.MetricsType.INNER_PRODUCT;
            default -> null;
        };
    }

    public static ScalarOperator unwrapFloatingPointCast(ScalarOperator operator) {
        ScalarOperator current = operator;
        while (current instanceof CastOperator cast && cast.getType().isFloatingPointType()) {
            current = cast.getChild(0);
        }
        return current;
    }

    /**
     * True iff {@code op} is {@code CastOperator(ConstantOperator(VARCHAR/CHAR, "[..]"), ARRAY<FLOAT|DOUBLE>)}.
     * Prepared statements send vector bind parameters in this form via {@code CAST(? AS ARRAY<FLOAT>)}.
     */
    public static boolean isCastStringToArrayFloat(ScalarOperator op) {
        if (!(op instanceof CastOperator) || !op.getType().isArrayType()) {
            return false;
        }
        ArrayType arrayType = (ArrayType) op.getType();
        if (!arrayType.getItemType().isFloatingPointType()) {
            return false;
        }
        if (op.getChildren().size() != 1) {
            return false;
        }
        ScalarOperator child = op.getChild(0);
        return child instanceof ConstantOperator constant
                && !constant.isNull()
                && child.getType() != null
                && child.getType().isStringType();
    }

    /**
     * Parse vector elements as the BE casts them: straight to float for ARRAY<FLOAT>, or through
     * double for ARRAY<DOUBLE>. Append float32 decimal strings for the native vector plan.
     */
    public static void parseStringAsFloatList(String literal, Type elementType, List<String> out) {
        if (literal == null) {
            throw new SemanticException("Vector array literal cannot be null");
        }
        String trimmed = literal.trim();
        int open = trimmed.indexOf('[');
        int close = trimmed.lastIndexOf(']');
        if (open < 0 || close <= open || open != 0 || close != trimmed.length() - 1) {
            throw new SemanticException("Vector array literal must be enclosed in [..]: " + literal);
        }
        String body = trimmed.substring(open + 1, close);
        int n = body.length();
        int i = 0;
        boolean expectAnother = false;
        while (i < n) {
            while (i < n && Character.isWhitespace(body.charAt(i))) {
                i++;
            }
            if (i >= n) {
                break;
            }
            int tokStart = i;
            while (i < n && body.charAt(i) != ',') {
                i++;
            }
            String tok = body.substring(tokStart, i).trim();
            if (tok.isEmpty()) {
                throw new SemanticException("Empty element in vector array literal: " + literal);
            }
            float parsed;
            try {
                // Avoid the JDK parser's BigInteger slow path for long client decimal literals.
                parsed = elementType.isDouble()
                        ? (float) NumberInput.parseDouble(tok, true) : NumberInput.parseFloat(tok, true);
            } catch (NumberFormatException e) {
                throw new SemanticException("Invalid float in vector array literal: '" + tok + "'");
            }
            // BE cast_expr rejects NaN/Inf when casting string to float; mirror that here so
            // `CAST(? AS ARRAY<FLOAT>)` has identical semantics regardless of whether the
            // rewrite rule fires (cf. be/src/exprs/cast_expr.cpp string -> float).
            if (!Float.isFinite(parsed)) {
                throw new SemanticException("Non-finite float in vector array literal: '" + tok + "'");
            }
            out.add(Float.toString(parsed));
            if (i < n && body.charAt(i) == ',') {
                i++;
                expectAnother = true;
            } else {
                expectAnother = false;
            }
        }
        if (expectAnother) {
            throw new SemanticException("Trailing comma in vector array literal: " + literal);
        }
    }

    /**
     * Extract finite float32 query vector elements from finalized array literals, analyzer-inserted
     * numeric array casts, or prepared-statement {@code CAST('[...]' AS ARRAY<FLOAT>)} string casts.
     * Returns {@code null} when the expression cannot be statically extracted as finite float32 values.
     */
    public static List<Float> extractQueryVectorFloats(ScalarOperator literal, ArrayType targetType) {
        if (targetType.equals(literal.getType()) && isCastStringToArrayFloat(literal)) {
            ConstantOperator stringConst = (ConstantOperator) literal.getChild(0);
            List<String> tokens = new ArrayList<>();
            try {
                parseStringAsFloatList(String.valueOf(stringConst.getValue()), targetType.getItemType(), tokens);
            } catch (SemanticException e) {
                return null;
            }
            if (tokens.isEmpty()) {
                return null;
            }
            List<Float> vector = new ArrayList<>(tokens.size());
            for (String token : tokens) {
                vector.add(Float.parseFloat(token));
            }
            return vector;
        }

        ArrayOperator values;
        if (literal instanceof ArrayOperator array && targetType.equals(array.getType())) {
            values = array;
        } else if (literal instanceof CastOperator cast && targetType.equals(cast.getType())
                && cast.getChild(0) instanceof ArrayOperator array
                && array.getType() instanceof ArrayType arrayType
                && arrayType.getItemType().isNumericType()) {
            values = array;
        } else {
            return null;
        }
        List<Float> vector = new ArrayList<>(values.getChildren().size());
        for (ScalarOperator element : values.getChildren()) {
            Float value = extractFiniteFloat(element);
            if (value == null) {
                return null;
            }
            vector.add(value);
        }
        return vector;
    }

    private static Float extractFiniteFloat(ScalarOperator element) {
        ConstantOperator constant;
        if (element instanceof ConstantOperator literal) {
            constant = literal;
        } else if (element instanceof CastOperator cast && cast.getType().isNumericType()
                && cast.getChild(0) instanceof ConstantOperator inner && !inner.isNull()
                && inner.getType().isNumericType()) {
            if (FloatType.FLOAT.equals(cast.getType())) {
                constant = inner;
            } else {
                constant = inner.castTo(cast.getType()).orElse(null);
                if (constant == null) {
                    return null;
                }
            }
        } else {
            return null;
        }
        if (constant.isNull() || !constant.getType().isNumericType()) {
            return null;
        }
        double number = switch (constant.getType().getPrimitiveType()) {
            case TINYINT -> constant.getTinyInt();
            case SMALLINT -> constant.getSmallint();
            case INT -> constant.getInt();
            case BIGINT -> constant.getBigint();
            case LARGEINT -> constant.getLargeInt().doubleValue();
            case FLOAT -> constant.getFloat();
            case DOUBLE -> constant.getDouble();
            case DECIMALV2, DECIMAL32, DECIMAL64, DECIMAL128, DECIMAL256 -> constant.getDecimal().doubleValue();
            default -> Double.NaN;
        };
        if (!Double.isFinite(number) || Math.abs(number) > Float.MAX_VALUE) {
            return null;
        }
        float result = (float) number;
        return Float.isFinite(result) ? result : null;
    }
}
