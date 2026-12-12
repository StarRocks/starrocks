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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.connector.paimon.PaimonAnnQuery;
import com.starrocks.connector.paimon.PaimonGlobalIndexMode;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.SortPhase;
import com.starrocks.sql.optimizer.operator.TopNType;
import com.starrocks.sql.optimizer.operator.logical.LogicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTopNOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.operator.scalar.ArrayOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.RuleType;
import com.starrocks.type.ArrayType;
import com.starrocks.type.FloatType;

import java.util.ArrayList;
import java.util.List;

/** Carries a vector Top-N intent to final scan planning while keeping the original SQL operators. */
public class PaimonAnnTopNRule extends TransformationRule {
    public PaimonAnnTopNRule() {
        super(RuleType.TF_PAIMON_VECTOR_REWRITE_RULE, Pattern.create(OperatorType.LOGICAL_TOPN)
                .addChildren(Pattern.create(OperatorType.LOGICAL_PAIMON_SCAN)));
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {
        PaimonGlobalIndexMode mode = context.getSessionVariable().getPaimonGlobalIndexMode();
        if (mode != PaimonGlobalIndexMode.AUTO && mode != PaimonGlobalIndexMode.DISTRIBUTED) {
            return List.of();
        }
        LogicalTopNOperator topN = input.getOp().cast();
        LogicalPaimonScanOperator scan = input.inputAt(0).getOp().cast();
        if (scan.getAnnQuery() != null || scan.getProjection() == null
                || scan.hasLimit() || topN.getPredicate() != null || topN.getLimit() <= 0 || topN.getOffset() < 0
                || topN.getLimit() > Integer.MAX_VALUE - topN.getOffset() || topN.isSplit()
                || topN.getSortPhase() != SortPhase.FINAL || topN.getTopNType() != TopNType.ROW_NUMBER
                || topN.isPerPipeline() || topN.getOrderByElements().size() != 1
                || topN.getPartitionByColumns() != null && !topN.getPartitionByColumns().isEmpty()) {
            return List.of();
        }
        var ordering = topN.getOrderByElements().get(0);
        ScalarOperator expression = scan.getProjection().getColumnRefMap().get(ordering.getColumnRef());
        if (!(expression instanceof CallOperator score) || score.getChildren().size() != 2) {
            return List.of();
        }
        String metric = switch (score.getFnName()) {
            case FunctionSet.APPROX_L2_DISTANCE -> ordering.isAscending() ? "l2" : null;
            case FunctionSet.APPROX_COSINE_SIMILARITY -> ordering.isAscending() ? null : "cosine";
            case FunctionSet.APPROX_INNER_PRODUCT -> ordering.isAscending() ? null : "inner_product";
            default -> null;
        };
        if (metric == null) {
            return List.of();
        }
        ScalarOperator column = score.getChild(0);
        ScalarOperator literal = score.getChild(1);
        if (!(column instanceof ColumnRefOperator)) {
            column = score.getChild(1);
            literal = score.getChild(0);
        }
        if (!(column instanceof ColumnRefOperator reference)
                || !(reference.getType() instanceof ArrayType array) || !FloatType.FLOAT.equals(array.getItemType())) {
            return List.of();
        }
        Column tableColumn = scan.getColRefToColumnMetaMap().get(reference);
        if (tableColumn == null) {
            return List.of();
        }
        List<Float> vector = extractQueryVector(literal, array);
        if (vector == null || vector.isEmpty() || vector.size() > 4096
                || "cosine".equals(metric) && vector.stream().allMatch(value -> value == 0)) {
            return List.of();
        }
        int k = (int) (topN.getLimit() + topN.getOffset());
        var candidate = new LogicalPaimonScanOperator.Builder().withOperator(scan)
                .setAnnQuery(new PaimonAnnQuery(tableColumn.getName(), metric, vector, k)).build();
        return List.of(OptExpression.create(topN, OptExpression.create(candidate)));
    }

    // Constant expressions may still contain unevaluated calls or casts. Only accept finalized
    // numeric array literals (including analyzer-inserted numeric casts to ARRAY<FLOAT>).
    private static List<Float> extractQueryVector(ScalarOperator literal, ArrayType targetType) {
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
