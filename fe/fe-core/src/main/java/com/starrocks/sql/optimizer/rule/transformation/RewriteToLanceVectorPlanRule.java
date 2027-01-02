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
import com.starrocks.catalog.LanceTable;
import com.starrocks.common.VectorIndexParams;
import com.starrocks.connector.lance.LanceAnnQuery;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.SortPhase;
import com.starrocks.sql.optimizer.operator.TopNType;
import com.starrocks.sql.optimizer.operator.logical.LogicalLanceScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTopNOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.RuleType;
import com.starrocks.type.ArrayType;
import com.starrocks.type.FloatType;

import java.util.List;

/** Push only candidate generation into Lance. The original score, global Top-N and offset remain in SQL. */
public class RewriteToLanceVectorPlanRule extends TransformationRule {
    public RewriteToLanceVectorPlanRule() {
        super(RuleType.TF_LANCE_VECTOR_REWRITE_RULE, Pattern.create(OperatorType.LOGICAL_TOPN)
                .addChildren(Pattern.create(OperatorType.LOGICAL_LANCE_SCAN)));
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {
        LogicalTopNOperator topN = input.getOp().cast();
        LogicalLanceScanOperator scan = input.inputAt(0).getOp().cast();
        // A filter after per-segment truncation can discard rows that should have been in the top K.
        if (scan.getAnnQuery() != null || scan.getProjection() == null || scan.hasLimit() || scan.getPredicate() != null
                || topN.getPredicate() != null || topN.getLimit() <= 0 || topN.getOffset() < 0
                || topN.getLimit() > Integer.MAX_VALUE - topN.getOffset() || topN.isSplit()
                || topN.getSortPhase() != SortPhase.FINAL || topN.getTopNType() != TopNType.ROW_NUMBER
                || topN.isPerPipeline() || topN.getOrderByElements().size() != 1
                || topN.getPartitionByColumns() != null && !topN.getPartitionByColumns().isEmpty()) {
            return List.of();
        }
        var order = topN.getOrderByElements().get(0);
        ScalarOperator expr = VectorPlanRewriteUtils.unwrapFloatingPointCast(
                scan.getProjection().getColumnRefMap().get(order.getColumnRef()));
        if (!(expr instanceof CallOperator score) || score.getChildren().size() != 2) {
            return List.of();
        }
        var metric = VectorPlanRewriteUtils.resolveMetricType(score.getFnName(), order.isAscending());
        if (metric == null) {
            return List.of();
        }
        int field = score.getChild(0) instanceof ColumnRefOperator ? 0 : 1;
        if (!(score.getChild(field) instanceof ColumnRefOperator ref)
                || !(ref.getType() instanceof ArrayType array) || !FloatType.FLOAT.equals(array.getItemType())) {
            return List.of();
        }
        Column column = scan.getColRefToColumnMetaMap().get(ref);
        if (column == null || column.isAllowNull()) {
            return List.of();
        }
        List<Float> values = VectorPlanRewriteUtils.extractQueryVectorFloats(score.getChild(1 - field), array);
        if (values == null || values.isEmpty() || values.size() > 4096
                || metric == VectorIndexParams.MetricsType.COSINE_SIMILARITY && values.stream().allMatch(v -> v == 0)) {
            return List.of();
        }
        String distance = switch (metric) {
            case L2_DISTANCE -> "L2";
            case COSINE_SIMILARITY -> "COSINE";
            case INNER_PRODUCT -> "DOT";
        };
        var options = scan.getSearchOptions();
        int rows = (int) (topN.getLimit() + topN.getOffset());
        int candidates = options == null ? rows : Math.max(rows, options.candidateK());
        LanceAnnQuery query = LanceAnnQuery.select((LanceTable) scan.getTable(), column.getName(), distance,
                values, candidates, options == null ? 0 : options.nprobes(), options == null ? 0 : options.refineFactor());
        if (query == null) {
            return List.of();
        }
        var rewritten = new LogicalLanceScanOperator.Builder().withOperator(scan).setAnnQuery(query).build();
        return List.of(OptExpression.create(topN, OptExpression.create(rewritten)));
    }
}
