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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.AggType;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.rewrite.AggregateDistinctUtils;
import com.starrocks.sql.optimizer.rule.RuleType;

import java.util.List;
import java.util.Map;
import java.util.Optional;

public class SplitTwoPhaseAggRule extends SplitAggregateRule {

    private SplitTwoPhaseAggRule() {
        super(RuleType.TF_SPLIT_TWO_PHASE_AGGREGATE);
    }

    private static final SplitTwoPhaseAggRule INSTANCE = new SplitTwoPhaseAggRule();

    public static SplitTwoPhaseAggRule getInstance() {
        return INSTANCE;
    }

    @Override
    public boolean check(final OptExpression input, OptimizerContext context) {
        if (context.getSessionVariable().isMVPlanner()) {
            return false;
        }
        LogicalAggregationOperator agg = (LogicalAggregationOperator) input.getOp();
        if (agg.checkGroupByCountDistinctWithSkewHint()) {
            return false;
        }

        if (!Utils.couldGenerateMultiStageAggregate(input.getLogicalProperty(), input.getOp(), input.inputAt(0).getOp())) {
            return false;
        }

        return agg.getType().isGlobal() && !agg.isSplit() && agg.getDistinctColumnDataSkew() == null;
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {

        LogicalAggregationOperator aggOp = input.getOp().cast();
        Optional<List<ColumnRefOperator>> distinctCols = Utils.extractCommonDistinctCols(aggOp.getAggregations().values());
        if (distinctCols.isEmpty()) {
            throw new StarRocksPlannerException("The query contains multiple distinct agg functions, " +
                    "each can't have multi columns.", ErrorType.USER_ERROR);
        }

        if (!isSuitableForTwoStageDistinct(context.getConnectContext(), input, aggOp, distinctCols.get())) {
            return List.of();
        }

        Map<ColumnRefOperator, CallOperator> newAggMap = Maps.newHashMap(aggOp.getAggregations());

        for (Map.Entry<ColumnRefOperator, CallOperator> entry : aggOp.getAggregations().entrySet()) {
            CallOperator aggregation = entry.getValue();
            if (aggregation.isDistinct()) {
                CallOperator call = AggregateDistinctUtils.rewriteTwoPhaseAggregate(aggregation);
                if (call == null) {
                    return List.of();
                }
                newAggMap.put(entry.getKey(), call);
            }
        }

        AggregationStages stages = prepareAggregationStages(newAggMap);
        long localAggLimit = Operator.DEFAULT_LIMIT;
        boolean isOnlyGroupBy = aggOp.getAggregations().isEmpty();
        // A HAVING predicate stays on the global aggregation, so the first groups a local aggregation emits may all
        // be filtered out there: stopping the local aggregation after LIMIT groups would lose the groups that pass
        if (isOnlyGroupBy && aggOp.getPredicate() == null &&
                aggOp.getLimit() < context.getSessionVariable().cboPushDownDistinctLimit()) {
            localAggLimit = aggOp.getLimit();
        }

        LogicalAggregationOperator local = new LogicalAggregationOperator.Builder().withOperator(aggOp)
                .setType(AggType.LOCAL)
                .setAggregations(stages.updateAggregations())
                .setSplit()
                .setPredicate(null)
                .setLocalLimit(localAggLimit)
                .setLimit(Operator.DEFAULT_LIMIT)
                .setProjection(null)
                .build();
        OptExpression localOptExpression = OptExpression.create(local, input.getInputs());

        LogicalAggregationOperator global = new LogicalAggregationOperator.Builder().withOperator(aggOp)
                .setType(AggType.GLOBAL)
                .setAggregations(stages.mergeAggregations())
                .setSplit()
                .build();
        OptExpression globalOptExpression = OptExpression.create(global, localOptExpression);

        return Lists.newArrayList(globalOptExpression);
    }
}
