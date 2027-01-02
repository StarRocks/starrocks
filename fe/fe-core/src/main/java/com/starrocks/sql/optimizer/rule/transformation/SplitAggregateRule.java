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

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.AggType;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.AggregateDistinctUtils;
import com.starrocks.sql.optimizer.rule.RuleType;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.StatisticsCalculator;
import com.starrocks.type.Type;
import org.apache.commons.collections4.CollectionUtils;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.starrocks.qe.SessionVariableConstants.AggregationStage.AUTO;
import static com.starrocks.qe.SessionVariableConstants.AggregationStage.TWO_STAGE;
import static com.starrocks.sql.optimizer.statistics.StatisticsEstimateCoefficient.LOW_AGGREGATE_EFFECT_COEFFICIENT;
import static com.starrocks.sql.optimizer.statistics.StatisticsEstimateCoefficient.MEDIUM_AGGREGATE_EFFECT_COEFFICIENT;

public abstract class SplitAggregateRule extends TransformationRule {
    protected SplitAggregateRule(RuleType ruleType) {
        super(ruleType, Pattern.create(OperatorType.LOGICAL_AGGR, OperatorType.PATTERN_LEAF));
    }

    /**
     * Prepare both phases from the same resolved aggregate definitions. Splitting preserves DISTINCT;
     * the transformation that supplies deduplicated input must consume it before calling this method.
     */
    protected final AggregationStages prepareAggregationStages(Map<ColumnRefOperator, CallOperator> aggregations) {
        return new AggregationStages(aggregations);
    }

    protected static final class AggregationStages {
        private final Map<ColumnRefOperator, PreparedAggregation> aggregations;

        private AggregationStages(Map<ColumnRefOperator, CallOperator> source) {
            Map<ColumnRefOperator, PreparedAggregation> prepared = new LinkedHashMap<>();
            source.forEach((column, call) -> prepared.put(column, new PreparedAggregation(call)));
            aggregations = Collections.unmodifiableMap(prepared);
        }

        public Map<ColumnRefOperator, CallOperator> updateAggregations() {
            return createAggregations(AggType.LOCAL);
        }

        public Map<ColumnRefOperator, CallOperator> mergeAggregations() {
            return createAggregations(AggType.GLOBAL);
        }

        private Map<ColumnRefOperator, CallOperator> createAggregations(AggType phase) {
            Map<ColumnRefOperator, CallOperator> result = Maps.newHashMap();
            aggregations.forEach((column, prepared) -> {
                CallOperator source = prepared.source;
                List<ScalarOperator> arguments;
                if (phase.isGlobal()) {
                    arguments = Lists.newArrayList(new ColumnRefOperator(column.getId(), prepared.intermediateType,
                            column.getName(), column.isNullable()));
                    appendConstantColumns(arguments, source);
                } else {
                    arguments = source.getChildren();
                }
                CallOperator call = new CallOperator(source.getFnName(),
                        phase.isGlobal() ? prepared.finalType : prepared.intermediateType, arguments,
                        source.getFunction(), source.isDistinct(), !phase.isGlobal() && source.isRemovedDistinct());
                call.setIgnoreNulls(source.getIgnoreNulls());
                result.put(new ColumnRefOperator(column.getId(), column.getType(), column.getName(), column.isNullable()), call);
            });
            return result;
        }
    }

    private static final class PreparedAggregation {
        private final CallOperator source;
        private final Type finalType;
        private final Type intermediateType;

        private PreparedAggregation(CallOperator call) {
            source = (CallOperator) call.clone();
            finalType = call.getType();
            AggregateFunction function = (AggregateFunction) source.getFunction();
            Preconditions.checkNotNull(function);
            intermediateType = function.getIntermediateTypeOrReturnType();
        }
    }

    // For Multi args aggregation functions, if they have const args,
    // We should also pass the const args to merge phase aggregator for performance.
    // For example, for intersect_count(user_id, dt, '20191111'),
    // We should pass '20191111' to update and merge phase aggregator in BE both.
    //
    // The aggregated value (argument 0) is skipped: in the merge phase it is already replaced by
    // the intermediate column, so appending its constant again shifts every following const arg
    // one slot to the right. BE reads these const args positionally -- approx_top_k reads arg 1/2
    // as k/counter_num, histogram reads 1/2/3, group_concat reads 1 as the separator -- so
    //     approx_top_k(cast(1 as tinyint), 3, 10)
    // would otherwise plan as approx_top_k(<intermediate>, 1, 3, 10) and make BE read the TINYINT
    // value column as k, aborting on the type mismatch.
    //
    // window_funnel is the exception: its argument 0 is the window_size PARAMETER, not the
    // aggregated value, and BE reads it back in the merge phase from slot 1 precisely because it
    // is re-appended here (see the layout comment in be/src/exprs/agg/window_funnel.h).
    protected static void appendConstantColumns(List<ScalarOperator> arguments, CallOperator aggregation) {
        List<ScalarOperator> children = aggregation.getChildren();
        boolean isWindowFunnel = FunctionSet.WINDOW_FUNNEL.equalsIgnoreCase(aggregation.getFnName());
        // An update has [window size, timestamp, mode, events]. A merge, which is split again when there is a DISTINCT
        // aggregation without GROUP BY, has [state, window size, mode], and the events too when they are constant. Only
        // the update starts with a constant.
        boolean isWindowFunnelUpdate = isWindowFunnel && children.get(0).isConstant();
        for (int i = isWindowFunnel ? 0 : 1; i < children.size(); i++) {
            // The merge of window_funnel reads [state, window size, mode] by position. Its timestamp argument (1) can be
            // folded into a constant too, and would take the place of the mode.
            if (children.get(i).isConstant() && !(isWindowFunnelUpdate && i == 1)) {
                arguments.add(children.get(i));
            }
        }
    }

    protected Type getIntermediateType(CallOperator aggregation) {
        AggregateFunction af = (AggregateFunction) aggregation.getFunction();
        Preconditions.checkState(af != null);
        return af.getIntermediateType() == null ? af.getReturnType() : af.getIntermediateType();
    }

    protected boolean isSuitableForTwoStageDistinct(ConnectContext connectContext,
                                                    OptExpression input,
                                                    LogicalAggregationOperator operator,
                                                    List<ColumnRefOperator> distinctColumns) {
        if (distinctColumns.isEmpty()) {
            return true;
        }
        int aggMode = connectContext.getSessionVariable().getNewPlannerAggStage();
        for (CallOperator callOperator : operator.getAggregations().values()) {
            if (callOperator.isDistinct() && !canGenerateTwoStageAggregate(callOperator)) {
                return false;
            }
        }

        if (aggMode == TWO_STAGE.ordinal()) {
            return true;
        }

        // 1. Only single node in the cluster
        // 2. With GROUP-BY clause, otherwise the second-stage cannot be parallelized
        // 3. CBO_ENABLE_SINGLE_NODE_PREFER_TWO_STAGE_AGGREGATE is enabled
        if (!Utils.isRunningInUnitTest()
                && aggMode == AUTO.ordinal()
                && Utils.isSingleNodeExecution(connectContext)
                && CollectionUtils.isNotEmpty(operator.getGroupingKeys())
                && connectContext.getSessionVariable().isCboEnableSingleNodePreferTwoStageAggregate()) {
            // for single node's distinct, we prefer two phase agg when partition by column in exchange is not skew.
            // since in such case, there is no scale problem.
            // otherwise prefer four phase agg in isThreeStageMoreEfficient() since it has the best scalability.
            List<ColumnRefOperator> partitionByColumns = operator.getPartitionByColumns();
            Statistics inputStatistics = input.getGroupExpression().inputAt(0).getStatistics();
            List<ColumnStatistic> partitionByColumnStatistics = partitionByColumns
                    .stream()
                    .map(inputStatistics::getColumnStatistic)
                    .collect(Collectors.toList());
            if (partitionByColumnStatistics.stream().anyMatch(ColumnStatistic::isUnknown)) {
                return true;
            }
            double aggOutputRow =
                    StatisticsCalculator.computeGroupByStatistics(partitionByColumns, inputStatistics, Maps.newHashMap());
            // if partition by column's ndv is too small, two phase agg may not scale
            if (aggOutputRow <= LOW_AGGREGATE_EFFECT_COEFFICIENT * 10) {
                return false;
            }
            return true;
        }

        return CollectionUtils.isNotEmpty(operator.getGroupingKeys())
                && aggMode == AUTO.ordinal()
                && isTwoStageMoreEfficient(input, distinctColumns);
    }

    private boolean canGenerateTwoStageAggregate(CallOperator distinctCall) {
        List<ColumnRefOperator> distinctCols = distinctCall.getColumnRefs();
        List<ScalarOperator> children = distinctCall.getChildren();
        // 1. multiple cols distinct is not support two stage aggregate. This also holds for multiple
        //    arguments that read one column, like count(distinct v, NULL): the multi_distinct_* function of
        //    the two stage aggregate reads only the first argument.
        // 2. array type col is not support two stage aggregate
        if (distinctCols.size() > 1 || children.size() > 1 || children.get(0).getType().isComplexType()) {
            return false;
        }

        return AggregateDistinctUtils.canRewriteInTwoPhases(distinctCall);
    }

    private boolean isTwoStageMoreEfficient(OptExpression input, List<ColumnRefOperator> distinctColumns) {
        LogicalAggregationOperator aggOp = input.getOp().cast();
        Statistics inputStatistics = input.getGroupExpression().inputAt(0).getStatistics();
        Collection<ColumnStatistic> inputsColumnStatistics = inputStatistics.getColumnStatistics().values();
        if (inputsColumnStatistics.stream().anyMatch(ColumnStatistic::isUnknown) || !aggOp.hasLimit()) {
            return false;
        }

        double inputRowCount = inputStatistics.getOutputRowCount();
        double aggOutputRow = StatisticsCalculator.computeGroupByStatistics(aggOp.getGroupingKeys(), inputStatistics,
                Maps.newHashMap());

        double distinctOutputRow = StatisticsCalculator.computeGroupByStatistics(distinctColumns, inputStatistics,
                Maps.newHashMap());

        // both group by key and distinct key cannot with high cardinality
        return aggOutputRow * MEDIUM_AGGREGATE_EFFECT_COEFFICIENT < inputRowCount
                && distinctOutputRow * LOW_AGGREGATE_EFFECT_COEFFICIENT < inputRowCount
                && aggOutputRow > aggOp.getLimit();
    }
}
