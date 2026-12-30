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

package com.starrocks.sql.optimizer.rule.tree.pdagg;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.common.Pair;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.HintNode;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.ExpressionContext;
import com.starrocks.sql.optimizer.JoinHelper;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptExpressionVisitor;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.DistributionCol;
import com.starrocks.sql.optimizer.base.DistributionSpec;
import com.starrocks.sql.optimizer.base.HashDistributionSpec;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalFilterOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalUnionOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CaseWhenOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ReplaceColumnRefRewriter;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.ExpressionStatisticCalculator;
import com.starrocks.sql.optimizer.statistics.MultiColumnCombinedStats;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.StatisticsCalculator;
import com.starrocks.sql.optimizer.statistics.StatisticsEstimateCoefficient;
import com.starrocks.sql.optimizer.task.TaskContext;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static com.starrocks.sql.optimizer.statistics.StatisticsEstimateCoefficient.HIGH_CARDINALITY_PUSH_DOWN_MIN_REDUCTION;
import static com.starrocks.sql.optimizer.statistics.StatisticsEstimateCoefficient.LOWER_AGGREGATE_EFFECT_COEFFICIENT;
import static com.starrocks.sql.optimizer.statistics.StatisticsEstimateCoefficient.MEDIUM_AGGREGATE_EFFECT_COEFFICIENT;
import static com.starrocks.sql.optimizer.statistics.StatisticsEstimateCoefficient.PUSH_DOWN_REFUSAL_MAX_ROWS_MULTIPLIED;
import static com.starrocks.sql.optimizer.statistics.StatisticsEstimateCoefficient.SMALL_BROADCAST_JOIN_MAX_COMBINED_NDV_LIMIT;
import static com.starrocks.sql.optimizer.statistics.StatisticsEstimateCoefficient.SMALL_BROADCAST_JOIN_MAX_NDV_LIMIT;

/*
 * Collect all can be push down aggregate context, to get which aggregation can be
 * pushed down and the push down path.
 *
 * Can't rewrite directly, because we don't know which aggregation needs to be
 * push down before arrive at scan node.
 *
 * And in this phase, the key of AggregateContext's map is origin aggregate column, for
 * mark push down which aggregation, the value will multi-rewrite by path, for check
 * which aggregation needs push down
 */
public class PushDownAggregateCollector extends OptExpressionVisitor<Void, AggregatePushDownContext> {
    private static final Logger LOG = LogManager.getLogger(PushDownAggregateCollector.class);

    private static final int DISABLE_PUSH_DOWN_AGG = -1;
    private static final int PUSH_DOWN_AGG_AUTO = 0;
    private static final int PUSH_DOWN_ALL_AGG = 1;
    private static final int PUSH_DOWN_MEDIUM_CARDINALITY_AGG = 2;
    private static final int PUSH_DOWN_HIGH_CARDINALITY_AGG = 3;

    private static final List<String> WHITE_FNS = ImmutableList.of(FunctionSet.MAX, FunctionSet.MIN,
            FunctionSet.SUM, FunctionSet.HLL_UNION, FunctionSet.BITMAP_UNION, FunctionSet.PERCENTILE_UNION);
    private static final List<String> WHITE_FNS_WITH_COUNT = ImmutableList.<String>builder()
            .addAll(WHITE_FNS).add(FunctionSet.COUNT).build();

    private final TaskContext taskContext;
    private final OptimizerContext optimizerContext;
    private final ColumnRefFactory factory;
    private final SessionVariable sessionVariable;
    // Selected once per collector instance so a single collect() pass can't observe the
    // switch flip mid-walk; the rewriter never needs this list since it only materializes
    // what the collector already decided.
    private final List<String> whiteFns;

    // Used to assign a unique index to each path from root to leaf node.
    // For example, in the following tree structure, the index of A#1, Join#3, Join#5 is 0,
    // the index of B#2 is 1, and the index of C#4 is 2.
    //      Join#5
    //    Join#3   C#4
    // A#1    B#2
    private final MutableInt nextRootToLeafPathIndex;
    // OrigAgg -> Map[PathIndex -> List[AggregatePushDownContext]].
    private final Map<LogicalAggregationOperator, Map<Integer, List<AggregatePushDownContext>>> rewriteContextCandidates =
            Maps.newHashMap();
    private final Map<LogicalAggregationOperator, List<AggregatePushDownContext>> allRewriteContext = Maps.newHashMap();

    public PushDownAggregateCollector(TaskContext taskContext) {
        this(taskContext, new MutableInt());
    }

    private PushDownAggregateCollector(TaskContext taskContext, MutableInt nextRootToLeafPathIndex) {
        this.taskContext = taskContext;
        this.optimizerContext = taskContext.getOptimizerContext();
        this.factory = taskContext.getOptimizerContext().getColumnRefFactory();
        this.sessionVariable = taskContext.getOptimizerContext().getSessionVariable();
        this.nextRootToLeafPathIndex = nextRootToLeafPathIndex;
        this.whiteFns = sessionVariable.isCboPushDownCountAggregate() ? WHITE_FNS_WITH_COUNT : WHITE_FNS;
    }

    private boolean countPushDownEnabled() {
        return sessionVariable.isCboPushDownCountAggregate();
    }

    // count(*) has no args, so plain isConstant() is vacuously true for it (the loop over
    // children never runs); that would wrongly make a lone count(*) look like "all aggregations
    // are constant" and get skipped. Treat it as never-constant here.
    private static boolean isConstantAggregate(CallOperator call) {
        return !call.getArguments().isEmpty() && call.isConstant();
    }

    Map<LogicalAggregationOperator, List<AggregatePushDownContext>> getAllRewriteContext() {
        return allRewriteContext;
    }

    public void collect(OptExpression root) {
        collect(root, new AggregatePushDownContext(nextRootToLeafPathIndex.getAndIncrement()));
    }

    private void collect(OptExpression root, AggregatePushDownContext context) {
        process(root, context);
        selectPushDownTarget();
    }

    @Override
    public Void visit(OptExpression optExpression, AggregatePushDownContext context) {
        // forbidden push down
        for (OptExpression input : optExpression.getInputs()) {
            process(input, AggregatePushDownContext.EMPTY);
        }
        return null;
    }

    private Void processChild(OptExpression optExpression, AggregatePushDownContext context) {
        for (OptExpression input : optExpression.getInputs()) {
            process(input, context);
        }
        return null;
    }

    private void process(OptExpression opt, AggregatePushDownContext context) {
        opt.getOp().accept(this, opt, context);
    }

    private boolean isInvalid(OptExpression optExpression, AggregatePushDownContext context) {
        return context.isEmpty() || optExpression.getOp().hasLimit();
    }

    @Override
    public Void visitLogicalFilter(OptExpression optExpression, AggregatePushDownContext context) {
        if (isInvalid(optExpression, context)) {
            return visit(optExpression, context);
        }

        // add filter columns in groupBys
        LogicalFilterOperator filter = (LogicalFilterOperator) optExpression.getOp();
        filter.getRequiredChildInputColumns().getStream().map(factory::getColumnRef)
                .forEach(v -> context.groupBys.put(v, v));
        return processChild(optExpression, context);
    }

    @Override
    public Void visitLogicalProject(OptExpression optExpression, AggregatePushDownContext context) {
        if (isInvalid(optExpression, context)) {
            return visit(optExpression, context);
        }

        LogicalProjectOperator project = (LogicalProjectOperator) optExpression.getOp();

        if (project.getColumnRefMap().entrySet().stream().allMatch(e -> e.getValue().equals(e.getKey()))) {
            return processChild(optExpression, context);
        }

        ColumnRefSet aggUsedColumns = new ColumnRefSet();
        context.aggregations.values().forEach(v -> aggUsedColumns.union(v.getUsedColumns()));

        // Columns consumed by a non-distinct count(). count() can't be split per case-when/if branch:
        // a NULL branch would make the partial value NULL, while sum(NULL) = NULL but count(...) = 0.
        ColumnRefSet countUsedColumns = new ColumnRefSet();
        context.aggregations.values().stream().filter(PushDownAggregateUtils::isCountAgg)
                .map(CallOperator::getUsedColumns).forEach(countUsedColumns::union);

        Map<ColumnRefOperator, ScalarOperator> columnRefMap = project.getColumnRefMap();
        Map<ColumnRefOperator, ScalarOperator> aggRewriteMap = columnRefMap;

        // handle specials functions case-when/if
        // split to groupBys and mock new aggregations by values, don't need to save
        // origin predicate, we just do check in collect phase
        for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : columnRefMap.entrySet()) {
            ColumnRefOperator key = entry.getKey();
            ScalarOperator value = entry.getValue();

            if (!aggUsedColumns.contains(key) || !(value instanceof CallOperator call)) {
                continue;
            }

            boolean isCaseWhen = call instanceof CaseWhenOperator;
            boolean isIfFn = !isCaseWhen && call.getFunction() != null
                    && FunctionSet.IF.equals(call.getFunction().getFunctionName().getFunction());

            if ((isCaseWhen || isIfFn) && countUsedColumns.contains(key)) {
                // forbidden push down: count(col) where col comes from a case-when/if() output
                return visit(optExpression, context);
            }

            if (isCaseWhen) {
                CaseWhenOperator caseWhen = (CaseWhenOperator) value;
                for (ScalarOperator condition : caseWhen.getAllConditionClause()) {
                    condition.getUsedColumns().getStream().map(factory::getColumnRef)
                            .forEach(v -> context.groupBys.put(v, v));
                }

                List<ScalarOperator> newWhenThen = Lists.newArrayList();
                for (int i = 0; i < caseWhen.getWhenClauseSize(); i++) {
                    if (caseWhen.getThenClause(i).isConstant() && !caseWhen.getThenClause(i).isConstantNull()) {
                        // forbidden push down
                        return visit(optExpression, context);
                    }
                    newWhenThen.add(ConstantOperator.createBoolean(false));
                    newWhenThen.add(caseWhen.getThenClause(i));
                }

                if (caseWhen.hasElse() && caseWhen.getElseClause().isConstant()
                        && !caseWhen.getElseClause().isConstantNull()) {
                    // forbid push down: a non-null constant ELSE cannot be pushed below the join.
                    // PushDownAggregateRewriter.rewriteProject asserts a constant ELSE is NULL, so
                    // letting it through would trip that checkState (IllegalStateException). Mirror
                    // the THEN-clause guard above and the IF path's else-branch check.
                    return visit(optExpression, context);
                }

                // mock just value case when
                CaseWhenOperator newCaseWhen = new CaseWhenOperator(caseWhen.getType(), null,
                        caseWhen.hasElse() ? caseWhen.getElseClause() : null, newWhenThen);

                if (aggRewriteMap == columnRefMap) {
                    aggRewriteMap = Maps.newHashMap(columnRefMap);
                }
                aggRewriteMap.put(key, newCaseWhen);
            } else if (isIfFn) {
                if (call.getChildren().stream().skip(1).anyMatch(c -> c.isConstant() && !c.isConstantNull())) {
                    // forbidden push down
                    return visit(optExpression, context);
                }

                call.getChild(0).getUsedColumns().getStream().map(factory::getColumnRef)
                        .forEach(v -> context.groupBys.put(v, v));

                CallOperator newIf = new CallOperator(call.getFnName(), call.getType(), Lists.newArrayList(call.getArguments()),
                        call.getFunction());
                newIf.setChild(0, ConstantOperator.createBoolean(false));

                if (aggRewriteMap == columnRefMap) {
                    aggRewriteMap = Maps.newHashMap(columnRefMap);
                }
                aggRewriteMap.put(key, newIf);
            }
        }

        ReplaceColumnRefRewriter rewriter = new ReplaceColumnRefRewriter(aggRewriteMap);
        context.aggregations.replaceAll((k, v) -> (CallOperator) rewriter.rewrite(v));
        if (aggRewriteMap != columnRefMap) {
            ReplaceColumnRefRewriter originalRewriter = new ReplaceColumnRefRewriter(columnRefMap);
            context.groupBys.replaceAll((k, v) -> originalRewriter.rewrite(v));
        } else {
            context.groupBys.replaceAll((k, v) -> rewriter.rewrite(v));
        }

        // check has constant aggregate, forbidden
        if (!context.aggregations.isEmpty() &&
                context.aggregations.values().stream().allMatch(PushDownAggregateCollector::isConstantAggregate)) {
            return visit(optExpression, context);
        }

        return processChild(optExpression, context);
    }

    @Override
    public Void visitLogicalAggregate(OptExpression optExpression, AggregatePushDownContext context) {
        LogicalAggregationOperator aggregate = (LogicalAggregationOperator) optExpression.getOp();
        // distinct aggregate can't push down; count(*) can, when the switch is on
        if (aggregate.getAggregations().values().stream()
                .anyMatch(c -> c.isDistinct() || (c.isCountStar() && !countPushDownEnabled()))) {
            return visit(optExpression, context);
        }

        // all constant can't push down
        if (!aggregate.getAggregations().isEmpty() &&
                aggregate.getAggregations().values().stream().allMatch(PushDownAggregateCollector::isConstantAggregate)) {
            return visit(optExpression, context);
        }

        // none group by don't push down
        if (aggregate.getGroupingKeys().isEmpty()) {
            return visit(optExpression, context);
        }

        context = new AggregatePushDownContext(context.rootToLeafPathIndex);
        context.setAggregator(aggregate);
        Statistics inputStatistics = optExpression.inputAt(0).getStatistics();
        ColumnRefSet groupingKeys = new ColumnRefSet(aggregate.getGroupingKeys());
        context.origAggReducedLocally = inputStatistics != null &&
                isReducedLocally(groupingKeys, inputStatistics, true, MEDIUM_AGGREGATE_EFFECT_COEFFICIENT);
        context.origAggReducesSomewhat = inputStatistics != null &&
                isReducedLocally(groupingKeys, inputStatistics, true, HIGH_CARDINALITY_PUSH_DOWN_MIN_REDUCTION);
        return processChild(optExpression, context);
    }

    @Override
    public Void visitLogicalJoin(OptExpression optExpression, AggregatePushDownContext context) {
        if (isInvalid(optExpression, context)) {
            return visit(optExpression, context);
        }
        // constant aggregate can't push down
        if (!context.aggregations.isEmpty() &&
                context.aggregations.values().stream().allMatch(PushDownAggregateCollector::isConstantAggregate)) {
            return visit(optExpression, context);
        }

        boolean isSmallBroadcastJoin = isSmallBroadcastJoin(optExpression);
        if (isSmallBroadcastJoin && !context.pushPaths.isEmpty() && isAllChildrenSP(optExpression)) {
            context.targetPosition = optExpression;
            addCandidateContext(context.origAggregator, context);
        }

        // split aggregate to left/right child
        AggregatePushDownContext leftContext = splitJoinAggregate(optExpression, context, 0, isSmallBroadcastJoin);
        AggregatePushDownContext rightContext = splitJoinAggregate(optExpression, context, 1, false);
        process(optExpression.inputAt(0), leftContext);
        process(optExpression.inputAt(1), rightContext);
        return null;
    }

    /*
     * When aggregation is pushed down to join, it means that the columns on aggregation are from
     * multi-tables, maybe aggregate columns from left table and group by columns from right table.
     * We only push down aggregation to child which one support aggregate columns, because aggregate
     * columns will ignore 1-N join, so there will check:
     *
     * 1. all aggregation related columns must come from one child, and
     *    it can be push down to both sides if columns is empty, like only group by
     * 2. re-compute group by columns
     *  2.1. split the original group by columns
     *  2.2. add join on-predicate and predicate used columns to group by
     *
     * e.g. 1-N case
     * select t0.v1, t1.v1, sum(t0.v2), sum(t1.v2) from t0 join t1 on t0.v1 = t1.v1;
     *
     * t0.v1    t0.v2           t1.v1   t1.v2
     *   1        1      Join     1        1
     *   1        1               1        1
     */
    private AggregatePushDownContext splitJoinAggregate(OptExpression optExpression, AggregatePushDownContext context,
                                                        int child, boolean immediateChildOfSmallBroadcastJoin) {
        LogicalJoinOperator join = (LogicalJoinOperator) optExpression.getOp();
        ColumnRefSet childOutput = optExpression.getChildOutputColumns(child);

        // check aggregations
        ColumnRefSet aggregationsRefs = new ColumnRefSet();
        context.aggregations.values().stream().map(CallOperator::getUsedColumns).forEach(aggregationsRefs::union);
        if (!childOutput.containsAll(aggregationsRefs)) {
            return AggregatePushDownContext.EMPTY;
        }

        // count over a join is N0*N1, unrecoverable from sum(cnt_left) and sum(cnt_right), so it must be
        // pushed to exactly one side. count(*)/count(col) has no aggregationsRefs to source-check above,
        // so without this strip both sides would otherwise accept it.
        Map<ColumnRefOperator, CallOperator> childAggregations = Maps.newHashMap(context.aggregations);
        childAggregations.entrySet().removeIf(
                e -> PushDownAggregateUtils.isCountAgg(e.getValue())
                        && !PushDownAggregateUtils.canPushCountToJoinChild(join.getJoinType(), child));
        if (childAggregations.size() != context.aggregations.size()) {
            // A count was stripped from this side. Pushing only the remaining aggregations is not an option:
            // pushing anything at all collapses this child to one row per group key, and the count left above
            // the join would then count the collapsed rows instead of the real join rows. Refuse entirely.
            return AggregatePushDownContext.EMPTY;
        }

        int rootToLeafPathIndex = child == 0 ? context.rootToLeafPathIndex : nextRootToLeafPathIndex.getAndIncrement();
        AggregatePushDownContext childContext = new AggregatePushDownContext(rootToLeafPathIndex);
        childContext.aggregations.putAll(childAggregations);

        // check group by
        for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : context.groupBys.entrySet()) {
            ColumnRefSet groupByUseColumns = entry.getValue().getUsedColumns();
            if (childOutput.containsAll(groupByUseColumns)) {
                childContext.groupBys.put(entry.getKey(), entry.getValue());
            } else if (childOutput.isIntersect(groupByUseColumns)) {
                // e.g. group by abs(a + b), we can derive group by a
                Map<ColumnRefOperator, ScalarOperator> rewriteMap = groupByUseColumns.getStream()
                        .filter(c -> !childOutput.contains(c)).map(factory::getColumnRef)
                        .collect(Collectors.toMap(k -> k, k -> ConstantOperator.createNull(k.getType())));
                ReplaceColumnRefRewriter rewriter = new ReplaceColumnRefRewriter(rewriteMap);
                childContext.groupBys.put(entry.getKey(), rewriter.rewrite(entry.getValue()));
            }
        }

        if (join.getOnPredicate() != null) {
            join.getOnPredicate().getUsedColumns().getStream().map(factory::getColumnRef)
                    .filter(childOutput::contains)
                    .forEach(c -> childContext.groupBys.put(c, c));
        }

        if (join.getPredicate() != null) {
            join.getPredicate().getUsedColumns().getStream().map(factory::getColumnRef)
                    .filter(childOutput::contains)
                    .forEach(v -> childContext.groupBys.put(v, v));
        }

        childContext.immediateChildOfSmallBroadcastJoin = immediateChildOfSmallBroadcastJoin;
        childContext.origAggregator = context.origAggregator;
        childContext.origAggReducedLocally = context.origAggReducedLocally;
        childContext.belowBroadcastableJoinProbe = child == 0 && canBroadcastBuildSide(optExpression);
        childContext.origAggReducesSomewhat = context.origAggReducesSomewhat;
        childContext.maxRowsMultiplied = childContext.belowBroadcastableJoinProbe ?
                context.maxRowsMultiplied * maxRowsPerProbeRow(optExpression) : Double.POSITIVE_INFINITY;
        childContext.pushPaths.addAll(context.pushPaths);
        childContext.pushPaths.add(child);
        return childContext;
    }

    @Override
    public Void visitLogicalUnion(OptExpression optExpression, AggregatePushDownContext context) {
        if (isInvalid(optExpression, context)) {
            return visit(optExpression, context);
        }

        List<PushDownAggregateCollector> collectors = Lists.newArrayList();
        LogicalUnionOperator union = (LogicalUnionOperator) optExpression.getOp();
        for (int i = 0; i < optExpression.getInputs().size(); i++) {
            List<ColumnRefOperator> childOutput = union.getChildOutputColumns().get(i);
            Map<ColumnRefOperator, ScalarOperator> rewriteMap = Maps.newHashMap();
            Preconditions.checkState(childOutput.size() == union.getOutputColumnRefOp().size());
            for (int k = 0; k < union.getOutputColumnRefOp().size(); k++) {
                rewriteMap.put(union.getOutputColumnRefOp().get(k), childOutput.get(k));
            }

            ReplaceColumnRefRewriter rewriter = new ReplaceColumnRefRewriter(rewriteMap);
            AggregatePushDownContext childContext = new AggregatePushDownContext(nextRootToLeafPathIndex.getAndIncrement());
            childContext.origAggregator = context.origAggregator;
            childContext.origAggReducedLocally = context.origAggReducedLocally;
            // origAggReducesSomewhat stays false: the joins above a union need not treat its children alike, and one refused
            // child stops the push down to all of them.
            childContext.aggregations.putAll(context.aggregations);
            childContext.aggregations.replaceAll((k, v) -> (CallOperator) rewriter.rewrite(v));

            childContext.groupBys.putAll(context.groupBys);
            childContext.groupBys.replaceAll((k, v) -> rewriter.rewrite(v));
            childContext.pushPaths.addAll(context.pushPaths);
            childContext.pushPaths.add(i);

            PushDownAggregateCollector collector = new PushDownAggregateCollector(this.taskContext, nextRootToLeafPathIndex);
            collectors.add(collector);
            collector.collect(optExpression.inputAt(i), childContext);
        }

        // collect push down aggregate context
        List<List<AggregatePushDownContext>> allChildRewriteContext = Lists.newArrayList();
        for (PushDownAggregateCollector childCollector : collectors) {
            if (childCollector.allRewriteContext.containsKey(context.origAggregator)) {
                allChildRewriteContext.add(childCollector.allRewriteContext.get(context.origAggregator));
                childCollector.allRewriteContext.remove(context.origAggregator);
            }
        }

        // merge other rewrite context
        for (PushDownAggregateCollector collector : collectors) {
            Preconditions.checkState(
                    !CollectionUtils.containsAny(allRewriteContext.keySet(), collector.allRewriteContext.keySet()));
            allRewriteContext.putAll(collector.allRewriteContext);
        }

        // none aggregate can push down to union children
        if (allChildRewriteContext.isEmpty() || allChildRewriteContext.size() != collectors.size()) {
            return null;
        }

        Set<ColumnRefOperator> checkGroupBys = new HashSet<>(context.groupBys.keySet());
        Set<ColumnRefOperator> checkAggregations = new HashSet<>(context.aggregations.keySet());

        for (List<AggregatePushDownContext> childContexts : allChildRewriteContext) {
            Set<ColumnRefOperator> cg = new HashSet<>();
            Set<ColumnRefOperator> ca = new HashSet<>();

            childContexts.forEach(c -> {
                cg.addAll(c.groupBys.keySet());
                ca.addAll(c.aggregations.keySet());
            });

            // Must all same, like Agg1, Agg2 split by Union, and Scan1 support Agg1/Agg2, and
            // Scan2 only support Agg1, we must promise to either push down or not push down
            // like:
            //         UNION
            //        /      \
            //     Scan1    Join
            //             /    \
            //         Scan2    Scan3
            if (!cg.containsAll(checkGroupBys) || !ca.containsAll(checkAggregations)) {
                return null;
            }
        }

        List<AggregatePushDownContext> list = allRewriteContext.getOrDefault(context.origAggregator, Lists.newArrayList());
        allChildRewriteContext.forEach(list::addAll);
        allRewriteContext.put(context.origAggregator, list);
        return null;
    }

    @Override
    public Void visitLogicalCTEAnchor(OptExpression optExpression, AggregatePushDownContext context) {
        process(optExpression.inputAt(1), context);
        process(optExpression.inputAt(0), AggregatePushDownContext.EMPTY);
        return null;
    }

    @Override
    public Void visitLogicalTableScan(OptExpression optExpression, AggregatePushDownContext context) {
        if (!isInvalid(optExpression, context)) {
            context.targetPosition = optExpression;
            addCandidateContext(context.origAggregator, context);
        }
        return null;
    }

    private boolean checkStatistics(AggregatePushDownContext context, ColumnRefSet groupBys, Statistics statistics) {
        final int pushDownMode = sessionVariable.getCboPushDownAggregateMode();

        // check force push down flag
        // flag 0: auto. 1: force push down. -1: don't push down. 2: push down medium. 3: push down high
        if (pushDownMode == PUSH_DOWN_ALL_AGG) {
            return true;
        }

        if (pushDownMode == DISABLE_PUSH_DOWN_AGG) {
            return false;
        }

        List<ColumnStatistic> lower = Lists.newArrayList();
        List<ColumnStatistic> medium = Lists.newArrayList();
        List<ColumnStatistic> high = Lists.newArrayList();

        List<ColumnStatistic>[] cards = new List[] {lower, medium, high};

        Set<ColumnRefOperator> columnRefOperators = groupBys.getStream()
                .map(factory::getColumnRef)
                .collect(Collectors.toSet());

        double maxSingleColumnDistinct = 0.0;
        double maxMultiColumnDistinct = 0.0;
        Set<ColumnStatistic> columnStatistics = new HashSet<>();

        Pair<Set<ColumnRefOperator>, MultiColumnCombinedStats> mcStats = statistics.getLargestSubsetMCStats(columnRefOperators);

        if (sessionVariable.isCboPushDownAggWithMultiColumnStats() && mcStats != null && !mcStats.first.isEmpty()) {
            double ndv = Math.max(1, mcStats.second.getNdv());
            ColumnStatistic multiColumnStat = ColumnStatistic.builder().setDistinctValuesCount(ndv).build();
            columnStatistics.add(multiColumnStat);
            maxMultiColumnDistinct = ndv;

            Set<ColumnRefOperator> remainedColumns = new HashSet<>(columnRefOperators);
            remainedColumns.removeAll(mcStats.first);

            for (ColumnRefOperator col : remainedColumns) {
                ColumnStatistic stat = ExpressionStatisticCalculator.calculate(col, statistics);
                columnStatistics.add(stat);
                maxSingleColumnDistinct = Math.max(maxSingleColumnDistinct, stat.getDistinctValuesCount());
            }
        } else {
            for (ColumnRefOperator col : columnRefOperators) {
                ColumnStatistic stat = ExpressionStatisticCalculator.calculate(col, statistics);
                columnStatistics.add(stat);
                maxSingleColumnDistinct = Math.max(maxSingleColumnDistinct, stat.getDistinctValuesCount());
            }
        }

        double outputRowCount = statistics.getOutputRowCount();
        for (ColumnStatistic stat : columnStatistics) {
            cards[groupByCardinality(stat, outputRowCount)].add(stat);
        }

        if (pushDownMode == PUSH_DOWN_AGG_AUTO && context.immediateChildOfSmallBroadcastJoin) {
            if (maxSingleColumnDistinct > SMALL_BROADCAST_JOIN_MAX_NDV_LIMIT) {
                return false;
            }
            if (maxMultiColumnDistinct > SMALL_BROADCAST_JOIN_MAX_COMBINED_NDV_LIMIT ||
                    maxMultiColumnDistinct * LOWER_AGGREGATE_EFFECT_COEFFICIENT >= outputRowCount) {
                return false;
            }
        }

        double lowerCartesian = lower.stream().map(ColumnStatistic::getDistinctValuesCount).reduce((a, b) -> a * b)
                .orElse(Double.MAX_VALUE);

        // pow(row_count/20, a half of lower column size)
        double lowerUpper = Math.max(statistics.getOutputRowCount() / 20, 1);
        lowerUpper = Math.pow(lowerUpper, Math.max(lower.size() / 2, 1));

        String aggStr = context.aggregations.values().stream().map(CallOperator::toString)
                .collect(Collectors.joining(", "));
        String groupStr = groupBys.getStream().map(String::valueOf).collect(Collectors.joining(", "));

        LOG.debug("Push down aggregation[" + aggStr + "]" +
                " group by[" + groupStr + "]," +
                " check statistics rows[" + statistics.getOutputRowCount() +
                "] high[" + high.size() +
                "] mid[" + medium.size() +
                "] low[" + lower.size() +
                "] cartesian[" + lowerCartesian +
                "] upper-cartesian[" + lowerUpper + "], mode[" + pushDownMode + "]");

        // 1. white push down rules
        // 1.1 only one lower/medium cardinality columns
        if (high.isEmpty() && (lower.size() + medium.size()) == 1) {
            return true;
        }

        // 1.2 the cartesian of all lower/count <= 1
        // 1.3 the lower cardinality <= 3 and lowerCartesian < lowerUpper
        // 1.4 follow medium cardinality flag
        if (high.isEmpty() && medium.isEmpty()) {
            if (lowerCartesian <= statistics.getOutputRowCount() || lower.size() <= 2) {
                return true;
            } else if (lower.size() <= 3 && lowerCartesian < lowerUpper) {
                return true;
            } else {
                return pushDownMode >= PUSH_DOWN_MEDIUM_CARDINALITY_AGG;
            }
        }


        // 2.1 high cardinality >= 2
        // 2.2 medium cardinality > 2
        // 2.3 high cardinality = 1 and medium cardinality > 0
        if (high.size() >= 2 || medium.size() > 2 || (high.size() == 1 && !medium.isEmpty())) {
            return false;
        }

        // 3. Extremely low cardinality for lower with at most one medium or high. The groups are at least the NDV of
        // the high column, so rows / that NDV bounds the reduction from above, whatever the correlation of the
        // columns; push only if even that bound reaches HIGH_CARDINALITY_PUSH_DOWN_MIN_REDUCTION. Grouping lineitem
        // by (l_orderkey, l_linenumber) bounds it at 4x (the key is unique, it reduces nothing), while grouping
        // web_sales of one year by (ws_bill_customer_sk, d_date) bounds it at 6.7x and reduces 12x: the NDV product
        // would wrongly call both of them unreduced.
        double lowerCartesianLowerBound =
                statistics.getOutputRowCount() / StatisticsEstimateCoefficient.LOWER_AGGREGATE_EFFECT_COEFFICIENT;
        if (high.size() + medium.size() == 1 && lower.size() <= 2 && lowerCartesian <= lowerCartesianLowerBound
                && (high.isEmpty() || !sessionVariable.isCboPushDownAggregateCheckReduction()
                || high.get(0).getDistinctValuesCount()
                * StatisticsEstimateCoefficient.HIGH_CARDINALITY_PUSH_DOWN_MIN_REDUCTION <=
                statistics.getOutputRowCount())) {
            return true;
        }

        // 4. high cardinality < 2 and lower cardinality < 2
        if (high.size() == 1 && lower.size() <= 2) {
            return pushDownMode >= PUSH_DOWN_HIGH_CARDINALITY_AGG;
        }

        // 5. medium cardinality <= 2
        if (lower.size() <= 2) {
            if (pushDownMode >= PUSH_DOWN_MEDIUM_CARDINALITY_AGG) {
                return true;
            }
            return statistics.getOutputRowCount() >=
                    StatisticsEstimateCoefficient.SMALL_SCALE_ROWS_LIMIT;
        }

        return false;
    }

    // high(2): row_count / cardinality < MEDIUM_AGGREGATE_EFFECT_COEFFICIENT
    // medium(1): row_count / cardinality >= MEDIUM_AGGREGATE_EFFECT_COEFFICIENT and < LOW_AGGREGATE_EFFECT_COEFFICIENT
    // lower(0): row_count / cardinality >= LOW_AGGREGATE_EFFECT_COEFFICIENT
    public static int groupByCardinality(ColumnStatistic statistic, double rowCount) {
        if (statistic.isUnknown()) {
            return 2;
        }

        double distinct = statistic.getDistinctValuesCount();

        if (rowCount == 0 || distinct * StatisticsEstimateCoefficient.MEDIUM_AGGREGATE_EFFECT_COEFFICIENT > rowCount) {
            return 2;
        } else if (distinct * StatisticsEstimateCoefficient.MEDIUM_AGGREGATE_EFFECT_COEFFICIENT <= rowCount &&
                distinct * StatisticsEstimateCoefficient.LOW_AGGREGATE_EFFECT_COEFFICIENT > rowCount) {
            return 1;
        } else if (distinct * StatisticsEstimateCoefficient.LOW_AGGREGATE_EFFECT_COEFFICIENT <= rowCount) {
            return 0;
        }

        return 2;
    }

    // Whether the join can run without moving its probe rows: no hint asks for another distribution, the join type
    // allows broadcasting the build side, and the build side is under the broadcast row limit.
    private boolean canBroadcastBuildSide(OptExpression optExpression) {
        LogicalJoinOperator join = (LogicalJoinOperator) optExpression.getOp();
        String hint = join.getJoinHint();
        if (hint != null && !hint.isEmpty() && !HintNode.HINT_JOIN_BROADCAST.equalsIgnoreCase(hint)) {
            return false;
        }
        JoinOperator type = join.getJoinType();
        if (type.isRightJoin() || type.isFullOuterJoin()) {
            return false;
        }
        Statistics rightStatistics = optExpression.inputAt(1).getStatistics();
        return rightStatistics != null &&
                rightStatistics.getOutputRowCount() <= sessionVariable.getBroadcastRowCountLimit();
    }

    private boolean isSmallBroadcastJoin(OptExpression optExpression) {
        if (!sessionVariable.isCboPushDownAggregateOnBroadcastJoin()) {
            return false;
        }

        Statistics rightStatistics = optExpression.inputAt(1).getStatistics();
        if (rightStatistics == null) {
            return false;
        }
        double rightRows = rightStatistics.getOutputRowCount();
        return rightRows <= sessionVariable.getBroadcastRowCountLimit() &&
                rightRows <= sessionVariable.getCboPushDownAggregateOnBroadcastJoinRowCountLimit();
    }

    /**
     * Whether all the children are scan/project/filter.
     * @return true, if all the children are scan/project/filter.
     */
    private static boolean isAllChildrenSP(OptExpression root) {
        return root.getInputs().stream().allMatch(PushDownAggregateCollector::isAllSP);
    }

    private static boolean isAllSP(OptExpression root) {
        if (root.getOp().getOpType() != OperatorType.LOGICAL_PROJECT &&
                root.getOp().getOpType() != OperatorType.LOGICAL_FILTER &&
                !(root.getOp() instanceof LogicalScanOperator)) {
            return false;
        }
        return root.getInputs().stream().allMatch(PushDownAggregateCollector::isAllSP);
    }

    private void addFinalContext(LogicalAggregationOperator origAggregator, AggregatePushDownContext context) {
        allRewriteContext
                .computeIfAbsent(origAggregator, k -> Lists.newArrayList())
                .add(context);
    }

    private void addCandidateContext(LogicalAggregationOperator origAggregator, AggregatePushDownContext context) {
        rewriteContextCandidates
                .computeIfAbsent(origAggregator, k -> Maps.newHashMap())
                .computeIfAbsent(context.rootToLeafPathIndex, k -> Lists.newArrayList())
                .add(context);
    }

    private void selectPushDownTarget() {
        rewriteContextCandidates.forEach((origAggregator, pathToContexts) -> {
            // Select a proper context for each root-to-leaf path.
            pathToContexts.values().forEach(contexts -> {
                // The order of rewriteContextCandidates.contexts is from top to bottom,
                // and here we choose the first position that can be pushed down from bottom to top.
                boolean scanRefused = false;
                for (int i = contexts.size() - 1; i >= 0; i--) {
                    AggregatePushDownContext context = contexts.get(i);
                    if (canPushDown(context.targetPosition, context, scanRefused)) {
                        addFinalContext(origAggregator, context);
                        break;
                    }
                    scanRefused |= context.moreGroupsThanRows;
                }
            });
        });
    }

    // scanRefused: whether the scan below optExpression was refused with moreGroupsThanRows
    private boolean canPushDown(OptExpression optExpression, AggregatePushDownContext context, boolean scanRefused) {
        // least cross join/union/cte
        if (context.isEmpty() || context.pushPaths.isEmpty()) {
            return false;
        }

        if (context.aggregations.isEmpty() && context.groupBys.isEmpty()) {
            return false;
        }

        // distinct function, not support function can't push down
        if (context.aggregations.values().stream()
                .anyMatch(v -> v.isDistinct() || !whiteFns.contains(v.getFnName()))) {
            return false;
        }

        ColumnRefSet outputColumns = optExpression.getOutputColumns();

        ColumnRefSet allGroupByColumns = new ColumnRefSet();
        context.groupBys.values().forEach(c -> allGroupByColumns.union(c.getUsedColumns()));

        for (int colId : allGroupByColumns.getColumnIds()) {
            ColumnRefOperator colRef = factory.getColumnRef(colId);
            if (colRef.getType() != null && !colRef.getType().canGroupBy()) {
                return false;
            }
        }

        ColumnRefSet allAggregateColumns = new ColumnRefSet();
        context.aggregations.values().forEach(c -> allAggregateColumns.union(c.getUsedColumns()));

        Preconditions.checkState(outputColumns.containsAll(allGroupByColumns));
        Preconditions.checkState(outputColumns.containsAll(allAggregateColumns));

        ExpressionContext expressionContext = new ExpressionContext(optExpression);
        StatisticsCalculator statisticsCalculator = new StatisticsCalculator(expressionContext, factory, optimizerContext);
        statisticsCalculator.estimatorStats();

        if (!checkStatistics(context, allGroupByColumns, expressionContext.getStatistics())) {
            return false;
        }

        // Only for a scan: a join candidate (above a small broadcast join) keeps the distribution of its probe side,
        // which this check cannot see, and it is where a push down lands when the scan below is refused.
        // Only when the plan without the push down need not shuffle the scan rows either: the scan is the probe side
        // of a join that can broadcast its build side. Below a shuffle join the rows move anyway, and a pushed
        // aggregation that saves the join probe is kept. Only in `global` mode: `local`/`auto` may push a local-only
        // aggregation, which shuffles nothing.
        boolean checkReduction = sessionVariable.getCboPushDownAggregateMode() == PUSH_DOWN_AGG_AUTO
                && sessionVariable.isCboPushDownAggregateCheckReduction()
                && "global".equalsIgnoreCase(sessionVariable.getCboPushDownAggregate())
<<<<<<< HEAD
                && optExpression.getOp() instanceof LogicalScanOperator
=======
>>>>>>> ddc60d9b224 ([Enhancement][RB-3330] Do not push an aggregation down when an instance has fewer rows than groups (#75857))
                && context.belowBroadcastableJoinProbe
                && !isGroupedByDistribution(input, allGroupByColumns);
        boolean isScan = input.getOp() instanceof LogicalScanOperator;
        if (checkReduction
                && isScan
                && context.origAggReducedLocally
<<<<<<< HEAD
                && !isGroupedByDistribution(optExpression, allGroupByColumns)
                && !isReducedLocally(allGroupByColumns, expressionContext.getStatistics(), false)) {
=======
                && !isReducedLocally(allGroupByColumns, statistics, false, MEDIUM_AGGREGATE_EFFECT_COEFFICIENT)) {
            return false;
        }

        // This also judges the join candidate that a push down lands on when it refused the scan: it can still group by
        // the columns that do not reduce. That scan is not grouped by its distribution, so neither is the join.
        if (checkReduction
                && (isScan || scanRefused)
                && context.origAggReducesSomewhat
                && context.maxRowsMultiplied <= PUSH_DOWN_REFUSAL_MAX_ROWS_MULTIPLIED
                && hasMoreGroupsThanInstanceRows(allGroupByColumns, statistics)) {
            context.moreGroupsThanRows = true;
>>>>>>> ddc60d9b224 ([Enhancement][RB-3330] Do not push an aggregation down when an instance has fewer rows than groups (#75857))
            return false;
        }

        return true;
    }

    // Whether the rows of one group all live in one tablet, so the pushed aggregation can finish locally.
    private static boolean isGroupedByDistribution(OptExpression optExpression, ColumnRefSet groupBys) {
        if (!(optExpression.getOp() instanceof LogicalOlapScanOperator)) {
            return false;
        }
        LogicalOlapScanOperator scan = (LogicalOlapScanOperator) optExpression.getOp();
        DistributionSpec spec = scan.getDistributionSpec();
        if (!(spec instanceof HashDistributionSpec)) {
            return false;
        }
        List<DistributionCol> columns = ((HashDistributionSpec) spec).getShuffleColumns();
        return !columns.isEmpty() && columns.stream().allMatch(c -> groupBys.contains(c.getColId()));
    }

    /**
     * Whether a two-phase aggregation over these rows still reduces them in its local phase. Each instance only sees
     * rows / instances rows, so the local reduction is bounded by that and not by the whole input.
     * <p>
     * A pushed aggregation that is not grouped by the distribution of its input runs in two phases: a local
     * aggregation per instance, a shuffle, a merge. If its local phase cannot reduce the rows, all of them are
     * shuffled. That is fine when the aggregation above the join could not reduce them locally either (it shuffles
     * the same rows, and the push down saves probing them into the join). It is a regression when the aggregation
     * above the join could: grouping 600M lineitem rows by l_suppkey (1M groups, 25M rows on each of 24 instances)
     * below `lineitem JOIN supplier GROUP BY s_nationkey` shuffles all 600M rows, where the original plan
     * broadcast supplier, moved no lineitem row and reduced to 25 groups locally.
     * <p>
     * Both sides are judged so that a push down is only rejected when it surely hurts. The original aggregation must
     * surely reduce: `certain` takes the product of the NDVs (capped at the rows) as its groups, an upper bound, and
     * unknown statistics answer false. `GROUP BY d_date, c_first_name, c_last_name` has a largest NDV of 5K but many
     * more groups, and does not reduce locally. The pushed aggregation must surely not reduce: the largest NDV, a
     * lower bound, and unknown statistics answer true. It must also have more groups than
     * SMALL_BROADCAST_JOIN_MAX_NDV_LIMIT: a small hash table keeps the streaming pre-aggregation reducing even when
     * the rows are not MEDIUM_AGGREGATE_EFFECT_COEFFICIENT times its groups, while 1M groups made it pass all 600M
     * rows through, though on paper 25M rows per instance held only 1M groups.
     */
    private boolean isReducedLocally(ColumnRefSet groupBys, Statistics statistics, boolean certain, double minReduction) {
        if (ConnectContext.get() == null || groupBys.isEmpty()) {
            return !certain;
        }
<<<<<<< HEAD
        int execNodes = connectContext.getAliveBackendNumber() +
                connectContext.getGlobalStateMgr().getNodeMgr().getClusterInfo().getAliveComputeNodeNumber();
        int instances = Math.max(1, execNodes) *
                Math.max(1, sessionVariable.getDegreeOfParallelism(connectContext.getCurrentWarehouseId()));
=======
>>>>>>> ddc60d9b224 ([Enhancement][RB-3330] Do not push an aggregation down when an instance has fewer rows than groups (#75857))
        double rows = statistics.getOutputRowCount();

        double groups = 1;
        for (int colId : groupBys.getColumnIds()) {
            ColumnStatistic stat = ExpressionStatisticCalculator.calculate(factory.getColumnRef(colId), statistics);
            if (stat.isUnknown()) {
                return !certain;
            }
            double ndv = Math.max(1, stat.getDistinctValuesCount());
            groups = certain ? Math.min(rows, groups * ndv) : Math.max(groups, ndv);
        }
        boolean reducedPerRows = groups * minReduction <= rowsPerInstance(statistics);
        return certain ? reducedPerRows : reducedPerRows || groups <= SMALL_BROADCAST_JOIN_MAX_NDV_LIMIT;
    }

    /**
     * Whether the local phase of a pushed aggregation has more groups than rows, so it cannot reduce them at all. The
     * largest NDV, which isReducedLocally uses, misses this for independent columns: store_sales of TPC-DS 10T by
     * (ss_item_sk, ss_sold_date_sk) has 400K items, but an estimate of 400M groups for the 172M rows of each of 160
     * instances. This is worse than what isReducedLocally refuses, so the original aggregation need not reduce as much.
     * <p>
     * The estimate is only used when the rows can fill all combinations of the columns. By (ss_customer_sk,
     * ss_sold_date_sk) they cannot: the columns are correlated, a customer buys about 12 items on one day. Without
     * multi-column statistics it can still take correlated columns as independent and refuse a push down that reduces.
     * That is cheap only while the plan without the push down neither shuffles nor multiplies the rows, see
     * AggregatePushDownContext.maxRowsMultiplied.
     */
    private boolean hasMoreGroupsThanInstanceRows(ColumnRefSet groupBys, Statistics statistics) {
        double ndvProduct = 1;
        for (int colId : groupBys.getColumnIds()) {
            ColumnStatistic stat = ExpressionStatisticCalculator.calculate(factory.getColumnRef(colId), statistics);
            if (stat.isUnknown()) {
                return false;
            }
            ndvProduct *= Math.max(1, stat.getDistinctValuesCount());
        }
        if (ndvProduct > statistics.getOutputRowCount()) {
            return false;
        }
        List<ColumnRefOperator> columns = groupBys.getStream().map(factory::getColumnRef).collect(Collectors.toList());
        double groups = StatisticsCalculator.computeGroupByStatistics(columns, statistics, Maps.newHashMap());
        return groups > SMALL_BROADCAST_JOIN_MAX_NDV_LIMIT && groups > rowsPerInstance(statistics);
    }

    // How many rows the join returns for a row of its probe side: the average rows per key of the build side. Other join
    // conditions only lower it. Infinity if the statistics cannot tell.
    private static double maxRowsPerProbeRow(OptExpression join) {
        if (((LogicalJoinOperator) join.getOp()).getJoinType().isSemiAntiJoin()) {
            return 1;
        }
        // The filter of a scan caps the NDV at the rows it keeps, which hides that a key has many rows. So look at the keys
        // before the filter too. A join below can repeat a key as well, so only a plain scan can tell.
        OptExpression build = join.inputAt(1);
        while (build.getOp() instanceof LogicalProjectOperator || build.getOp() instanceof LogicalFilterOperator) {
            build = build.inputAt(0);
        }
        Statistics statistics = build.getStatistics();
        List<BinaryPredicateOperator> equalPredicates = JoinHelper.separateEqualPredicatesFromOthers(join).first;
        if (!(build.getOp() instanceof LogicalScanOperator) || statistics == null || equalPredicates.isEmpty()) {
            return Double.POSITIVE_INFINITY;
        }
        // The keys may be correlated. Without multi-column statistics only the largest NDV is a certain lower bound.
        Set<ScalarOperator> keys = equalPredicates.stream().map(p -> p.getChild(1)).collect(Collectors.toSet());
        MultiColumnCombinedStats combinedStats = statistics.getMultiColumnCombinedStats().get(keys);
        double keyNdv = combinedStats == null ? 1 : combinedStats.getNdv();
        double filteredKeyNdv = keyNdv;
        for (BinaryPredicateOperator predicate : equalPredicates) {
            ColumnStatistic stat = statistics.getColumnStatisticsBeforePredicate().get(predicate.getChild(1));
            // the NDV leaves out the NULLs, which <=> matches
            if (stat == null || stat.isUnknown() ||
                    predicate.getBinaryType() == BinaryType.EQ_FOR_NULL && stat.getNullsFraction() > 0) {
                return Double.POSITIVE_INFINITY;
            }
            keyNdv = Math.max(keyNdv, stat.getDistinctValuesCount());
            filteredKeyNdv = Math.max(filteredKeyNdv, statistics.getColumnStatistics()
                    .getOrDefault((ColumnRefOperator) predicate.getChild(1), stat).getDistinctValuesCount());
        }
        return Math.max(1, Math.max(statistics.getOutputRowCountBeforePredicate() / keyNdv,
                statistics.getOutputRowCount() / filteredKeyNdv));
    }

    private double rowsPerInstance(Statistics statistics) {
        ConnectContext connectContext = ConnectContext.get();
        int execNodes = connectContext.isUseWarehouseExecNodes() ? connectContext.getQueryExecNodeNumber() :
                connectContext.getAliveBackendNumber() +
                        connectContext.getGlobalStateMgr().getNodeMgr().getClusterInfo().getAliveComputeNodeNumber();
        int instances = Math.max(1, execNodes) *
                Math.max(1, sessionVariable.getDegreeOfParallelism(connectContext.getCurrentWarehouseId()));
        return statistics.getOutputRowCount() / instances;
    }

}
