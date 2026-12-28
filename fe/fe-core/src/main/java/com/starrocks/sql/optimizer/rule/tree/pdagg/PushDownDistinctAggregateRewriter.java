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
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.analyzer.DecimalV3FunctionAnalyzer;
import com.starrocks.sql.ast.expression.AnalyticWindow;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptExpressionVisitor;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.AggType;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalFilterOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalWindowOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ReplaceColumnRefRewriter;
import com.starrocks.sql.optimizer.task.TaskContext;
import com.starrocks.type.Type;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

// Push Distinct Agg down below WindowOperators, for an example:
// Q1: select distinct a, b, c, sum(d) over(partition by a, b order by c) from t;
// Q2: select distinct a, b, c, sum(d) over(partition by a, b order by c) from (
//      select a,b,c,sum(d) as d from t group by a,b,c) t
// Q1 is equivalent to Q2, however Q2 is far more efficient than Q1 when a, b and c columns are
// low-cardinality and there are many duplicates of (a,b,c) in table t, since group-by aggregation
// below WindowOperators reduces the number of rows processed by WindowOperators drastically.
// This Rewriter is used to transform Q1 into Q2
public class PushDownDistinctAggregateRewriter {
    private final TaskContext taskContext;
    private final OptimizerContext optimizerContext;
    private final ColumnRefFactory factory;
    private final SessionVariable sessionVariable;

    private boolean hasRewrite;

    private static final Set<String> SUPPORT_WINDOW_FUNC = ImmutableSet.of(FunctionSet.SUM);

    public PushDownDistinctAggregateRewriter(TaskContext taskContext) {
        this.taskContext = taskContext;
        optimizerContext = taskContext.getOptimizerContext();
        factory = taskContext.getOptimizerContext().getColumnRefFactory();
        sessionVariable = taskContext.getOptimizerContext().getSessionVariable();
    }

    public OptExpression rewrite(OptExpression tree) {
        Optional<OptExpression> res = process(tree, AggregatePushDownContext.EMPTY).getOp();
        return res.orElse(tree);
    }

    public boolean hasRewrite() {
        return hasRewrite;
    }

    private class PreVisitor extends OptExpressionVisitor<AggregatePushDownContext, AggregatePushDownContext> {
        // Default visit method short-circuit top-down visiting
        @Override
        public AggregatePushDownContext visit(OptExpression optExpression, AggregatePushDownContext context) {
            optExpression.getInputs().replaceAll(
                    input -> process(input, AggregatePushDownContext.EMPTY).getOp().orElse(input));
            return AggregatePushDownContext.EMPTY;
        }

        private boolean canNotPushDown(OptExpression optExpression, AggregatePushDownContext context) {
            return context.isEmpty() || optExpression.getOp().hasLimit();
        }

        @Override
        public AggregatePushDownContext visitLogicalAggregate(OptExpression optExpression,
                                                              AggregatePushDownContext context) {
            LogicalAggregationOperator aggOp = optExpression.getOp().cast();
            // distinct/count* aggregate can't push down
            if (aggOp.getAggregations().values().stream().anyMatch(c -> c.isDistinct() || c.isCountStar())) {
                return visit(optExpression, context);
            }

            // all constant can't push down
            if (!aggOp.getAggregations().isEmpty() &&
                    aggOp.getAggregations().values().stream().allMatch(ScalarOperator::isConstant)) {
                return visit(optExpression, context);
            }

            // no-group-by don't push down
            if (aggOp.getGroupingKeys().isEmpty()) {
                return visit(optExpression, context);
            }

            context = new AggregatePushDownContext();
            context.setAggregator(aggOp);
            return context;
        }

        private boolean canPushDownAgg(LogicalWindowOperator windowOp) {
            //TODO(by satanson): support AVG and COUNT in future
            AnalyticWindow window = windowOp.getAnalyticWindow();

            return (window == null || window.getType().equals(AnalyticWindow.Type.RANGE))
                    && windowOp.getWindowCall().values().stream().allMatch(call -> isSupportedWindowCall(call));
        }

        private boolean isSupportedWindowCall(CallOperator windowCall) {
            if (windowCall.isDistinct()) {
                return false;
            }

            if (!SUPPORT_WINDOW_FUNC.contains(windowCall.getFnName())) {
                return false;
            }

            if (!windowCall.getChild(0).isColumnRef()) {
                return false;
            }
            return true;
        }

        @Override
        public AggregatePushDownContext visitLogicalWindow(OptExpression optExpression,
                                                           AggregatePushDownContext context) {
            if (canNotPushDown(optExpression, context)) {
                return visit(optExpression, context);
            }
            LogicalWindowOperator windowOp = optExpression.getOp().cast();
            // only support distinct aggregation push down window
            if (!context.origAggregator.getAggregations().isEmpty() || !canPushDownAgg(windowOp)) {
                return visit(optExpression, context);
            }
            // A window function above that aggregates the result of a window function computed here cannot be
            // pre-aggregated below this operator: its argument does not exist there yet.
            boolean aggregatesWindowResult = context.aggregations.values().stream()
                    .anyMatch(call -> windowOp.getWindowCall().keySet().stream().anyMatch(call.getUsedColumns()::contains));
            if (aggregatesWindowResult) {
                return visit(optExpression, context);
            }

            List<ColumnRefOperator> additionalGroupBys = Lists.newArrayList();
            windowOp.getPartitionExpressions().stream()
                    .flatMap(e -> e.getUsedColumns().getStream().map(factory::getColumnRef)).forEach(
                            additionalGroupBys::add);

            windowOp.getWindowCall().keySet().forEach(context.groupBys::remove);
            windowOp.getOrderByElements().forEach(o -> additionalGroupBys.add(o.getColumnRef()));
            additionalGroupBys.forEach(c -> context.groupBys.put(c, c));
            context.aggregations.putAll(windowOp.getWindowCall());
            context.hasWindow = true;
            return context;
        }

        @Override
        public AggregatePushDownContext visitLogicalProject(OptExpression optExpression,
                                                            AggregatePushDownContext context) {
            if (canNotPushDown(optExpression, context)) {
                return visit(optExpression, context);
            }

            LogicalProjectOperator projectOp = optExpression.getOp().cast();

            if (projectOp.getColumnRefMap().entrySet().stream().allMatch(e -> e.getValue().equals(e.getKey()))) {
                return context;
            }

            // rewrite
            ReplaceColumnRefRewriter rewriter = new ReplaceColumnRefRewriter(projectOp.getColumnRefMap());
            List<ScalarOperator> groupByExprs =
                    context.groupBys.values().stream().map(rewriter::rewrite).collect(Collectors.toList());
            // The pushed-down aggregation groups by the columns a key is computed from, which is only right if equal
            // columns give an equal key. rand() or uuid() gives every row a key of its own, so grouping would lose rows.
            if (groupByExprs.stream().anyMatch(Utils::hasNonDeterministicFunc)) {
                return visit(optExpression, context);
            }
            context.aggregations.replaceAll((k, v) -> (CallOperator) rewriter.rewrite(v));
            Set<ColumnRefOperator> groupByUsedCols = groupByExprs.stream()
                    .flatMap(v -> v.getColumnRefs().stream()).collect(Collectors.toSet());
            context.groupBys.clear();
            groupByUsedCols.forEach(col -> context.groupBys.put(col, col));

            if (projectOp.getColumnRefMap().values().stream().allMatch(ScalarOperator::isColumnRef)) {
                return context;
            }

            if (!context.aggregations.isEmpty() &&
                    !context.aggregations.values().stream().allMatch(c -> c.getChildren().stream().allMatch(
                            ScalarOperator::isColumnRef))) {
                return visit(optExpression, context);
            }
            return context;
        }

        @Override
        public AggregatePushDownContext visitLogicalFilter(OptExpression optExpression,
                                                           AggregatePushDownContext context) {
            if (canNotPushDown(optExpression, context)) {
                return visit(optExpression, context);
            }

            // add filter columns in groupBys, LogicalFilterOperator would not appear in distinct-agg + window
            // plan. In other agg push down scenarios, it may appear. When a AggregateOperator is pushed down below
            // LogicalFilterOperator, the predicates in latter will referenced the columns produced by the former.
            LogicalFilterOperator filter = optExpression.getOp().cast();
            filter.getRequiredChildInputColumns().getStream().map(factory::getColumnRef)
                    .forEach(v -> context.groupBys.put(v, v));
            return context;
        }

        @Override
        public AggregatePushDownContext visitLogicalTableScan(OptExpression optExpression,
                                                              AggregatePushDownContext context) {
            if (canNotPushDown(optExpression, context) || !context.hasWindow) {
                return visit(optExpression, context);
            }
            return context;
        }
    }

    // PostVisitor is used to rewrite the current node, the visit function must satisfy:
    // 1. return RewriteInfo.NOT_REWRITE to short-circuit the later bottom-up rewrite operation.
    // 2. put new-created OptExpression into RewriteInfo by invoke RewriteInfo.setOp if the new
    // OptExpression is created.
    // 3. return input RewriteInfo as return value if you want to rewrite upper nodes.
    private class PostVisitor extends OptExpressionVisitor<AggRewriteInfo, AggRewriteInfo> {

        // Default visit method do nothing but just pass the RewriteInfo to its parent
        @Override
        public AggRewriteInfo visit(OptExpression optExpression, AggRewriteInfo rewriteInfo) {
            if (rewriteInfo != AggRewriteInfo.NOT_REWRITE) {
                rewriteInfo.setOp(optExpression);
            }
            return rewriteInfo;
        }

        private CallOperator genAggregation(CallOperator origin) {
            ScalarOperator arg = origin.getChild(0);
            Function fn = ExprUtils.getBuiltinFunction(origin.getFunction().getFunctionName().getFunction(),
                    new Type[] {arg.getType()}, Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);

            Preconditions.checkState(fn instanceof AggregateFunction);
            if (arg.getType().isDecimalOfAnyVersion()) {
                fn = DecimalV3FunctionAnalyzer.rectifyAggregationFunction((AggregateFunction) fn, arg.getType(),
                        origin.getType());
            }

            return new CallOperator(fn.getFunctionName().getFunction(), fn.getReturnType(),
                    Lists.newArrayList(arg.clone()), fn);
        }

        @Override
        public AggRewriteInfo visitLogicalTableScan(OptExpression optExpression, AggRewriteInfo rewriteInfo) {
            AggregatePushDownContext ctx = rewriteInfo.getCtx();
            if (ctx.groupBys.isEmpty() || ctx.aggregations.isEmpty()) {
                return AggRewriteInfo.NOT_REWRITE;
            }
            List<ColumnRefOperator> groupBys = pushDownGroupBys(ctx);

            LogicalScanOperator scanOp = optExpression.getOp().cast();
            ColumnRefSet scanOutputColRefSet = new ColumnRefSet(scanOp.getOutputColumns());
            Map<CallOperator, ColumnRefOperator> uniqueAggregations = Maps.newHashMap();
            Map<ColumnRefOperator, ScalarOperator> remapping = Maps.newHashMap();
            Preconditions.checkArgument(scanOutputColRefSet.containsAll(new ColumnRefSet(groupBys)));

            for (Map.Entry<ColumnRefOperator, CallOperator> entry : ctx.aggregations.entrySet()) {
                CallOperator aggCall = entry.getValue();
                Preconditions.checkArgument(aggCall.getChildren().size() == 1 && aggCall.getChild(0).isColumnRef());
                ColumnRefOperator oldRef = aggCall.getChild(0).cast();
                if (!uniqueAggregations.containsKey(aggCall)) {
                    CallOperator newAgg = genAggregation(aggCall);
                    ColumnRefOperator newColRef = factory.create(newAgg, newAgg.getType(), newAgg.isNullable());
                    uniqueAggregations.put(newAgg, newColRef);
                    remapping.put(oldRef, newColRef);
                } else {
                    remapping.put(oldRef, uniqueAggregations.get(aggCall));
                }
            }
            Map<ColumnRefOperator, CallOperator> newAggregations = Maps.newHashMap();
            uniqueAggregations.forEach((k, v) -> newAggregations.put(v, k));
            LogicalAggregationOperator newAggOp =
                    LogicalAggregationOperator.builder().setAggregations(newAggregations).setType(AggType.GLOBAL)
                            .setGroupingKeys(groupBys).setPartitionByColumns(groupBys).build();
            OptExpression optAggOp = OptExpression.create(newAggOp, optExpression);
            return new AggRewriteInfo(true, new AggColumnRefRemapping(remapping), optAggOp, ctx);
        }

        @Override
        public AggRewriteInfo visitLogicalProject(OptExpression optExpression, AggRewriteInfo rewriteInfo) {
            if (!rewriteInfo.getRemapping().isPresent()) {
                return AggRewriteInfo.NOT_REWRITE;
            }
            ReplaceColumnRefRewriter replacer = rewriteInfo.getRemapping().get().getReplacer();
            LogicalProjectOperator projectOp = optExpression.getOp().cast();
            ColumnRefSet columnRefSet = new ColumnRefSet();
            columnRefSet.union(projectOp.getColumnRefMap().keySet());
            columnRefSet.union(getReferencedColumnRef(projectOp.getColumnRefMap().values()));

            if (!rewriteInfo.getRemapping().get().getColumnRefSet().isIntersect(columnRefSet)) {
                return AggRewriteInfo.NOT_REWRITE;
            }

            // The aggregation pushed down below this projection replaces every aggregated argument column by
            // the column holding the partial aggregate, so those argument columns are gone from the child
            // output unless they are also grouping keys of the pushed-down aggregation.
            ColumnRefSet survivingColumns = new ColumnRefSet(pushDownGroupBys(rewriteInfo.getCtx()));

            // A column that survives as a grouping key must not be remapped inside an expression: the
            // partial aggregate holds an aggregate over the whole group, not that column's own value, so
            // reading it instead silently changes what the expression computes.
            Map<ColumnRefOperator, ScalarOperator> droppedRemapping = Maps.newHashMap();
            rewriteInfo.getRemapping().get().getRemapping().forEach((from, to) -> {
                if (!survivingColumns.contains(from)) {
                    droppedRemapping.put(from, to);
                }
            });
            ReplaceColumnRefRewriter droppedReplacer = new ReplaceColumnRefRewriter(droppedRemapping, true);

            Map<ColumnRefOperator, ScalarOperator> newColumnRefMap = Maps.newHashMap();
            for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : projectOp.getColumnRefMap().entrySet()) {
                ColumnRefOperator newKey = (ColumnRefOperator) replacer.rewrite(entry.getKey());
                if (newKey.equals(entry.getKey())) {
                    // This entry does not produce an aggregated argument, so the operators above consume
                    // its expression as it is. Only columns the child no longer produces may be remapped
                    // in it; everything else has to go on reading what it read before.
                    newColumnRefMap.put(newKey, droppedReplacer.rewrite(entry.getValue()));
                    continue;
                }
                // This entry produces an aggregated argument, which the pushed-down aggregation replaced
                // by the partial aggregate column, so emit that column for the window to consume.
                newColumnRefMap.put(newKey, replacer.rewrite(entry.getValue()));
                // A remapped column that is still a grouping key is still produced by the child, and the
                // operators above may read it, so it has to be emitted under its original name as well.
                // A remapped column that is not, however, must not be kept: the projection would read a
                // column its child no longer produces, which breaks statistics derivation and yields an
                // invalid plan.
                if (survivingColumns.contains(entry.getKey())) {
                    newColumnRefMap.put(entry.getKey(), entry.getValue());
                }
            }
            projectOp.getColumnRefMap().clear();
            projectOp.getColumnRefMap().putAll(newColumnRefMap);
            // The projection is mutated in place, so its cached row output info no longer describes it.
            projectOp.clearRowOutputInfo();
            rewriteInfo.setOp(optExpression);
            return rewriteInfo;
        }

        @Override
        public AggRewriteInfo visitLogicalWindow(OptExpression optExpression, AggRewriteInfo rewriteInfo) {
            LogicalWindowOperator windowOp = optExpression.getOp().cast();
            if (!rewriteInfo.getRemapping().isPresent()) {
                return AggRewriteInfo.NOT_REWRITE;
            }

            ReplaceColumnRefRewriter replacer = rewriteInfo.getRemapping().get().getReplacer();
            ColumnRefSet columnRefSet = getReferencedColumnRef(new ArrayList<>(windowOp.getWindowCall().values()));
            if (!rewriteInfo.getRemapping().get().getColumnRefSet().isIntersect(columnRefSet)) {
                return AggRewriteInfo.NOT_REWRITE;
            }
            Map<ColumnRefOperator, CallOperator> newWindowCalls = Maps.newHashMap();
            for (Map.Entry<ColumnRefOperator, CallOperator> entry : windowOp.getWindowCall().entrySet()) {
                String funcName = entry.getValue().getFnName();
                ScalarOperator rewriteCallOp = replacer.rewrite(entry.getValue());
                List<ScalarOperator> newArgs = rewriteCallOp.getChildren();
                Type[] argTypes = newArgs.stream().map(ScalarOperator::getType).toArray(Type[]::new);
                Function newFunc = ExprUtils.getBuiltinFunction(funcName, argTypes,
                        Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
                if (FunctionSet.SUM.equals(funcName) && argTypes[0].isDecimalOfAnyVersion()) {
                    newFunc = DecimalV3FunctionAnalyzer.rectifyAggregationFunction((AggregateFunction) newFunc,
                            argTypes[0], rewriteCallOp.getType());
                }
                CallOperator newWindowCall = new CallOperator(funcName, newFunc.getReturnType(), newArgs, newFunc);
                newWindowCalls.put(entry.getKey(), newWindowCall);
            }
            LogicalWindowOperator newWindowOp =
                    new LogicalWindowOperator.Builder().withOperator(windowOp).setWindowCall(newWindowCalls).build();
            rewriteInfo.setOp(OptExpression.create(newWindowOp, optExpression.getInputs()));
            return rewriteInfo;
        }

        @Override
        public AggRewriteInfo visitLogicalAggregate(OptExpression optExpression, AggRewriteInfo rewriteInfo) {
            return AggRewriteInfo.NOT_REWRITE;
        }
    }

    public PreVisitor preVisitor = new PreVisitor();
    public PostVisitor postVisitor = new PostVisitor();

    /**
     * The grouping keys of the aggregation that is pushed down onto the scan, which together with the
     * partial aggregate columns are the only columns that aggregation emits.
     */
    private List<ColumnRefOperator> pushDownGroupBys(AggregatePushDownContext ctx) {
        return ctx.groupBys.values().stream().map(ScalarOperator::getUsedColumns)
                .flatMap(colSet -> colSet.getStream().map(factory::getColumnRef)).distinct()
                .collect(Collectors.toList());
    }

    public static ColumnRefSet getReferencedColumnRef(Collection<ScalarOperator> operators) {
        ColumnRefSet refSet = new ColumnRefSet();
        operators.stream().map(ScalarOperator::getUsedColumns).forEach(refSet::union);
        return refSet;
    }

    // process each child to gather and merge RewriteInfo
    private AggRewriteInfo processChildren(OptExpression optExpression,
                                           AggregatePushDownContext context) {
        if (optExpression.getInputs().isEmpty()) {
            return new AggRewriteInfo(false, null, null, context);
        }

        List<AggRewriteInfo> childRewriteInfoList =
                optExpression.getInputs().stream().map(input -> process(input, context)).collect(
                        Collectors.toList());

        if (childRewriteInfoList.stream().noneMatch(AggRewriteInfo::hasRewritten)) {
            return AggRewriteInfo.NOT_REWRITE;
        }

        // merge ColumnRefMapping generated by each child into a total one
        Iterator<AggRewriteInfo> nextRewriteInfo = childRewriteInfoList.iterator();
        optExpression.getInputs().replaceAll(input -> nextRewriteInfo.next().getOp().orElse(input));
        AggColumnRefRemapping combinedRemapping = new AggColumnRefRemapping();
        childRewriteInfoList.forEach(rewriteInfo -> rewriteInfo.getRemapping().ifPresent(
                combinedRemapping::combine));
        return new AggRewriteInfo(true, combinedRemapping, optExpression, context);
    }

    // Check current opt to see whether push distinct agg down or not using PreVisitor
    private Optional<AggregatePushDownContext> processPre(OptExpression opt, AggregatePushDownContext context) {
        AggregatePushDownContext newContext = opt.getOp().accept(preVisitor, opt, context);
        // short-circuit if the returning context is EMPTY
        if (newContext == AggregatePushDownContext.EMPTY) {
            return Optional.empty();
        } else {
            hasRewrite = true;
            return Optional.of(newContext);
        }
    }

    // Rewrite current opt according to rewriteInfo using PostVisitor, short-circuit if
    // rewriteInfo is RewriteInfo.NOT_REWRITE
    private AggRewriteInfo processPost(OptExpression opt, AggRewriteInfo rewriteInfo) {
        return opt.getOp().accept(postVisitor, opt, rewriteInfo);
    }

    // When rewrite a tree, we visit each node of this tree in top-down style, process function is
    // used to visit tree node, the visit operation is decomposed into three steps:
    // 1. processPre: check whether visiting should stop or not, collect info used to rewrite the node.
    // 2. processChildren: visit children of current node, merge infos from children into final one.
    // 3. processPost: rewrite current node.
    private AggRewriteInfo process(OptExpression opt, AggregatePushDownContext context) {
        return processPre(opt, context).map(ctx -> processPost(opt, processChildren(opt, ctx)))
                .orElse(AggRewriteInfo.NOT_REWRITE);
    }
}