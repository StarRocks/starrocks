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

package com.starrocks.sql.optimizer;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.common.Config;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.feedback.OperatorTuningGuides;
import com.starrocks.qe.feedback.PlanTuningAdvisor;
import com.starrocks.sql.Explain;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.PhysicalPropertySet;
import com.starrocks.sql.optimizer.cost.CostEstimate;
import com.starrocks.sql.optimizer.cost.feature.PlanFeatures;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTreeAnchorOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalViewScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalWindowOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.RuleSet;
import com.starrocks.sql.optimizer.rule.ivm.IvmRewriter;
import com.starrocks.sql.optimizer.rule.join.JoinReorderFactory;
import com.starrocks.sql.optimizer.rule.join.ReorderJoinRule;
import com.starrocks.sql.optimizer.rule.mv.MaterializedViewRule;
import com.starrocks.sql.optimizer.rule.transformation.AIFunctionExtractor;
import com.starrocks.sql.optimizer.rule.transformation.ApplyExceptionRule;
import com.starrocks.sql.optimizer.rule.transformation.ArrayDistinctAfterAggRule;
import com.starrocks.sql.optimizer.rule.transformation.CTEProduceAddProjectionRule;
import com.starrocks.sql.optimizer.rule.transformation.CTESemiJoinReductionRule;
import com.starrocks.sql.optimizer.rule.transformation.ConvertToEqualForNullRule;
import com.starrocks.sql.optimizer.rule.transformation.DeriveRangeJoinPredicateRule;
import com.starrocks.sql.optimizer.rule.transformation.DistinctAggregationOverWindowRule;
import com.starrocks.sql.optimizer.rule.transformation.EliminateAggFunctionRule;
import com.starrocks.sql.optimizer.rule.transformation.EliminateAggRule;
import com.starrocks.sql.optimizer.rule.transformation.EliminateConstantCTERule;
import com.starrocks.sql.optimizer.rule.transformation.EliminateSortColumnWithEqualityPredicateRule;
import com.starrocks.sql.optimizer.rule.transformation.ForceCTEReuseRule;
import com.starrocks.sql.optimizer.rule.transformation.GroupByCountDistinctRewriteRule;
import com.starrocks.sql.optimizer.rule.transformation.HoistHeavyCostExprsUponTopnRule;
import com.starrocks.sql.optimizer.rule.transformation.IcebergEqualityDeleteRewriteRule;
import com.starrocks.sql.optimizer.rule.transformation.IcebergPartitionsTableRewriteRule;
import com.starrocks.sql.optimizer.rule.transformation.InnerToSemiRule;
import com.starrocks.sql.optimizer.rule.transformation.JoinLeftAsscomRule;
import com.starrocks.sql.optimizer.rule.transformation.LargeInPredicateToJoinRule;
import com.starrocks.sql.optimizer.rule.transformation.MaterializedViewTransparentRewriteRule;
import com.starrocks.sql.optimizer.rule.transformation.MergeProjectWithChildRule;
import com.starrocks.sql.optimizer.rule.transformation.MergeTwoAggRule;
import com.starrocks.sql.optimizer.rule.transformation.MergeTwoProjectRule;
import com.starrocks.sql.optimizer.rule.transformation.OnPredicateMoveAroundRule;
import com.starrocks.sql.optimizer.rule.transformation.OuterJoinSemiJoinReductionRule;
import com.starrocks.sql.optimizer.rule.transformation.PartitionColumnMinMaxRewriteRule;
import com.starrocks.sql.optimizer.rule.transformation.PartitionColumnValueOnlyOnScanRule;
import com.starrocks.sql.optimizer.rule.transformation.PruneEmptyWindowRule;
import com.starrocks.sql.optimizer.rule.transformation.PullUpScanPredicateRule;
import com.starrocks.sql.optimizer.rule.transformation.PushDownAggregateGroupingSetsRule;
import com.starrocks.sql.optimizer.rule.transformation.PushDownAsofJoinTemporalExpressionToChildProject;
import com.starrocks.sql.optimizer.rule.transformation.PushDownJoinOnExpressionToChildProject;
import com.starrocks.sql.optimizer.rule.transformation.PushDownLimitRankingWindowRule;
import com.starrocks.sql.optimizer.rule.transformation.PushDownPredicateRankingWindowRule;
import com.starrocks.sql.optimizer.rule.transformation.PushDownProjectLimitRule;
import com.starrocks.sql.optimizer.rule.transformation.PushDownProjectToCTEAnchorRule;
import com.starrocks.sql.optimizer.rule.transformation.PushDownTopNBelowAIProjectRule;
import com.starrocks.sql.optimizer.rule.transformation.PushDownTopNBelowOuterJoinRule;
import com.starrocks.sql.optimizer.rule.transformation.PushDownTopNBelowUnionRule;
import com.starrocks.sql.optimizer.rule.transformation.PushLimitAndFilterToCTEProduceRule;
import com.starrocks.sql.optimizer.rule.transformation.RemoveAggregationFromAggTable;
import com.starrocks.sql.optimizer.rule.transformation.RewriteGroupingSetsByCTERule;
import com.starrocks.sql.optimizer.rule.transformation.RewriteMinMaxByMonotonicFunctionRule;
import com.starrocks.sql.optimizer.rule.transformation.RewriteMultiDistinctRule;
import com.starrocks.sql.optimizer.rule.transformation.RewriteSimpleAggToHDFSScanRule;
import com.starrocks.sql.optimizer.rule.transformation.RewriteUnnestBitmapRule;
import com.starrocks.sql.optimizer.rule.transformation.SchemaTableEvaluateRule;
import com.starrocks.sql.optimizer.rule.transformation.SeparateProjectRule;
import com.starrocks.sql.optimizer.rule.transformation.SkewJoinOptimizeRule;
import com.starrocks.sql.optimizer.rule.transformation.SplitJoinORToUnionRule;
import com.starrocks.sql.optimizer.rule.transformation.SplitScanORToUnionRule;
import com.starrocks.sql.optimizer.rule.transformation.SplitTopNAggregateRule;
import com.starrocks.sql.optimizer.rule.transformation.SplitWindowSkewToUnionRule;
import com.starrocks.sql.optimizer.rule.transformation.UnionToValuesRule;
import com.starrocks.sql.optimizer.rule.transformation.WindowSkewToMergeSortRule;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MVCompensationPruneUnionRule;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvRewriteStrategy;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.sql.optimizer.rule.transformation.materialization.rule.TextMatchBasedRewriteRule;
import com.starrocks.sql.optimizer.rule.transformation.pruner.CboTablePruneRule;
import com.starrocks.sql.optimizer.rule.transformation.pruner.ExtractRangePredicateFromScalarApplyRule;
import com.starrocks.sql.optimizer.rule.transformation.pruner.PrimaryKeyUpdateTableRule;
import com.starrocks.sql.optimizer.rule.transformation.pruner.RboTablePruneRule;
import com.starrocks.sql.optimizer.rule.transformation.pruner.UniquenessBasedTablePruneRule;
import com.starrocks.sql.optimizer.rule.tree.AIFunctionLoweringRule;
import com.starrocks.sql.optimizer.rule.tree.AIQuantifiedApplyLoweringRule;
import com.starrocks.sql.optimizer.rule.tree.AddIndexOnlyPredicateRule;
import com.starrocks.sql.optimizer.rule.tree.ApplyMinMaxStatisticRule;
import com.starrocks.sql.optimizer.rule.tree.ApplyTuningGuideRule;
import com.starrocks.sql.optimizer.rule.tree.CloneDuplicateColRefRule;
import com.starrocks.sql.optimizer.rule.tree.DataCachePopulateRewriteRule;
import com.starrocks.sql.optimizer.rule.tree.EliminateImpliedSemiJoinRule;
import com.starrocks.sql.optimizer.rule.tree.EliminateOveruseColumnAccessPathRule;
import com.starrocks.sql.optimizer.rule.tree.ExchangeSortToMergeRule;
import com.starrocks.sql.optimizer.rule.tree.ExtractAggregateColumn;
import com.starrocks.sql.optimizer.rule.tree.InlineCteProjectPruneRule;
import com.starrocks.sql.optimizer.rule.tree.JoinLocalShuffleRule;
import com.starrocks.sql.optimizer.rule.tree.JsonPathRewriteRule;
import com.starrocks.sql.optimizer.rule.tree.MarkParentRequiredDistributionRule;
import com.starrocks.sql.optimizer.rule.tree.PhysicalDistributionAggOptRule;
import com.starrocks.sql.optimizer.rule.tree.PreAggregateTurnOnRule;
import com.starrocks.sql.optimizer.rule.tree.PredicateReorderRule;
import com.starrocks.sql.optimizer.rule.tree.PruneAggregateNodeRule;
import com.starrocks.sql.optimizer.rule.tree.PruneShuffleColumnRule;
import com.starrocks.sql.optimizer.rule.tree.PruneShuffleDistributionNodeRule;
import com.starrocks.sql.optimizer.rule.tree.PruneSubfieldsForComplexType;
import com.starrocks.sql.optimizer.rule.tree.PushDownAggregateRule;
import com.starrocks.sql.optimizer.rule.tree.PushDownDistinctAggregateRule;
import com.starrocks.sql.optimizer.rule.tree.PushDownNonGroupedAggregateBelowUnion;
import com.starrocks.sql.optimizer.rule.tree.RemoveUselessScanOutputPropertyRule;
import com.starrocks.sql.optimizer.rule.tree.RewriteDistinctAggregateRule;
import com.starrocks.sql.optimizer.rule.tree.SemiJoinDeduplicateRule;
import com.starrocks.sql.optimizer.rule.tree.SimplifyCaseWhenPredicateRule;
import com.starrocks.sql.optimizer.rule.tree.SkewShuffleJoinEliminationRule;
import com.starrocks.sql.optimizer.rule.tree.SubfieldExprNoCopyRule;
import com.starrocks.sql.optimizer.rule.tree.VariantPathRewriteRule;
import com.starrocks.sql.optimizer.rule.tree.WidenProjectionNullableRule;
import com.starrocks.sql.optimizer.rule.tree.exprreuse.ScalarOperatorsReuseRule;
import com.starrocks.sql.optimizer.rule.tree.exprreuse.ShareJsonParseRule;
import com.starrocks.sql.optimizer.rule.tree.lazymaterialize.GlobalLateMaterializationRewriter;
import com.starrocks.sql.optimizer.rule.tree.lowcardinality.LowCardinalityRewriteRule;
import com.starrocks.sql.optimizer.rule.tree.prunesubfield.PruneSubfieldRule;
import com.starrocks.sql.optimizer.rule.tree.prunesubfield.PushDownSubfieldRule;
import com.starrocks.sql.optimizer.statistics.JoinKeyContainmentBound;
import com.starrocks.sql.optimizer.task.OptimizeGroupTask;
import com.starrocks.sql.optimizer.task.TaskContext;
import com.starrocks.sql.optimizer.task.TaskScheduler;
import com.starrocks.sql.optimizer.validate.AIFunctionPlacementValidator;
import com.starrocks.sql.optimizer.validate.MVRewriteValidator;
import com.starrocks.sql.optimizer.validate.OptExpressionValidator;
import com.starrocks.sql.util.Util;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static com.starrocks.sql.optimizer.operator.OpRuleBit.OP_MV_TRANSPARENT_REWRITE;
import static com.starrocks.sql.optimizer.operator.OpRuleBit.OP_MV_UNION_REWRITE;
import static com.starrocks.sql.optimizer.operator.OpRuleBit.OP_PARTITION_PRUNED;
import static com.starrocks.sql.optimizer.rule.RuleType.TF_MATERIALIZED_VIEW;
/**
 * QueryOptimizer's entrance class
 */
public class QueryOptimizer extends Optimizer {
    private static final Logger LOG = LogManager.getLogger(QueryOptimizer.class);
    private OptimizerOptions optimizerOptions;
    private MvRewriteStrategy mvRewriteStrategy = new MvRewriteStrategy();
    private final TaskScheduler scheduler = new TaskScheduler();
    private Memo memo;
    private boolean needsInlinedViewPruning;

    // collect all LogicalOlapScanOperators in the query before any optimization
    private final List<LogicalOlapScanOperator> allLogicalOlapScanOperators = Lists.newArrayList();

    QueryOptimizer(OptimizerContext context) {
        super(context);
    }

    @VisibleForTesting
    public MvRewriteStrategy getMvRewriteStrategy() {
        return mvRewriteStrategy;
    }

    private void prepare(OptExpression logicOperatorTree) {
        optimizerOptions = context.getOptimizerOptions();

        if (!optimizerOptions.isRuleBased()) {
            memo = new Memo();
            context.setMemo(memo);
        }
        context.setTaskScheduler(scheduler);

        // collect all olap scan operator
        Utils.extractOperator(logicOperatorTree, allLogicalOlapScanOperators,
                op -> op instanceof LogicalOlapScanOperator);
    }

    public OptExpression optimize(OptExpression logicOperatorTree, PhysicalPropertySet requiredProperty,
                                  ColumnRefSet requiredColumns) {
        try {
            // prepare for optimizer
            prepare(logicOperatorTree);

            // prepare for mv rewrite
            prepareMvRewrite(context.getConnectContext(), logicOperatorTree, context.getColumnRefFactory(),
                    requiredColumns);
            try (Timer ignored = Tracers.watchScope("MVTextRewrite")) {
                logicOperatorTree = new TextMatchBasedRewriteRule(context.getConnectContext(), context.getStatement(),
                        context.getMvTransformerContext()).transform(logicOperatorTree, context).get(0);
                // NOTE: PruneColum rules will not care projection required columns, so separate project after text match based
                // rewrite to avoid pruning columns
                if (context.getQueryMaterializationContext().hasRewrittenSuccess()) {
                    logicOperatorTree = new SeparateProjectRule().rewrite(logicOperatorTree, context.getTaskContext());
                }
            }

            OptExpression result = optimizerOptions.isRuleBased() ?
                    optimizeByRule(logicOperatorTree, requiredProperty, requiredColumns) :
                    optimizeByCost(context.getConnectContext(), logicOperatorTree, requiredProperty,
                            requiredColumns);
            return result;
        } finally {
            // make sure clear caches in OptimizerContext
            context.getQueryMaterializationContext().clear();
            context.getConnectContext().setQueryMVContext(null);
        }
    }

    // Optimize by rule will return logical plan.
    // Used by materialized view query rewrite optimization.
    private OptExpression optimizeByRule(OptExpression logicOperatorTree,
                                         PhysicalPropertySet requiredProperty,
                                         ColumnRefSet requiredColumns) {
        OptimizerTraceUtil.logOptExpression("origin logicOperatorTree:\n%s", logicOperatorTree);
        TaskContext rootTaskContext =
                new TaskContext(context, requiredProperty, requiredColumns.clone(), Double.MAX_VALUE);
        logicOperatorTree = rewriteAndValidatePlan(logicOperatorTree, rootTaskContext);
        OptimizerTraceUtil.log("after logical rewrite, new logicOperatorTree:\n%s", logicOperatorTree);
        return logicOperatorTree;
    }

    /**
     * Optimizer will transform and implement the logical operator based on
     * the {@see Rule}, then cost the physical operator, and finally find the
     * lowest cost physical operator tree
     *
     * @param logicOperatorTree the input for query Optimizer
     * @param requiredProperty  the required physical property from sql or groupExpression
     * @param requiredColumns   the required output columns from sql or groupExpression
     * @return the lowest cost physical operator for this query
     */
    private OptExpression optimizeByCost(ConnectContext connectContext,
                                         OptExpression logicOperatorTree,
                                         PhysicalPropertySet requiredProperty,
                                         ColumnRefSet requiredColumns) {
        // Phase 1: none
        OptimizerTraceUtil.logOptExpression("origin logicOperatorTree:\n%s", logicOperatorTree);
        // Phase 2: rewrite based on memo and group
        TaskContext rootTaskContext =
                new TaskContext(context, requiredProperty, requiredColumns.clone(), Double.MAX_VALUE);

        try (Timer ignored = Tracers.watchScope("RuleBaseOptimize")) {
            logicOperatorTree = rewriteAndValidatePlan(logicOperatorTree, rootTaskContext);
        }

        // the bounds only matter to the cost-based reorder that cbo_join_reorder_with_unknown_stats turns on
        if (context.getSessionVariable().isCboJoinReorderWithUnknownStats()) {
            context.setJoinKeyNdvBounds(JoinKeyContainmentBound.compute(logicOperatorTree, context));
        }
        Preconditions.checkNotNull(memo);
        memo.init(logicOperatorTree);
        OptimizerTraceUtil.log("after logical rewrite, root group:\n%s", memo.getRootGroup());

        // Currently, we cache output columns in logic property.
        // We derive logic property Bottom Up firstly when new group added to memo,
        // but we do column prune rewrite top down later.
        // So after column prune rewrite, the output columns for each operator maybe change,
        // but the logic property is cached and never change.
        // So we need to explicitly derive all group logic property again
        memo.deriveAllGroupLogicalProperty();

        // Phase 3: optimize based on memo and group
        try (Timer ignored = Tracers.watchScope("CostBaseOptimize")) {
            memoOptimize(connectContext, memo, rootTaskContext);
        }

        OptExpression result;
        if (connectContext.getSessionVariable().isSetUseNthExecPlan()) {
            // extract the nth execution plan
            int nthExecPlan = connectContext.getSessionVariable().getUseNthExecPlan();
            result = EnumeratePlan.extractNthPlan(requiredProperty, memo.getRootGroup(), nthExecPlan);
        } else {
            result = extractBestPlan(requiredProperty, memo.getRootGroup());
        }
        OptimizerTraceUtil.logOptExpression("after extract best plan:\n%s", result);

        // set costs audio log before physicalRuleRewrite
        // statistics won't set correctly after physicalRuleRewrite.
        // we need set plan costs before physical rewrite stage.
        final CostEstimate costs = Explain.buildCost(result);
        connectContext.getAuditEventBuilder().setPlanCpuCosts(costs.getCpuCost())
                .setPlanMemCosts(costs.getMemoryCost());

        // Record the plan features into the log
        // NOTE: only support SELECT right now
        if (Config.enable_plan_feature_collection && connectContext.getState().isQuery()) {
            PlanFeatures planFeatures = Explain.buildFeatures(result);
            String features = planFeatures.toFeatureString();
            connectContext.getAuditEventBuilder().setPlanFeatures(features);
        }

        OptExpression finalPlan;
        try (Timer ignored = Tracers.watchScope("PhysicalRewrite")) {
            finalPlan = physicalRuleRewrite(connectContext, rootTaskContext, result);
            OptimizerTraceUtil.logOptExpression("final plan after physical rewrite:\n%s", finalPlan);
        }

        try (Timer ignored = Tracers.watchScope("DynamicRewrite")) {
            finalPlan = dynamicRewrite(connectContext, rootTaskContext, finalPlan);
            OptimizerTraceUtil.logOptExpression("final plan after dynamic rewrite:\n%s", finalPlan);
        }

        try (Timer ignored = Tracers.watchScope("DistinctAggregateLowering")) {
            finalPlan = new RewriteDistinctAggregateRule().rewrite(finalPlan, rootTaskContext);
            OptimizerTraceUtil.logOptExpression("final plan after DISTINCT lowering:\n%s", finalPlan);
        }

        // collect all mv scan operator
        List<PhysicalOlapScanOperator> mvScan = collectAllPhysicalOlapScanOperators(result).stream().
                filter(scan -> scan.getTable().isMaterializedView()).collect(Collectors.toList());
        // add mv db id to currentSqlDbIds, the resource group could use this to distinguish sql patterns
        Set<Long> currentSqlDbIds = context.getConnectContext().getCurrentSqlDbIds();
        mvScan.stream().map(scan -> ((MaterializedView) scan.getTable()).getDbId()).forEach(currentSqlDbIds::add);

        try (Timer ignored = Tracers.watchScope("PlanValidate")) {
            AIFunctionPlacementValidator.validate(finalPlan);
            rootTaskContext.getPlanValidator().enableAllCheckers();
            // valid the final plan
            rootTaskContext.getPlanValidator().validatePlan(finalPlan, rootTaskContext);
            // validate mv and log tracer if needed
            MVRewriteValidator mvRewriteValidator = new MVRewriteValidator(allLogicalOlapScanOperators);
            mvRewriteValidator.validateMV(connectContext, finalPlan, rootTaskContext);
            // audit mv
            mvRewriteValidator.auditMv(connectContext, finalPlan, rootTaskContext);
            return finalPlan;
        }
    }

    private void prepareMvRewrite(ConnectContext connectContext, OptExpression logicOperatorTree,
                                  ColumnRefFactory columnRefFactory, ColumnRefSet requiredColumns) {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        // MV Rewrite will be used when cbo is enabled.
        if (context.getOptimizerOptions().isRuleBased() || sessionVariable.isDisableMaterializedViewRewrite() ||
                !sessionVariable.isEnableMaterializedViewRewrite()) {
            return;
        }
        // A materialized view holds the base table's state as of its last refresh, so it cannot answer a read
        // pinned to an explicit snapshot, tag or branch: the targeted snapshot is not the one materialized, and
        // for a non-main branch the MV is not even considered stale because the table's current snapshot never
        // moved. Mirror the definition side, which rejects time-travel clauses outright
        // (see AnalyzerUtils#prohibitTimeTravelQuery), and skip the rewrite until snapshot-aware MVs exist.
        if (MvUtils.containsTimeTravelScan(logicOperatorTree)) {
            OptimizerTraceUtil.logMVPrepare(connectContext,
                    "Skip mv rewrite because the query reads a table at an explicit time-travel version");
            return;
        }
        // MV rewrite would change the plan of an ANN search (approx_* vector function): the search needs the scanned
        // table's vector index, which a union with an MV, or an MV without that index, does not offer.
        if (MvUtils.containsApproxVectorFunction(logicOperatorTree)) {
            OptimizerTraceUtil.logMVPrepare(connectContext,
                    "Skip mv rewrite because the query runs an ANN search (approx_* vector function)");
            return;
        }
        // prepare related mvs if needed and initialize mv rewrite strategy
        new MvRewritePreprocessor(connectContext, columnRefFactory, context, requiredColumns)
                .prepare(logicOperatorTree);

        // initialize mv rewrite strategy finally
        mvRewriteStrategy = MvRewriteStrategy.prepareRewriteStrategy(context, connectContext, logicOperatorTree);
        OptimizerTraceUtil.logMVPrepare("MV rewrite strategy: {}", mvRewriteStrategy);

        // TODO(stephen): enable agg push down when query exists related mvs.
        if (context.getQueryMaterializationContext() != null &&
                context.getQueryMaterializationContext().getValidCandidateMVs().stream().anyMatch(
                        MaterializationContext::hasMultiTables)) {
            context.getSessionVariable().setCboPushDownAggregateMode(-1);
            context.getSessionVariable().setSemiJoinDeduplicateMode(-1);
            context.getSessionVariable().setEnableInnerJoinToSemi(false);
        }
    }

    private void rewriteDistinctInnerJoinToDistinctSemi(TaskScheduler scheduler, OptExpression tree,
                                                        TaskContext rootTaskContext) {
        if (rootTaskContext.getOptimizerContext().getSessionVariable().isEnableInnerJoinToSemi()) {
            scheduler.rewriteIterative(tree, rootTaskContext, new MergeTwoProjectRule());
            scheduler.rewriteIterative(tree, rootTaskContext, new MergeProjectWithChildRule(false));
            CTEUtils.collectForceCteStatisticsOutsideMemo(tree, context);
            deriveLogicalProperty(tree);
            boolean canCommuteInnerJoin = InnerToSemiRule.canCommuteInnerJoin(tree, context);
            scheduler.rewriteOnce(tree, rootTaskContext, new InnerToSemiRule(canCommuteInnerJoin));
            tree = new SeparateProjectRule().rewrite(tree, rootTaskContext);
            tree.clearStatsAndInitOutputInfo();
            deriveLogicalProperty(tree);
        }
    }

    private void pruneTables(OptExpression tree, TaskContext rootTaskContext, ColumnRefSet requiredColumns) {
        if (rootTaskContext.getOptimizerContext().getSessionVariable().isEnableRboTablePrune()) {
            if (!Utils.hasPrunableJoin(tree)) {
                return;
            }
            // PARTITION_PRUNE is required to run before ReorderJoinRule because ReorderJoinRule's
            // Statistics calculation on Operators depends on row count yielded by the PARTITION_PRUNE.
            scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.PARTITION_PRUNE_RULES);
            // ReorderJoinRule is a in-memo rule, when it is used outside memo, we must apply
            // MergeProjectWithChildRule to merge LogicalProjectionOperator into its child's
            // projection before ReorderJoinRule's application, after that, we must separate operator's
            // projection as LogicalProjectionOperator from the operator by applying SeparateProjectRule.
            scheduler.rewriteIterative(tree, rootTaskContext, new MergeTwoProjectRule());
            scheduler.rewriteIterative(tree, rootTaskContext, new MergeProjectWithChildRule(false));
            CTEUtils.collectForceCteStatisticsOutsideMemo(tree, context);
            tree = new UniquenessBasedTablePruneRule().rewrite(tree, rootTaskContext);
            deriveLogicalProperty(tree);
            tree = new ReorderJoinRule().rewrite(tree, context);
            tree = new SeparateProjectRule().rewrite(tree, rootTaskContext);
            deriveLogicalProperty(tree);
            // TODO(by satanson): bucket shuffle join interpolation in PK table's update query can adjust layout
            //  of the data ingested by OlapTableSink and eliminate race introduced by multiple concurrent write
            //  operations on the same tablets, pruning this bucket shuffle join make update statement performance
            //  regression, so we can turn on this rule after we put an bucket-shuffle exchange in front of
            //  OlapTableSink in future, at present we turn off this rule.
            if (rootTaskContext.getOptimizerContext().getSessionVariable().isEnableTablePruneOnUpdate()) {
                tree = new PrimaryKeyUpdateTableRule().rewrite(tree, rootTaskContext);
                deriveLogicalProperty(tree);
            }
            tree = new RboTablePruneRule().rewrite(tree, rootTaskContext);
            scheduler.rewriteIterative(tree, rootTaskContext, new MergeTwoProjectRule());
            rootTaskContext.setRequiredColumns(requiredColumns.clone());
            scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.PRUNE_COLUMNS_RULES);
            scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PUSH_DOWN_PREDICATE_RULES);
        }
    }

    /**
     * Rewrite transparent materialized view.
     */
    private OptExpression transparentMVRewrite(OptExpression tree, TaskContext rootTaskContext) {
        scheduler.rewriteOnce(tree, rootTaskContext, new MaterializedViewTransparentRewriteRule());
        if (Utils.isOptHasAppliedRule(tree, OP_MV_TRANSPARENT_REWRITE)) {
            tree = new SeparateProjectRule().rewrite(tree, rootTaskContext);
            deriveLogicalProperty(tree);
        }
        return tree;
    }

    private void ruleBasedMaterializedViewRewriteStage2(OptExpression tree,
                                                        TaskContext rootTaskContext,
                                                        ColumnRefSet requiredColumns) {
        // skip if mv rewrite is disabled
        if (!mvRewriteStrategy.enableMaterializedViewRewrite || context.getQueryMaterializationContext() == null) {
            return;
        }
        context.getQueryMaterializationContext().setCurrentRewriteStage(MvRewriteStrategy.MVRewriteStage.PHASE2);

        // do rule based mv rewrite if needed
        if (context.getQueryMaterializationContext().isNeedsFurtherMVRewrite()) {
            doRuleBasedMaterializedViewRewrite(tree, rootTaskContext);
        }

        // NOTE: Since union rewrite will generate Filter -> Union -> OlapScan -> OlapScan, need to push filter below Union
        // and do partition predicate again.
        // TODO: move this into doRuleBasedMaterializedViewRewrite
        // TODO: Do it in CBO if needed later.
        boolean isNeedFurtherPartitionPrune =
                Utils.isOptHasAppliedRule(tree, op -> op.isOpRuleBitSet(OP_MV_UNION_REWRITE));
        OptimizerTraceUtil.logMVPrepare("is further partition prune: {}", isNeedFurtherPartitionPrune);
        if (isNeedFurtherPartitionPrune && context.getQueryMaterializationContext().hasRewrittenSuccess()) {
            // Do predicate push down if union rewrite successes.
            tree = new SeparateProjectRule().rewrite(tree, rootTaskContext);
            deriveLogicalProperty(tree);
            // Do partition prune again to avoid unnecessary scan.
            rootTaskContext.setRequiredColumns(requiredColumns.clone());
            scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.PRUNE_COLUMNS_RULES);
            scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PUSH_DOWN_PREDICATE_RULES);
            refreshPartitionPruningAfterPredicatePushdown(tree, rootTaskContext);
            scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PRUNE_EMPTY_OPERATOR_RULES);
            scheduler.rewriteIterative(tree, rootTaskContext, new MVCompensationPruneUnionRule());
            scheduler.rewriteIterative(tree, rootTaskContext, new MergeTwoProjectRule());
        }
    }

    private void doRuleBasedMaterializedViewRewrite(OptExpression tree,
                                                    TaskContext rootTaskContext) {
        // view rewrite can handle single table and multi tables query rewrite, no need extra rules to further optimization
        if (mvRewriteStrategy.enableViewBasedRewrite && viewBasedMvRuleRewrite(tree, rootTaskContext)) {
            return;
        }
        if (mvRewriteStrategy.enableForceRBORewrite) {
            // use rule based mv rewrite strategy to do mv rewrite for multi tables query
            if (mvRewriteStrategy.enableMultiTableRewrite) {
                scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.MULTI_TABLE_MV_REWRITE_RULES);
            }
            if (mvRewriteStrategy.enableSingleTableRewrite) {
                scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.SINGLE_TABLE_MV_REWRITE_RULES);
            }
        } else if (mvRewriteStrategy.enableSingleTableRewrite) {
            // now add single table materialized view rewrite rules in rule based rewrite phase to boost optimization
            scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.SINGLE_TABLE_MV_REWRITE_RULES);
        }
    }

    private void ruleBasedMaterializedViewRewriteStage1(OptExpression tree,
                                                        TaskContext rootTaskContext) {
        if (!mvRewriteStrategy.enableMaterializedViewRewrite || !mvRewriteStrategy.mvStrategy.isMultiStages()) {
            return;
        }
        context.getQueryMaterializationContext().setCurrentRewriteStage(MvRewriteStrategy.MVRewriteStage.PHASE1);

        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PARTITION_PRUNE_RULES);
        scheduler.rewriteIterative(tree, rootTaskContext, new MergeTwoProjectRule());
        scheduler.rewriteIterative(tree, rootTaskContext, new MergeProjectWithChildRule());

        // do rule based mv rewrite
        doRuleBasedMaterializedViewRewrite(tree, rootTaskContext);

        // `RuleSet.PARTITION_PRUNE_RULES` should be used very carefully, since it contains bitset to mark
        // whether it has been applied, so this action will prevent partition pruning later.
        // reset partition prune bit to do partition prune again because:
        // 1. partition prune is not done well since some predicates have not been pushed down.
        // 2. it may generate bad plans if we do not do partition prune again.
        MvUtils.getScanOperator(tree).forEach(scan -> {
            scan.resetOpRuleBit(OP_PARTITION_PRUNED);
        });

        new SeparateProjectRule().rewrite(tree, rootTaskContext);
        deriveLogicalProperty(tree);
    }

    private OptExpression logicalRuleRewrite(
            OptExpression tree,
            TaskContext rootTaskContext) {
        tree = OptExpression.create(new LogicalTreeAnchorOperator(), tree);

        ColumnRefSet requiredColumns = rootTaskContext.getRequiredColumns().clone();
        deriveLogicalProperty(tree);

        SessionVariable sessionVariable = rootTaskContext.getOptimizerContext().getSessionVariable();
        CTEContext cteContext = context.getCteContext();

        // see JoinPredicatePushdown
        if (sessionVariable.isEnableRboTablePrune()) {
            context.setEnableJoinEquivalenceDerive(false);
        }
        if (mvRewriteStrategy.mvStrategy.isMultiStages()) {
            context.setEnableJoinEquivalenceDerive(false);
            context.setEnableJoinPredicatePushDown(false);
        }

        scheduler.rewriteIterative(tree, rootTaskContext, new EliminateConstantCTERule());
        CTEUtils.collectCteOperators(tree, context);
        scheduler.rewriteOnce(tree, rootTaskContext,
                ForceCTEReuseRule.forCallsMatching(AIFunctionExtractor::isAICall));
        // inline CTE if consume use once
        while (cteContext.hasInlineCTE()) {
            scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.INLINE_CTE_RULES);
            CTEUtils.collectCteOperators(tree, context);
        }

        CTEUtils.collectCteOperators(tree, context);

        scheduler.rewriteOnce(tree, rootTaskContext, new IcebergPartitionsTableRewriteRule());
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.AGGREGATE_REWRITE_RULES);
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PUSH_DOWN_SUBQUERY_RULES);
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.SUBQUERY_EXTRACT_CORRELATION_PREDICATE_RULES);
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.SUBQUERY_REWRITE_TO_WINDOW_RULES);
        scheduler.rewriteOnce(tree, rootTaskContext, new ExtractRangePredicateFromScalarApplyRule());
        // Quantified Apply operands must be normalized before Apply is decorrelated into a join.
        tree = new AIQuantifiedApplyLoweringRule().rewrite(tree, rootTaskContext);
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.SUBQUERY_REWRITE_TO_JOIN_RULES);
        scheduler.rewriteOnce(tree, rootTaskContext, new ApplyExceptionRule());
        CTEUtils.collectCteOperators(tree, context);

        // IVM rule rewrite
        if (context.getSessionVariable().isEnableIVMRefresh()) {
            IvmRewriter.rewrite(tree, rootTaskContext, scheduler, requiredColumns);
        }

        if (sessionVariable.isEnableFineGrainedRangePredicate()) {
            scheduler.rewriteAtMostOnce(tree, rootTaskContext, RuleSet.FINE_GRAINED_RANGE_PREDICATE_RULES);
        }

        // rewrite transparent materialized view
        tree = transparentMVRewrite(tree, rootTaskContext);

        // This rule needs to be executed before PUSH_DOWN_PREDICATE_RULES because it introduces filter expressions
        if (sessionVariable.isEnableSplitWindowSkewToUnion()) {
            Utils.calculateStatistics(tree, rootTaskContext.getOptimizerContext());
            scheduler.rewriteOnce(tree, rootTaskContext, SplitWindowSkewToUnionRule.getInstance());
        }
        // This rule needs to be executed before PUSH_DOWN_PREDICATE_RULES
        scheduler.rewriteOnce(tree, rootTaskContext, new LargeInPredicateToJoinRule());

        // AI execution boundaries are mandatory and must be materialized before predicate pushdown.
        tree = new AIFunctionLoweringRule().rewrite(tree, rootTaskContext);
        deriveLogicalProperty(tree);
        AIFunctionPlacementValidator.validate(tree);

        // Note: PUSH_DOWN_PREDICATE tasks should be executed before MERGE_LIMIT tasks
        // because of the Filter node needs to be merged first to avoid the Limit node
        // cannot merge
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PUSH_DOWN_PREDICATE_RULES);
        scheduler.rewriteOnce(tree, rootTaskContext, SchemaTableEvaluateRule.getInstance());

        scheduler.rewriteIterative(tree, rootTaskContext, new MergeTwoProjectRule());
        scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.ELIMINATE_OP_WITH_CONSTANT_RULES);
        scheduler.rewriteOnce(tree, rootTaskContext, new PushDownPredicateRankingWindowRule());

        scheduler.rewriteOnce(tree, rootTaskContext, new ConvertToEqualForNullRule());
        scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.PRUNE_COLUMNS_RULES);
        // Put EliminateAggRule after PRUNE_COLUMNS to give a chance to prune group bys before eliminate aggregations.
        scheduler.rewriteOnce(tree, rootTaskContext, EliminateAggRule.getInstance());
        scheduler.rewriteOnce(tree, rootTaskContext, EliminateAggFunctionRule.getInstance());
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PRUNE_UKFK_JOIN_RULES);
        deriveLogicalProperty(tree);

        tree = convertDistinctAggOverWindowToNullSafeEqualJoin(tree, rootTaskContext);

        scheduler.rewriteOnce(tree, rootTaskContext, new PushDownJoinOnExpressionToChildProject());
        scheduler.rewriteOnce(tree, rootTaskContext, new PushDownAsofJoinTemporalExpressionToChildProject());

        scheduler.rewriteIterative(tree, rootTaskContext, new PruneEmptyWindowRule());
        // @todo: resolve recursive optimization question:
        //  MergeAgg -> PruneColumn -> PruneEmptyWindow -> MergeAgg/Project -> PruneColumn...
        scheduler.rewriteIterative(tree, rootTaskContext, new MergeTwoAggRule());

        rootTaskContext.setRequiredColumns(requiredColumns.clone());
        scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.PRUNE_COLUMNS_RULES);

        // Enable input dependencies checker after column pruning for rule transformation validation
        rootTaskContext.getPlanValidator().enableInputDependenciesChecker();

        pruneTables(tree, rootTaskContext, requiredColumns);

        scheduler.rewriteIterative(tree, rootTaskContext, new PruneEmptyWindowRule());
        scheduler.rewriteIterative(tree, rootTaskContext, new MergeTwoProjectRule());

        // rule-based materialized view rewrite: early stage
        ruleBasedMaterializedViewRewriteStage1(tree, rootTaskContext);
        context.setEnableJoinEquivalenceDerive(true);
        context.setEnableJoinPredicatePushDown(true);

        // Limit push must be after the column prune,
        // otherwise the Node containing limit may be prune
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.MERGE_LIMIT_RULES);
        scheduler.rewriteIterative(tree, rootTaskContext, new PushDownProjectLimitRule());
        scheduler.rewriteIterative(tree, rootTaskContext, new HoistHeavyCostExprsUponTopnRule());

        scheduler.rewriteOnce(tree, rootTaskContext, new PushDownLimitRankingWindowRule());
        rewriteGroupingSets(tree, rootTaskContext, sessionVariable);
        if (sessionVariable.isEnableEliminateImpliedSemiJoin() && sessionVariable.isEnableInnerJoinToSemi()) {
            // After column pruning, which shows that a join in a CTE only outputs one side.
            CTEUtils.collectCteOperators(tree, context);
            if (cteContext.needOptimizeCTE()) {
                deriveLogicalProperty(tree);
                tree = new EliminateImpliedSemiJoinRule().rewrite(tree, rootTaskContext);
            }
        }
        if (sessionVariable.isEnableOuterJoinSemiJoinReduction()) {
            // After predicate pushdown and column pruning, before the CTE phase re-collects the CTEs it adds.
            deriveLogicalProperty(tree);
            scheduler.rewriteOnce(tree, rootTaskContext, new OuterJoinSemiJoinReductionRule());
        }
        if (sessionVariable.isEnableCteSemiJoinReduction() && cteContext.needOptimizeCTE()) {
            deriveLogicalProperty(tree);
            scheduler.rewriteOnce(tree, rootTaskContext, new CTESemiJoinReductionRule());
        }

        // Apply merge-sort execution to window operators with skewed composite partition keys.
        // This rule only annotates windows, so it can run after predicate pushdown.
        if (sessionVariable.isEnableWindowSkewMergeSort()) {
            Utils.calculateStatistics(tree, rootTaskContext.getOptimizerContext());
            scheduler.rewriteOnce(tree, rootTaskContext, WindowSkewToMergeSortRule.getInstance());
        }

        // apply skew join optimize after push down join on expression to child project,
        // we need to compute the stats of child project(like subfield).
        if (sessionVariable.isEnableOptimizerSkewJoinOptimizeV1()) {
            skewJoinOptimize(tree, rootTaskContext);
        }
        scheduler.rewriteOnce(tree, rootTaskContext, new IcebergEqualityDeleteRewriteRule());

        tree = pruneSubfield(tree, rootTaskContext, requiredColumns);

        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PRUNE_PROJECT_RULES);

        CTEUtils.collectCteOperators(tree, context);
        if (cteContext.needOptimizeCTE()) {
            cteContext.reset();
            scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.COLLECT_CTE_RULES);
            rootTaskContext.setRequiredColumns(requiredColumns.clone());
            scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.PRUNE_COLUMNS_RULES);
            if (cteContext.needPushLimit() || cteContext.needPushPredicate()) {
                scheduler.rewriteOnce(tree, rootTaskContext, new PushLimitAndFilterToCTEProduceRule());
            }

            if (cteContext.needPushPredicate()) {
                scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.PUSH_DOWN_PREDICATE_RULES);
            }

            if (cteContext.needPushLimit()) {
                scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.MERGE_LIMIT_RULES);
            }

            scheduler.rewriteOnce(tree, rootTaskContext, new ForceCTEReuseRule());
        }

        // Add a config to decide whether to rewrite sync mv.
        if (!optimizerOptions.isRuleDisable(TF_MATERIALIZED_VIEW)
                && sessionVariable.isEnableSyncMaterializedViewRewrite()
                && !context.getQueryMaterializationContext().hasRewrittenSuccess()) {
            // Split or predicates to union all so can be used by mv rewrite to choose the best sort key indexes.
            // TODO: support adaptive for or-predicates to union all.
            if (SplitScanORToUnionRule.isForceRewrite()) {
                scheduler.rewriteOnce(tree, rootTaskContext, SplitScanORToUnionRule.getInstance());
            }

            OptimizerTraceUtil.logOptExpression("before MaterializedViewRule:\n%s", tree);
            tree = new MaterializedViewRule().transform(tree, context).get(0);
            OptimizerTraceUtil.logOptExpression("after MaterializedViewRule:\n%s", tree);

            deriveLogicalProperty(tree);
        }

        scheduler.rewriteDownTop(tree, rootTaskContext, OnPredicateMoveAroundRule.INSTANCE);
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PUSH_DOWN_PREDICATE_RULES);
        scheduler.rewriteIterative(tree, rootTaskContext, new PartitionColumnMinMaxRewriteRule());
        scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.PARTITION_PRUNE_RULES);
        scheduler.rewriteIterative(tree, rootTaskContext, new RewriteMultiDistinctRule());
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PUSH_DOWN_PREDICATE_RULES);
        scheduler.rewriteOnce(tree, rootTaskContext, new PushDownJoinOnExpressionToChildProject());
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PRUNE_EMPTY_OPERATOR_RULES);
        scheduler.rewriteIterative(tree, rootTaskContext, new CTEProduceAddProjectionRule());
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PRUNE_PROJECT_RULES);
        pruneInlinedViewPlan(tree, rootTaskContext, requiredColumns);

        // ArrayDistinctAfterAggRule must run before pushDownAggregation,
        // because push down agg won't have array_distinct project
        if (sessionVariable.getEnableArrayDistinctAfterAggOpt()) {
            scheduler.rewriteOnce(tree, rootTaskContext, new ArrayDistinctAfterAggRule());
        }

        rewriteDistinctInnerJoinToDistinctSemi(scheduler, tree, rootTaskContext);

        tree = pushDownAggregation(tree, rootTaskContext, requiredColumns);
        scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.MERGE_LIMIT_RULES);

        CTEUtils.collectCteOperators(tree, context);
        // inline CTE if consume use once
        while (cteContext.hasInlineCTE()) {
            scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.INLINE_CTE_RULES);
            CTEUtils.collectCteOperators(tree, context);
        }

        // Rewrite the jsonpath in META-SCAN
        scheduler.rewriteOnce(tree, rootTaskContext, JsonPathRewriteRule.createForMetaScan());

        scheduler.rewriteIterative(tree, rootTaskContext, new MergeTwoProjectRule());
        scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.META_SCAN_REWRITE_RULES);
        // A CTE anchor only returns its right child, a projection that MergeProjectWithChildRule adds to it would be
        // ignored. PRUNE_PROJECT_RULES does not push down a project if there is a limit between it and the anchor.
        scheduler.rewriteIterative(tree, rootTaskContext, new PushDownProjectToCTEAnchorRule());
        scheduler.rewriteIterative(tree, rootTaskContext, new MergeTwoProjectRule());
        scheduler.rewriteOnce(tree, rootTaskContext, new PartitionColumnValueOnlyOnScanRule());
        // before MergeProjectWithChildRule, after INLINE_CTE and MergeApplyWithTableFunction
        scheduler.rewriteIterative(tree, rootTaskContext, RewriteUnnestBitmapRule.getInstance());
        // After this rule, we shouldn't generate logical project operator
        scheduler.rewriteIterative(tree, rootTaskContext, new MergeProjectWithChildRule());
        scheduler.rewriteOnce(tree, rootTaskContext, new EliminateSortColumnWithEqualityPredicateRule());
        scheduler.rewriteOnce(tree, rootTaskContext, new PushDownTopNBelowAIProjectRule());
        scheduler.rewriteOnce(tree, rootTaskContext, new PushDownTopNBelowOuterJoinRule());
        // intersect rewrite depend on statistics
        Utils.calculateStatistics(tree, rootTaskContext.getOptimizerContext());
        scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.INTERSECT_REWRITE_RULES);
        scheduler.rewriteIterative(tree, rootTaskContext, new RemoveAggregationFromAggTable());

        scheduler.rewriteOnce(tree, rootTaskContext, SplitScanORToUnionRule.getInstance());
        scheduler.rewriteOnce(tree, rootTaskContext, new PushDownTopNBelowUnionRule());
        scheduler.rewriteOnce(tree, rootTaskContext, new SplitTopNAggregateRule());

        // rule based materialized view rewrite
        ruleBasedMaterializedViewRewriteStage2(tree, rootTaskContext, requiredColumns);
        if (needsInlinedViewPruning) {
            pruneInlinedViewPlan(tree, rootTaskContext, requiredColumns);
            // Late pruning separates projects after the final project-merge pass. Fold them back
            // so joins inside expanded views remain visible to join reordering in the memo.
            scheduler.rewriteIterative(tree, rootTaskContext, new MergeTwoProjectRule());
            scheduler.rewriteIterative(tree, rootTaskContext, new MergeProjectWithChildRule());
        }

        // =============================== Rules after the MV rewrite ===============================
        scheduler.rewriteOnce(tree, rootTaskContext, JsonPathRewriteRule.createForOlapScan());
        scheduler.rewriteOnce(tree, rootTaskContext, VariantPathRewriteRule.createForIcebergScan());
        scheduler.rewriteIterative(tree, rootTaskContext, new RewriteMinMaxByMonotonicFunctionRule());
        scheduler.rewriteOnce(tree, rootTaskContext, RewriteSimpleAggToHDFSScanRule.SCAN_NO_PROJECT);
        // NOTE: This rule should be after MV Rewrite because MV Rewrite cannot handle
        // select count(distinct c) from t group by a, b
        // if this rule has applied before MV.
        scheduler.rewriteOnce(tree, rootTaskContext, new GroupByCountDistinctRewriteRule());

        scheduler.rewriteOnce(tree, rootTaskContext, new DeriveRangeJoinPredicateRule());
        scheduler.rewriteOnce(tree, rootTaskContext, UnionToValuesRule.getInstance());

        scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.VECTOR_REWRITE_RULES);

        scheduler.rewriteOnce(tree, rootTaskContext, SplitJoinORToUnionRule.getInstance());
        // this rule should be after mv
        // @TODO: it can also be applied to other table scan operator
        if (context.getSessionVariable().isEnableScanPredicateExprReuse()) {
            scheduler.rewriteOnce(tree, rootTaskContext, PullUpScanPredicateRule.OLAP_SCAN);
        }

        tree = SimplifyCaseWhenPredicateRule.INSTANCE.rewrite(tree, rootTaskContext);
        deriveLogicalProperty(tree);

        // TODO(packy92)
        //  The tree-based rewriting rules in RBO may modify the child node but not update the
        //  parent node, resulting in the statistical cache calculated by the previous rules
        //  not being refreshed, which may affect the calculation of statistical information in memo.
        //  Just clear it before into memo.
        tree.getInputs().get(0).clearStatsAndInitOutputInfo();
        return tree.getInputs().get(0);
    }

    private void rewriteGroupingSets(OptExpression tree, TaskContext rootTaskContext, SessionVariable sessionVariable) {
        if (sessionVariable.isEnableRewriteGroupingsetsToUnionAll()) {
            scheduler.rewriteIterative(tree, rootTaskContext, new RewriteGroupingSetsByCTERule());
        }
        if (sessionVariable.isCboPushDownGroupingSet()) {
            // Iterative, not once: the rule's own output matches its pattern again, so re-applying it
            // peels one more grouping set and builds the next level of the rollup cascade. The rule's
            // own guards bound this - it stops when the repeat is down to 3 grouping sets, when a
            // level would peel no key (CUBE and other non-prefix-nested sets), or at
            // cbo_push_down_groupingset_cascade_level.
            scheduler.rewriteIterative(tree, rootTaskContext, new PushDownAggregateGroupingSetsRule());
        }
    }

    private void pruneInlinedViewPlan(OptExpression tree, TaskContext rootTaskContext, ColumnRefSet requiredColumns) {
        if (!needsInlinedViewPruning) {
            return;
        }
        // Re-optimize expanded views after CTE predicate and limit pushdown. Removing unused operators first
        // exposes the valid predicate-pushdown paths; then prune columns no longer needed above the filters.
        new SeparateProjectRule().rewrite(tree, rootTaskContext);
        deriveLogicalProperty(tree);
        rootTaskContext.setRequiredColumns(requiredColumns.clone());
        scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.PRUNE_COLUMNS_RULES);
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PRUNE_EMPTY_OPERATOR_RULES);
        // Builders replace scan instances during pushdown. All column identities remain stable,
        // so use them to recognize unchanged scans and retain their existing partition pruning.
        Map<ColumnRefSet, ScalarOperator> scanPredicates = new HashMap<>();
        for (var scan : MvUtils.getScanOperator(tree)) {
            ScalarOperator predicate = scan.getPredicate();
            scanPredicates.put(new ColumnRefSet(scan.getColumnMetaToColRefMap().values()),
                    predicate == null ? null : predicate.clone());
        }
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PUSH_DOWN_PREDICATE_RULES);
        refreshPartitionPruningAfterPredicatePushdown(tree, rootTaskContext, scanPredicates);
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PRUNE_EMPTY_OPERATOR_RULES);
        rootTaskContext.setRequiredColumns(requiredColumns.clone());
        scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.PRUNE_COLUMNS_RULES);
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PRUNE_EMPTY_OPERATOR_RULES);
        tree.clearStatsAndInitOutputInfo();
        deriveLogicalProperty(tree);
        needsInlinedViewPruning = false;
    }

    private void refreshPartitionPruningAfterPredicatePushdown(OptExpression tree,
                                                               TaskContext rootTaskContext) {
        // UNION compensation can change partition coverage as well as predicates.
        refreshPartitionPruningAfterPredicatePushdown(tree, rootTaskContext, null);
    }

    private void refreshPartitionPruningAfterPredicatePushdown(OptExpression tree,
                                                               TaskContext rootTaskContext,
                                                               Map<ColumnRefSet, ScalarOperator> previousPredicates) {
        // View plans and MV rewrites can push predicates into scans that were pruned earlier.
        // Reset the marker so external scans rebuild ScanOperatorPredicates from the new predicates;
        // the fragment builder consumes those classified predicates, not scan.getPredicate().
        for (var scan : MvUtils.getScanOperator(tree)) {
            ColumnRefSet columns = new ColumnRefSet(scan.getColumnMetaToColRefMap().values());
            if (previousPredicates == null || !previousPredicates.containsKey(columns)
                    || !Objects.equals(previousPredicates.get(columns), scan.getPredicate())) {
                scan.resetOpRuleBit(OP_PARTITION_PRUNED);
            }
        }
        scheduler.rewriteIterative(tree, rootTaskContext, RuleSet.PARTITION_PRUNE_RULES);
    }

    // for single scan node, to make sure we can rewrite
    private boolean viewBasedMvRuleRewrite(OptExpression tree, TaskContext rootTaskContext) {
        QueryMaterializationContext queryMaterializationContext = context.getQueryMaterializationContext();
        Preconditions.checkArgument(queryMaterializationContext != null);
        if (queryMaterializationContext.getQueryOptPlanWithView() == null ||
                CollectionUtils.isEmpty(queryMaterializationContext.getQueryViewScanOps())) {
            return false;
        }

        boolean isRewrittenSuccess = false;
        try (Timer ignored = Tracers.watchScope("MVViewRewrite")) {
            OptimizerTraceUtil.logMVRewriteRule("VIEW_BASED_MV_REWRITE", "try VIEW_BASED_MV_REWRITE");
            // Clone the tree to avoid modifying the original tree stored in QueryMaterializationContext
            OptExpression treeWithView = MvUtils.cloneExpression(queryMaterializationContext.getQueryOptPlanWithView());
            // Derive logical property for the cloned tree to ensure it has complete metadata
            MvUtils.deriveLogicalProperty(treeWithView);
            OptimizerTraceUtil.logOptExpression("before ViewBasedMvRuleRewrite:\n%s", tree);
            // should add a LogicalTreeAnchorOperator for rewrite
            treeWithView = OptExpression.create(new LogicalTreeAnchorOperator(), treeWithView);
            if (mvRewriteStrategy.enableMultiTableRewrite) {
                scheduler.rewriteIterative(treeWithView, rootTaskContext, RuleSet.MULTI_TABLE_MV_REWRITE_RULES);
            }
            if (mvRewriteStrategy.enableSingleTableRewrite) {
                scheduler.rewriteIterative(treeWithView, rootTaskContext, RuleSet.SINGLE_TABLE_MV_REWRITE_RULES);
            }

            List<Operator> leftViewScanOperators = Lists.newArrayList();
            MvUtils.collectViewScanOperator(treeWithView, leftViewScanOperators);
            List<LogicalViewScanOperator> origQueryViewScanOperators =
                    queryMaterializationContext.getQueryViewScanOps();
            if (leftViewScanOperators.size() < origQueryViewScanOperators.size()) {
                // replace original tree plan
                tree.setChild(0, treeWithView.inputAt(0));
                deriveLogicalProperty(tree);

                // if there are view scan operator left, we should replace it back to original plans
                isRewrittenSuccess = leftViewScanOperators.isEmpty();
                if (!isRewrittenSuccess) {
                    MvUtils.replaceLogicalViewScanOperator(tree);
                    needsInlinedViewPruning = true;
                    // Expanded views carry explicit Projects, but the MV rewrite rules that follow expect projections
                    // attached to their operators. Merge them so that column pruning there keeps the input columns.
                    deriveLogicalProperty(tree);
                    scheduler.rewriteIterative(tree, rootTaskContext, new MergeTwoProjectRule());
                    scheduler.rewriteIterative(tree, rootTaskContext, new MergeProjectWithChildRule());
                }
            }
            OptimizerTraceUtil.logMVRewriteRule("VIEW_BASED_MV_REWRITE", "original view scans size: {}, " +
                    "left view scans size: {}", origQueryViewScanOperators.size(), leftViewScanOperators.size());
            OptimizerTraceUtil.logOptExpression("after ViewBasedMvRuleRewrite:\n%s", tree);
        } catch (Exception e) {
            OptimizerTraceUtil.logMVRewriteRule("VIEW_BASED_MV_REWRITE",
                    "single table view based mv rule rewrite failed.", e);
        }
        return isRewrittenSuccess;
    }

    private OptExpression rewriteAndValidatePlan(
            OptExpression tree,
            TaskContext rootTaskContext) {
        OptExpression result = logicalRuleRewrite(tree, rootTaskContext);
        OptExpressionValidator validator = new OptExpressionValidator();
        validator.validate(result);
        return result;
    }

    private OptExpression pushDownAggregation(OptExpression tree, TaskContext rootTaskContext,
                                              ColumnRefSet requiredColumns) {
        boolean pushDistinctBelowWindowFlag = false;
        boolean pushDistinct = false;
        boolean pushAggFlag = false;
        boolean joinReorder = false;
        if (context.getSessionVariable().isCboPushDownDistinctBelowWindow()) {
            // TODO(by satanson): in future, PushDownDistinctAggregateRule and PushDownAggregateRule should be
            //  fused one rule to tackle with all scenarios of agg push-down.
            PushDownDistinctAggregateRule rule = new PushDownDistinctAggregateRule(rootTaskContext);
            tree = rule.rewrite(tree, rootTaskContext);
            pushDistinctBelowWindowFlag = rule.getRewriter().hasRewrite();
        }

        if (context.getSessionVariable().getCboPushDownAggregateMode() != -1) {
            boolean hasAgg = Util.getStream(tree).anyMatch(op -> op instanceof LogicalAggregationOperator);
            if (hasAgg && context.getSessionVariable().isCboPushDownAggregateOnBroadcastJoin()) {
                if (pushDistinctBelowWindowFlag) {
                    deriveLogicalProperty(tree);
                }
                // Reorder joins before applying PushDownAggregateRule to better decide where to push down aggregator.
                // For example, do not push down a not very efficient aggregator below a very small broadcast join.
                logicalJoinReorder(tree, rootTaskContext);
                joinReorder = true;
            }

            if (hasAgg) {
                PushDownAggregateRule rule = new PushDownAggregateRule(rootTaskContext);
                rule.getRewriter().collectRewriteContext(tree);
                if (rule.getRewriter().isNeedRewrite()) {
                    pushAggFlag = true;
                    tree = rule.rewrite(tree, rootTaskContext);
                }
            }
        }

        if (context.getSessionVariable().getSemiJoinDeduplicateMode() !=
                SemiJoinDeduplicateRule.DISABLE_PUSH_DOWN_DISTINCT) {
            // if agg push down, we need to call derive firstly
            if (pushAggFlag || pushDistinctBelowWindowFlag) {
                deriveLogicalProperty(tree);
            }
            // if join reorder is not done, we need to do it here, because we need the join's shape to better decide where to push down distinct.
            if (!joinReorder && context.getSessionVariable().isEnableJoinReorderBeforeDeduplicate()) {
                logicalJoinReorder(tree, rootTaskContext);
            }
            SemiJoinDeduplicateRule rule = new SemiJoinDeduplicateRule();
            tree = rule.rewrite(tree, rootTaskContext);
            pushDistinct = rule.hasRewrite();
        }

        if (pushDistinctBelowWindowFlag || pushDistinct || pushAggFlag) {
            deriveLogicalProperty(tree);
            rootTaskContext.setRequiredColumns(requiredColumns.clone());
            scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.PRUNE_COLUMNS_RULES);
            scheduler.rewriteIterative(tree, rootTaskContext, new PruneEmptyWindowRule());
            scheduler.rewriteOnce(tree, rootTaskContext, EliminateAggRule.getInstance());
            scheduler.rewriteOnce(tree, rootTaskContext, EliminateAggFunctionRule.getInstance());
        }

        return tree;
    }

    private void logicalJoinReorder(OptExpression tree, TaskContext rootTaskContext) {
        scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.PARTITION_PRUNE_RULES);
        scheduler.rewriteIterative(tree, rootTaskContext, new MergeTwoProjectRule());
        scheduler.rewriteIterative(tree, rootTaskContext, new MergeProjectWithChildRule(false));
        CTEUtils.collectForceCteStatisticsOutsideMemo(tree, context);
        deriveLogicalProperty(tree);
        tree = new ReorderJoinRule().rewrite(tree, JoinReorderFactory.createJoinReorderAdaptive(), context);
        tree = new SeparateProjectRule().rewrite(tree, rootTaskContext);
        deriveLogicalProperty(tree);
        Utils.calculateStatistics(tree, context);
    }

    private void skewJoinOptimize(OptExpression tree, TaskContext rootTaskContext) {
        if (context.getSessionVariable().isEnableStatsToOptimizeSkewJoin()) {
            // merge projects before calculate statistics
            scheduler.rewriteOnce(tree, rootTaskContext, new MergeTwoProjectRule());
            Utils.calculateStatistics(tree, rootTaskContext.getOptimizerContext());
        }
        scheduler.rewriteOnce(tree, rootTaskContext, new SkewJoinOptimizeRule());
    }

    private OptExpression pruneSubfield(OptExpression tree, TaskContext rootTaskContext, ColumnRefSet requiredColumns) {
        if (!context.getSessionVariable().isCboPruneSubfield()) {
            return tree;
        }

        PushDownSubfieldRule pushDownRule = new PushDownSubfieldRule();
        tree = pushDownRule.rewrite(tree, rootTaskContext);

        if (pushDownRule.hasRewrite()) {
            rootTaskContext.setRequiredColumns(requiredColumns.clone());
            scheduler.rewriteOnce(tree, rootTaskContext, RuleSet.PRUNE_COLUMNS_RULES);
        }
        scheduler.rewriteOnce(tree, rootTaskContext, new PruneSubfieldRule());
        deriveLogicalProperty(tree);
        return tree;
    }

    private OptExpression convertDistinctAggOverWindowToNullSafeEqualJoin(OptExpression tree,
                                                                          TaskContext rootTaskContext) {
        if (!rootTaskContext.getOptimizerContext().getSessionVariable().isEnableDistinctAggOverWindow()) {
            return tree;
        }
        if (Util.getStream(tree).noneMatch(op -> op instanceof LogicalWindowOperator)) {
            return tree;
        }
        scheduler.rewriteIterative(tree, rootTaskContext, new MergeTwoProjectRule());
        scheduler.rewriteIterative(tree, rootTaskContext, new MergeProjectWithChildRule(false));
        deriveLogicalProperty(tree);
        DistinctAggregationOverWindowRule rule = new DistinctAggregationOverWindowRule();
        tree = rule.rewrite(tree, rootTaskContext);
        deriveLogicalProperty(tree);
        tree = new SeparateProjectRule().rewrite(tree, rootTaskContext);
        deriveLogicalProperty(tree);
        return tree;
    }

    void memoOptimize(ConnectContext connectContext, Memo memo, TaskContext rootTaskContext) {
        context.setInMemoPhase(true);
        OptExpression tree = memo.getRootGroup().extractLogicalTree();
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        CTEUtils.collectCteOperators(tree, context);
        // add CboTablePruneRule
        if (Utils.countJoinNodeSize(tree, CboTablePruneRule.JOIN_TYPES) < 10 &&
                sessionVariable.isEnableCboTablePrune()) {
            context.getRuleSet().addCboTablePruneRule();
        }
        // Join reorder
        int innerCrossJoinNode = Utils.countJoinNodeSize(tree, JoinOperator.innerCrossJoinSet());
        if (!sessionVariable.isDisableJoinReorder() && innerCrossJoinNode < sessionVariable.getCboMaxReorderNode()) {
            if (innerCrossJoinNode > sessionVariable.getCboMaxReorderNodeUseExhaustive()) {
                CTEUtils.collectForceCteStatistics(memo, context);

                OptimizerTraceUtil.logOptExpression("before ReorderJoinRule:\n%s", tree);
                new ReorderJoinRule().transform(tree, context);
                OptimizerTraceUtil.logOptExpression("after ReorderJoinRule:\n%s", tree);

                context.getRuleSet().addJoinCommutativityWithoutInnerRule();
            } else {
                if (Utils.countJoinNodeSize(tree, JoinOperator.semiAntiJoinSet()) <
                        sessionVariable.getCboMaxReorderNodeUseExhaustive()) {
                    context.getRuleSet().getTransformRules().add(JoinLeftAsscomRule.INNER_JOIN_LEFT_ASSCOM_RULE);
                }
                context.getRuleSet().addJoinTransformationRules();
            }
        }

        if (!sessionVariable.isDisableJoinReorder() && sessionVariable.isEnableOuterJoinReorder()
                && Utils.capableOuterReorder(tree, sessionVariable.getCboReorderThresholdUseExhaustive())) {
            context.getRuleSet().addOuterJoinTransformationRules();
        }

        // Legacy MV planner mode is inert, so use the normal join implementation rules unconditionally.
        String joinImplementationMode = connectContext.getSessionVariable().getJoinImplementationMode();
        if ("merge".equalsIgnoreCase(joinImplementationMode)) {
            context.getRuleSet().addMergeJoinImplementationRule();
        } else if ("hash".equalsIgnoreCase(joinImplementationMode)) {
            context.getRuleSet().addHashJoinImplementationRule();
        } else if ("nestloop".equalsIgnoreCase(joinImplementationMode)) {
            context.getRuleSet().addNestLoopJoinImplementationRule();
        } else {
            context.getRuleSet().addAutoJoinImplementationRule();
        }

        if (mvRewriteStrategy.enableCBOBasedMvRewrite && mvRewriteStrategy.enableMultiTableRewrite) {
            context.getRuleSet().addSingleTableMvRewriteRule();
            context.getRuleSet().addMultiTableMvRewriteRule();
        }

        scheduler.pushTask(new OptimizeGroupTask(rootTaskContext, memo.getRootGroup()));
        scheduler.executeTasks(rootTaskContext);
    }

    private OptExpression physicalRuleRewrite(ConnectContext connectContext, TaskContext rootTaskContext,
                                              OptExpression result) {
        Preconditions.checkState(result.getOp().isPhysical());
        int planCount = result.getPlanCount();

        // Since there may be many different plans in the logic phase, it's possible
        // that this switch can't turned on after logical optimization, so we only determine
        // whether the PreAggregate can be turned on in the final
        result = new PreAggregateTurnOnRule().rewrite(result, rootTaskContext);

        // Rewrite Exchange on top of Sort to Final Sort
        result = new ExchangeSortToMergeRule().rewrite(result, rootTaskContext);
        result = new PruneAggregateNodeRule().rewrite(result, rootTaskContext);
        result = new PruneShuffleDistributionNodeRule().rewrite(result, rootTaskContext);
        result = new PruneShuffleColumnRule().rewrite(result, rootTaskContext);
        result = new PhysicalDistributionAggOptRule().rewrite(result, rootTaskContext);
        result = new LowCardinalityRewriteRule().rewrite(result, rootTaskContext);
        result = new ApplyMinMaxStatisticRule().rewrite(result, rootTaskContext);
        // Put before ScalarOperatorsReuseRule
        result = new PruneSubfieldsForComplexType().rewrite(result, rootTaskContext);
        result = new InlineCteProjectPruneRule().rewrite(result, rootTaskContext);
        // Must run right before ScalarOperatorsReuseRule, which evaluates the shared parse_json once
        result = new ShareJsonParseRule().rewrite(result, rootTaskContext);
        // This rule should be last
        result = new ScalarOperatorsReuseRule().rewrite(result, rootTaskContext);
        // Reorder predicates
        result = new PredicateReorderRule(rootTaskContext.getOptimizerContext().getSessionVariable()).rewrite(result,
                rootTaskContext);
        result = new ExtractAggregateColumn().rewrite(result, rootTaskContext);
        result = new JoinLocalShuffleRule().rewrite(result, rootTaskContext);

        result = new PushDownNonGroupedAggregateBelowUnion().rewrite(result, rootTaskContext);

        // This must be put at last of the optimization. Because wrapping reused ColumnRefOperator with CloneOperator
        // too early will prevent it from certain optimizations that depend on the equivalence of the ColumnRefOperator.
        result = new CloneDuplicateColRefRule().rewrite(result, rootTaskContext);

        // set a subfield expr copy flag
        if (rootTaskContext.getOptimizerContext().getSessionVariable().getEnableSubfieldNoCopy()) {
            result = new SubfieldExprNoCopyRule().rewrite(result, rootTaskContext);
        }

        result = new AddIndexOnlyPredicateRule().rewrite(result, rootTaskContext);
        result = new DataCachePopulateRewriteRule(connectContext).rewrite(result, rootTaskContext);
        result = new EliminateOveruseColumnAccessPathRule().rewrite(result, rootTaskContext);
        result = new RemoveUselessScanOutputPropertyRule().rewrite(result, rootTaskContext);
        // Must run before GlobalLateMaterializationRewriter: FETCH writes target slots directly
        // from storage, so any post-MV-rewrite Projection whose output nullable is narrower than
        // its input nullable must be widened first.
        result = new WidenProjectionNullableRule().rewrite(result, rootTaskContext);
        result = new GlobalLateMaterializationRewriter().rewrite(result, context);

        result.setPlanCount(planCount);
        return result;
    }

    private OptExpression dynamicRewrite(ConnectContext connectContext, TaskContext rootTaskContext,
                                         OptExpression result) {
        if (rootTaskContext.getOptimizerContext().getSessionVariable().isEnableOptimizerSkewJoinOptimizeV2()) {
            result = new MarkParentRequiredDistributionRule(false).rewrite(result, rootTaskContext);
            result = new SkewShuffleJoinEliminationRule().rewrite(result, rootTaskContext);
        }

        result = new MarkParentRequiredDistributionRule(true).rewrite(result, rootTaskContext);
        result = new ApplyTuningGuideRule(connectContext).rewrite(result, rootTaskContext);

        OperatorTuningGuides.OptimizedRecord optimizedRecord = PlanTuningAdvisor.getInstance()
                .getOptimizedRecord(context.getQueryId());
        if (optimizedRecord != null) {
            Tracers.record(Tracers.Module.BASE, "DynamicApplyTuningGuides", optimizedRecord.getExplainString());
        }
        return result;
    }

    /**
     * Extract the lowest cost physical operator tree from memo
     *
     * @param requiredProperty the required physical property from sql or groupExpression
     * @param rootGroup        the current group to find the lowest cost physical operator
     * @return the lowest cost physical operator for this query
     */
    private OptExpression extractBestPlan(PhysicalPropertySet requiredProperty,
                                          Group rootGroup) {
        GroupExpression groupExpression = rootGroup.getBestExpression(requiredProperty);
        if (groupExpression == null) {
            String msg = "no executable plan for this sql. group: %s. required property: %s";
            throw new IllegalArgumentException(String.format(msg, rootGroup, requiredProperty));
        }
        List<PhysicalPropertySet> inputProperties = groupExpression.getInputProperties(requiredProperty);

        List<OptExpression> childPlans = Lists.newArrayList();
        for (int i = 0; i < groupExpression.arity(); ++i) {
            OptExpression childPlan = extractBestPlan(inputProperties.get(i), groupExpression.inputAt(i));
            childPlans.add(childPlan);
        }

        OptExpression expression = OptExpression.create(groupExpression.getOp(),
                childPlans);
        // record inputProperties at optExpression, used for planFragment builder to determine join type
        expression.setRequiredProperties(inputProperties);
        expression.setStatistics(groupExpression.getGroup().getStatistics());
        expression.setCost(groupExpression.getCost(requiredProperty));
        expression.setOutputProperty(requiredProperty);

        // When build plan fragment, we need the output column of logical property
        expression.setLogicalProperty(rootGroup.getLogicalProperty());
        return expression;
    }

    private List<PhysicalOlapScanOperator> collectAllPhysicalOlapScanOperators(OptExpression tree) {
        List<PhysicalOlapScanOperator> list = Lists.newArrayList();
        Utils.extractOperator(tree, list, op -> op instanceof PhysicalOlapScanOperator);
        return list;
    }
}
