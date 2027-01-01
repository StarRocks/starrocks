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

package com.starrocks.sql.optimizer.rule.transformation.materialization.compensation;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.starrocks.analysis.JoinOperator;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.Table;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptExpressionVisitor;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalFilterOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalUnionOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalValuesOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvPartitionCompensator;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;

import java.util.List;
import java.util.function.Predicate;

import static com.starrocks.sql.optimizer.OptimizerTraceUtil.logMVRewrite;
import static com.starrocks.sql.optimizer.operator.OpRuleBit.OP_PARTITION_PRUNED;

/**
 * Compensate the scan operator with the partition compensation.
 */
public class OptCompensator extends OptExpressionVisitor<OptExpression, Void> {
    private final OptimizerContext optimizerContext;
    private final MaterializedView mv;
    private final MVCompensation mvCompensation;

    // for olap table
    public OptCompensator(OptimizerContext optimizerContext,
                          MaterializedView mv,
                          MVCompensation mvCompensation) {
        this.optimizerContext = optimizerContext;
        this.mv = mv;
        this.mvCompensation = mvCompensation;
    }

    @Override
    public OptExpression visitLogicalTableScan(OptExpression optExpression, Void context) {
        LogicalScanOperator scanOperator = optExpression.getOp().cast();
        Table refBaseTable = scanOperator.getTable();
        if (!mvCompensation.isTableNeedCompensate(refBaseTable)) {
            return optExpression;
        }
        TableCompensation compensation = mvCompensation.getTableCompensation(refBaseTable);
        if (compensation.isNoCompensate()) {
            return optExpression;
        }
        if (MvPartitionCompensator.isSupportPartitionCompensate(refBaseTable)) {
            LogicalScanOperator newScanOperator = compensation.compensate(optimizerContext, mv, scanOperator);
            Preconditions.checkArgument(newScanOperator != null);
            // reset the partition prune flag to be pruned again.
            newScanOperator.resetOpRuleBit(OP_PARTITION_PRUNED);
            return OptExpression.create(newScanOperator);
        } else {
            return optExpression;
        }
    }

    @Override
    public OptExpression visit(OptExpression optExpression, Void context) {
        List<OptExpression> children = Lists.newArrayList();
        for (int i = 0; i < optExpression.arity(); ++i) {
            children.add(optExpression.inputAt(i).getOp().accept(this, optExpression.inputAt(i), null));
        }
        return OptExpression.create(optExpression.getOp(), children);
    }

    @Override
    public OptExpression visitLogicalUnion(OptExpression optExpression, Void context) {
        LogicalUnionOperator union = optExpression.getOp().cast();
        List<OptExpression> children = Lists.newArrayList();
        for (int i = 0; i < optExpression.arity(); ++i) {
            OptExpression child = optExpression.inputAt(i);
            if (isUnaffectedUnionBranch(child)) {
                // all rows of this branch are in the fresh mv partitions, reading it here would return them twice
                List<ColumnRefOperator> outputColumns = union.getChildOutputColumns().get(i).stream().distinct().toList();
                children.add(OptExpression.create(
                        new LogicalValuesOperator(Lists.newArrayList(outputColumns), Lists.newArrayList())));
            } else {
                children.add(child.getOp().accept(this, child, null));
            }
        }
        return OptExpression.create(union, children);
    }

    private boolean isUnaffectedUnionBranch(OptExpression branch) {
        return isUnaffectedUnionBranch(mv, branch, mvCompensation::isTableNeedCompensate);
    }

    private static boolean isUnaffectedUnionBranch(MaterializedView mv, OptExpression branch,
                                                   Predicate<Table> isRestricted) {
        return readsRefBaseTable(mv, branch) && !readsAny(branch, isRestricted);
    }

    private static boolean readsRefBaseTable(MaterializedView mv, OptExpression optExpression) {
        return readsAny(optExpression, mv.getRefBaseTablePartitionColumns().keySet()::contains);
    }

    private static boolean readsAny(OptExpression optExpression, Predicate<Table> predicate) {
        return MvUtils.getAllTables(optExpression).stream().anyMatch(predicate);
    }

    /**
     * Whether a ref base table is on the null-supplying side of an outer join. Once one of its partitions is dropped,
     * the rows of the other side that matched it have a null partition column, and no mv partition holds them.
     */
    public static boolean isRefBaseTableNullSupplied(MaterializedView mv, OptExpression mvQueryPlan) {
        if (mvQueryPlan.getOp() instanceof LogicalJoinOperator) {
            JoinOperator joinType = ((LogicalJoinOperator) mvQueryPlan.getOp()).getJoinType();
            if (((joinType.isLeftOuterJoin() || joinType.isFullOuterJoin()) && readsRefBaseTable(mv, mvQueryPlan.inputAt(1)))
                    || ((joinType.isRightOuterJoin() || joinType.isFullOuterJoin())
                    && readsRefBaseTable(mv, mvQueryPlan.inputAt(0)))) {
                return true;
            }
        }
        return mvQueryPlan.getInputs().stream().anyMatch(child -> isRefBaseTableNullSupplied(mv, child));
    }

    /**
     * Whether the partitions of the ref base tables alone decide which mv partitions hold rows. Only operators known to
     * keep that are accepted. Others can add a row to an mv partition without a base partition behind it, e.g. an
     * unmatched row of an outer join or the total of a rollup to the null partition.
     */
    private static boolean hasOnlyPartitionPreservingOps(OptExpression optExpression) {
        Operator op = optExpression.getOp();
        boolean isPreserving;
        if (op instanceof LogicalJoinOperator) {
            JoinOperator joinType = ((LogicalJoinOperator) op).getJoinType();
            isPreserving = joinType.isInnerJoin() || joinType.isCrossJoin();
        } else if (op instanceof LogicalAggregationOperator) {
            // an aggregation without group by returns a row even for an empty input
            isPreserving = !((LogicalAggregationOperator) op).getGroupingKeys().isEmpty();
        } else {
            isPreserving = op instanceof LogicalScanOperator || op instanceof LogicalFilterOperator
                    || op instanceof LogicalProjectOperator || op instanceof LogicalUnionOperator;
        }
        return isPreserving && optExpression.getInputs().stream().allMatch(OptCompensator::hasOnlyPartitionPreservingOps);
    }

    /**
     * Whether an mv partition holds no rows once all base partitions behind it are dropped.
     */
    public static boolean isEmptyWithoutBasePartitions(MaterializedView mv, OptExpression mvQueryPlan) {
        return hasOnlyPartitionPreservingOps(mvQueryPlan) && canRestrictToStalePartitions(mv, mvQueryPlan,
                mv.getRefBaseTablePartitionColumns()::containsKey);
    }

    /**
     * Restricting some ref base tables to their stale partitions restricts the output to the stale mv partitions as
     * long as every row is derived from them, as with an inner join. That does not hold for a union branch which reads
     * no ref base table, nor for the output side of an outer, semi or anti join which reads no restricted table: they
     * would return rows that the fresh mv partitions hold already.
     */
    private static boolean canRestrictToStalePartitions(MaterializedView mv, OptExpression optExpression,
                                                       Predicate<Table> isRestricted) {
        if (optExpression.getOp() instanceof LogicalUnionOperator) {
            long refBranches = optExpression.getInputs().stream().filter(child -> readsRefBaseTable(mv, child)).count();
            if (refBranches > 0 && refBranches < optExpression.arity()) {
                return false;
            }
            // an unaffected branch is skipped, which needs all of its rows to be in the fresh mv partitions
            return optExpression.getInputs().stream()
                    .allMatch(child -> isUnaffectedUnionBranch(mv, child, isRestricted) ? hasOnlyPartitionPreservingOps(child)
                            : canRestrictToStalePartitions(mv, child, isRestricted));
        }
        if (optExpression.getOp() instanceof LogicalJoinOperator && readsAny(optExpression, isRestricted)) {
            JoinOperator joinType = ((LogicalJoinOperator) optExpression.getOp()).getJoinType();
            boolean isLeftOutput = joinType.isLeftOuterJoin() || joinType.isLeftSemiAntiJoin() || joinType.isFullOuterJoin();
            boolean isRightOutput = joinType.isRightOuterJoin() || joinType.isRightSemiAntiJoin() || joinType.isFullOuterJoin();
            if ((isLeftOutput && !readsAny(optExpression.inputAt(0), isRestricted))
                    || (isRightOutput && !readsAny(optExpression.inputAt(1), isRestricted))) {
                return false;
            }
        }
        return optExpression.getInputs().stream().allMatch(child -> canRestrictToStalePartitions(mv, child, isRestricted));
    }

    /**
     * Get the compensation plan for the mv.
     * @param mv the mv to compensate
     * @param mvCompensation the compensations for the mv, including ref base table's compensations
     * @param optExpression query plan with the ref base table
     * @return the compensation plan for the mv, or null if the plan cannot be restricted to the stale mv partitions
     */
    public static OptExpression getMVCompensatePlan(OptimizerContext optimizerContext,
                                                    MaterializedView mv,
                                                    MVCompensation mvCompensation,
                                                    OptExpression optExpression) {
        OptCompensator scanOperatorCompensator = new OptCompensator(optimizerContext, mv, mvCompensation);
        if (!canRestrictToStalePartitions(mv, optExpression, mvCompensation::isTableNeedCompensate)) {
            logMVRewrite(mv.getName(), "The mv's plan cannot be restricted to the stale mv partitions");
            return null;
        }
        return optExpression.getOp().accept(scanOperatorCompensator, optExpression, null);
    }
}