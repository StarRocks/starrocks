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
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.optimizer.ExpressionContext;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.rule.RuleType;
import com.starrocks.sql.optimizer.rule.join.ReorderJoinRule;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.StatisticsCalculator;

import java.util.List;

public class InnerToSemiRule extends TransformationRule {

    // Whether the memo optimization can still commute inner joins, so that an output side that is the left child
    // now can become the broadcast right child later.
    private final boolean canCommuteInnerJoin;

    public InnerToSemiRule(boolean canCommuteInnerJoin) {
        super(RuleType.TF_INNER_TO_SEMI, Pattern.create(OperatorType.LOGICAL_AGGR, OperatorType.PATTERN_MULTIJOIN));
        this.canCommuteInnerJoin = canCommuteInnerJoin;
    }

    // Same condition under which the memo optimization registers the join commutativity rules.
    public static boolean canCommuteInnerJoin(OptExpression tree, OptimizerContext context) {
        SessionVariable sessionVariable = context.getSessionVariable();
        return !sessionVariable.isDisableJoinReorder() &&
                Utils.countJoinNodeSize(tree, JoinOperator.innerCrossJoinSet()) < sessionVariable.getCboMaxReorderNode();
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {
        LogicalAggregationOperator logicalAggregationOperator = (LogicalAggregationOperator) input.getOp();
        // support distinct on multi join node
        if (logicalAggregationOperator.getAggregations() != null &&
                !logicalAggregationOperator.getAggregations().isEmpty()) {
            return Lists.newArrayList(input);
        }

        // here we borrow taskContext's requiredColumns to pass multi join node's output columns
        // and set it back when we are done
        ColumnRefSet columnRefSet = input.getChildOutputColumns(0);
        ColumnRefSet back = context.getTaskContext().getRequiredColumns();
        context.getTaskContext().setRequiredColumns(columnRefSet);

        OptExpression newChild = new ReorderJoinRule().rewriteForDistinctJoin(input.inputAt(0), context);
        context.getTaskContext().setRequiredColumns(back);

        newChild = rewriteInnerToSemi(newChild, context);
        input.setChild(0, newChild);

        return Lists.newArrayList(input);
    }

    private OptExpression rewriteInnerToSemi(OptExpression opt, OptimizerContext context) {
        // rewrite the multi join tree
        if (opt.getOp() instanceof LogicalJoinOperator joinOperator) {
            if (!joinOperator.getJoinHint().isEmpty() || joinOperator.getPredicate() != null) {
                return opt;
            }

            // only support inner->semi
            if (joinOperator.getJoinType() == JoinOperator.INNER_JOIN) {
                ColumnRefSet joinOpOutputCols;
                if (opt.getOp().getProjection() != null) {
                    // in this case, opt.getOutputColumns will return column output by projection
                    // instead of column output by join operator
                    joinOpOutputCols = opt.getOp().getProjection().getUsedColumns();
                } else {
                    joinOpOutputCols = opt.getOutputColumns();
                }

                List<OptExpression> children = opt.getInputs();
                long intersetChildNum =
                        children.stream().filter(child -> joinOpOutputCols.isIntersect(child.getOutputColumns()))
                                .count();
                if (intersetChildNum == 1) {
                    for (int i = 0; i < children.size(); i++) {
                        OptExpression child = children.get(i);

                        // if child's output doesn't intersect with parent
                        // which means this child is only used to filter the other child
                        if (!joinOpOutputCols.isIntersect(child.getOutputColumns())) {
                            if (shouldKeepInnerJoin(opt, children.get(1 - i), child, i == 0 || canCommuteInnerJoin, context)) {
                                break;
                            }
                            if (i == 0) {
                                joinOperator = new LogicalJoinOperator(JoinOperator.RIGHT_SEMI_JOIN,
                                        joinOperator.getOnPredicate());
                            } else {
                                joinOperator = new LogicalJoinOperator(JoinOperator.LEFT_SEMI_JOIN,
                                        joinOperator.getOnPredicate());
                            }

                            if (opt.getOp().getProjection() != null) {
                                joinOperator.setProjection(opt.getOp().getProjection());
                            }

                            opt = OptExpression.create(joinOperator, opt.getInputs());

                            break;
                        }
                    }
                }
                for (int i = 0; i < opt.getInputs().size(); i++) {
                    opt.getInputs().set(i, rewriteInnerToSemi(opt.getInputs().get(i), context));
                }
            }
        }

        return opt;
    }

    // A semi join keeps the output side on its build side, and a build side whose rows are output cannot be
    // broadcast (each row would be emitted by every node). So when the filtering side is too large to broadcast,
    // the semi join has to shuffle it (and usually pre-aggregates every row of it first), while the inner join
    // could broadcast the small output side and push its runtime filter into the large side's scan. Keep the inner
    // join only in that case, and only if
    // - the output side can be the broadcast (right) child: either it already is, or the join can be commuted;
    // - the inner join does not multiply the filtering side: with few distinct join keys its output can be far
    //   larger than both inputs, while the semi join outputs at most the output side's rows.
    public static boolean shouldKeepInnerJoin(OptExpression join, OptExpression outputSide, OptExpression filterSide,
                                              boolean outputSideCanBeRight, OptimizerContext context) {
        if (!outputSideCanBeRight) {
            return false;
        }
        long broadcastRowLimit = context.getSessionVariable().getBroadcastRowCountLimit();
        double outputRows = estimateStatistics(outputSide, context).getOutputRowCount();
        double filterRows = estimateStatistics(filterSide, context).getOutputRowCount();
        if (outputRows > broadcastRowLimit || filterRows <= broadcastRowLimit) {
            return false;
        }
        return estimateStatistics(join, context).getOutputRowCount() <= filterRows;
    }

    private static Statistics estimateStatistics(OptExpression expr, OptimizerContext context) {
        if (expr.getStatistics() != null) {
            return expr.getStatistics();
        }
        for (OptExpression child : expr.getInputs()) {
            estimateStatistics(child, context);
        }
        ExpressionContext expressionContext = new ExpressionContext(expr);
        new StatisticsCalculator(expressionContext, context.getColumnRefFactory(), context).estimatorStats();
        expr.setStatistics(expressionContext.getStatistics());
        return expr.getStatistics();
    }
}
