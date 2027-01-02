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

package com.starrocks.sql.optimizer.rewrite;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.optimizer.JoinHelper;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.OperatorBuilderFactory;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.logical.LogicalFilterOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import org.apache.commons.collections4.CollectionUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

public class JoinPredicatePushdown {
    // is it on predicate or normal predicate
    private final boolean isOnPredicate;

    // store predicate in new LogicalFilterOperator or directly in child operator
    // if true, add the pushdown predicate directly into child operator,
    // or add the predicates into new LogicalFilterOperator
    private final boolean directToChild;

    private final ColumnRefFactory columnRefFactory;

    private OptExpression joinOptExpression;

    private final List<ScalarOperator> leftPushDown;
    private final List<ScalarOperator> rightPushDown;

    private final OptimizerContext optimizerContext;

    public JoinPredicatePushdown(
            OptExpression joinOptExpression, boolean isOnPredicate, boolean directToChild,
            ColumnRefFactory columnRefFactory, OptimizerContext optimizerContext) {
        this.joinOptExpression = joinOptExpression;
        this.isOnPredicate = isOnPredicate;
        this.directToChild = directToChild;
        this.columnRefFactory = columnRefFactory;
        this.leftPushDown = Lists.newArrayList();
        this.rightPushDown = Lists.newArrayList();
        this.optimizerContext = optimizerContext;
    }

    public OptExpression pushdown(ScalarOperator predicateToPush) {
        Preconditions.checkState(joinOptExpression.getOp() instanceof LogicalJoinOperator);
        if (isOnPredicate) {
            predicateToPush = rewriteNullAwareAntiJoin(predicateToPush);
        }
        ScalarOperator derivedPredicate = predicateDerive(predicateToPush);
        return pushDownPredicate(derivedPredicate);
    }

    /**
     * A null aware left anti join needs an equality of NOT IN that uses both children as join key. The comparison uses
     * only one child, or none, if one side of it is a constant: 2 NOT IN (select b from r where r.k = l.k).
     * <p>
     * A row of the subquery removes the outer row if no comparison is false for it. So a comparison `p` that is not a
     * key is replaced by `p OR p IS NULL`. If no key is left, the correlated equalities are the keys of an ordinary
     * left anti join. Without them it stays a null aware nested loop join.
     */
    private ScalarOperator rewriteNullAwareAntiJoin(ScalarOperator onPredicate) {
        LogicalJoinOperator join = joinOptExpression.getOp().cast();
        if (!join.getJoinType().isNullAwareLeftAntiJoin()) {
            return onPredicate;
        }
        List<ScalarOperator> conjuncts = Utils.extractConjuncts(onPredicate);
        List<BinaryPredicateOperator> equalities = JoinHelper.getEqualsPredicate(
                joinOptExpression.inputAt(0).getOutputColumns(), joinOptExpression.inputAt(1).getOutputColumns(), conjuncts);
        if (equalities.isEmpty()) {
            return onPredicate;
        }

        boolean hasNullAwareKey = equalities.stream().anyMatch(p -> !p.isCorrelated());
        ScalarOperatorRewriter rewriter = new ScalarOperatorRewriter();
        List<ScalarOperator> newConjuncts = Lists.newArrayList();
        for (ScalarOperator conjunct : conjuncts) {
            if (conjunct.isJoinDerived() && !equalities.contains(conjunct)) {
                ScalarOperator notFalse = rewriter.rewrite(
                        Utils.compoundOr(conjunct, new IsNullPredicateOperator(false, conjunct.clone())),
                        ScalarOperatorRewriter.DEFAULT_REWRITE_RULES);
                if (!notFalse.isConstantTrue()) {
                    newConjuncts.add(notFalse);
                }
            } else if (!hasNullAwareKey && conjunct.isCorrelated()) {
                ScalarOperator key = conjunct.clone();
                key.setCorrelated(false);
                newConjuncts.add(key);
            } else {
                newConjuncts.add(conjunct);
            }
        }
        ScalarOperator newOnPredicate = Utils.compoundAnd(newConjuncts);
        joinOptExpression = OptExpression.create(new LogicalJoinOperator.Builder().withOperator(join)
                .setJoinType(hasNullAwareKey ? join.getJoinType() : JoinOperator.LEFT_ANTI_JOIN)
                .setOnPredicate(newOnPredicate)
                .build(), joinOptExpression.getInputs());
        return newOnPredicate;
    }

    private void getJoinPushdownOnPredicates(
            OptExpression joinOptExpression, List<ScalarOperator> conjunctList) {
        LogicalJoinOperator join = (LogicalJoinOperator) joinOptExpression.getOp();
        ColumnRefSet leftColumns = joinOptExpression.inputAt(0).getOutputColumns();
        ColumnRefSet rightColumns = joinOptExpression.inputAt(1).getOutputColumns();
        if (join.isInnerOrCrossJoin() || join.getJoinType().isAsofInnerJoin()) {
            for (ScalarOperator predicate : conjunctList) {
                // if predicate cannot be pushed down, skip it
                if (!Utils.canPushDownPredicate(predicate)) {
                    continue;
                }
                ColumnRefSet usedColumns = predicate.getUsedColumns();
                if (usedColumns.isEmpty()) {
                    leftPushDown.add(predicate);
                    rightPushDown.add(predicate);
                } else if (leftColumns.containsAll(usedColumns)) {
                    leftPushDown.add(predicate);
                } else if (rightColumns.containsAll(usedColumns)) {
                    rightPushDown.add(predicate);
                }
            }
        } else if (join.getJoinType().isOuterJoin()) {
            for (ScalarOperator predicate : conjunctList) {
                // if predicate cannot be pushed down, skip it
                if (!Utils.canPushDownPredicate(predicate)) {
                    continue;
                }
                ColumnRefSet usedColumns = predicate.getUsedColumns();
                if (leftColumns.containsAll(usedColumns) && join.getJoinType().isRightOuterJoin()) {
                    leftPushDown.add(predicate);
                } else if (rightColumns.containsAll(usedColumns) && join.getJoinType().isAnyLeftOuterJoin()) {
                    rightPushDown.add(predicate);
                }
            }
        } else if (join.getJoinType().isSemiAntiJoin()) {
            for (ScalarOperator predicate : conjunctList) {
                // if predicate cannot be pushed down, skip it
                if (!Utils.canPushDownPredicate(predicate)) {
                    continue;
                }
                ColumnRefSet usedColumns = predicate.getUsedColumns();
                if (leftColumns.containsAll(usedColumns)) {
                    if (join.getJoinType().isLeftAntiJoin()) {
                        continue;
                    }
                    leftPushDown.add(predicate);
                } else if (rightColumns.containsAll(usedColumns)) {
                    if (join.getJoinType().isRightAntiJoin()) {
                        continue;
                    }
                    if (join.getJoinType().isNullAwareLeftAntiJoin() && predicate.isJoinDerived()) {
                        final IsNullPredicateOperator isNull =
                                new IsNullPredicateOperator(false, predicate);
                        final CompoundPredicateOperator orPredicate =
                                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, predicate,
                                        isNull);
                        rightPushDown.add(orPredicate);
                    } else {
                        rightPushDown.add(predicate);
                    }
                }
            }
        }
    }

    private OptExpression pushDownPredicate(ScalarOperator predicateToPush) {
        if (isOnPredicate) {
            return pushdownOnPredicate(predicateToPush);
        } else {
            return pushdownFilterPredicate(predicateToPush);
        }
    }

    private OptExpression pushdownFilterPredicate(ScalarOperator predicateToPush) {
        LogicalJoinOperator join = joinOptExpression.getOp().cast();

        if (join.getJoinType().isAsofInnerJoin()) {
            return pushdownAsofFilterPredicate(predicateToPush);
        }
        if (join.isInnerOrCrossJoin()) {
            return pushdownOnPredicate(predicateToPush);
        }

        // for outer or semi/anti join
        ColumnRefSet leftColumns = joinOptExpression.inputAt(0).getOutputColumns();
        ColumnRefSet rightColumns = joinOptExpression.inputAt(1).getOutputColumns();

        List<ScalarOperator> remainingFilter = new ArrayList<>();
        if (join.getJoinType().isAnyLeftOuterJoin()) {
            for (ScalarOperator e : Utils.extractConjuncts(predicateToPush)) {
                ColumnRefSet usedColumns = e.getUsedColumns();
                if (Utils.canPushDownPredicate(e) && leftColumns.containsAll(usedColumns)) {
                    leftPushDown.add(e);
                } else {
                    remainingFilter.add(e);
                }
            }
        } else if (join.getJoinType().isRightOuterJoin()) {
            for (ScalarOperator e : Utils.extractConjuncts(predicateToPush)) {
                ColumnRefSet usedColumns = e.getUsedColumns();
                if (Utils.canPushDownPredicate(e) && rightColumns.containsAll(usedColumns)) {
                    rightPushDown.add(e);
                } else {
                    remainingFilter.add(e);
                }
            }
        } else if (join.getJoinType().isFullOuterJoin()) {
            for (ScalarOperator e : Utils.extractConjuncts(predicateToPush)) {
                ColumnRefSet usedColumns = e.getUsedColumns();
                if (Utils.canPushDownPredicate(e) && usedColumns.isEmpty()) {
                    leftPushDown.add(e);
                    rightPushDown.add(e);
                } else {
                    remainingFilter.add(e);
                }
            }
        } else if (join.getJoinType().isLeftSemiAntiJoin()) {
            for (ScalarOperator e : Utils.extractConjuncts(predicateToPush)) {
                ColumnRefSet usedColumns = e.getUsedColumns();
                if (Utils.canPushDownPredicate(e) && leftColumns.containsAll(usedColumns)) {
                    leftPushDown.add(e);
                } else {
                    remainingFilter.add(e);
                }
            }
        } else if (join.getJoinType().isRightSemiAntiJoin()) {
            for (ScalarOperator e : Utils.extractConjuncts(predicateToPush)) {
                ColumnRefSet usedColumns = e.getUsedColumns();
                if (Utils.canPushDownPredicate(e) && rightColumns.containsAll(usedColumns)) {
                    rightPushDown.add(e);
                } else {
                    remainingFilter.add(e);
                }
            }
        }

        pushDownPredicate(joinOptExpression, leftPushDown, rightPushDown);

        LogicalJoinOperator newJoinOperator;
        if (!remainingFilter.isEmpty()) {
            if (join.getJoinType().isAnyInnerJoin()) {
                newJoinOperator = new LogicalJoinOperator.Builder().withOperator(join)
                        .setOnPredicate(Utils.compoundAnd(join.getOnPredicate(), Utils.compoundAnd(remainingFilter)))
                        .build();
            } else {
                newJoinOperator = new LogicalJoinOperator.Builder().withOperator(join)
                        .setPredicate(Utils.compoundAnd(Utils.compoundAnd(remainingFilter), join.getPredicate())).build();
            }
        } else {
            newJoinOperator = join;
        }

        return OptExpression.create(newJoinOperator, joinOptExpression.getInputs());
    }

    // A filter above an ASOF join applies to the match it picked for each left row. Filtering the right input first
    // makes the join pick another (earlier) right row instead of dropping the left row, so only the left side's
    // conjuncts may go down; the others stay on the join as a post-join predicate, never merged into its ON clause.
    // The exception is a right conjunct on the equi-join keys alone: it drops whole key groups, and a left row only
    // picks its match inside the group of its own key, so the match it picks does not change.
    private OptExpression pushdownAsofFilterPredicate(ScalarOperator predicateToPush) {
        LogicalJoinOperator join = joinOptExpression.getOp().cast();
        ColumnRefSet leftColumns = joinOptExpression.inputAt(0).getOutputColumns();
        ColumnRefSet rightColumns = joinOptExpression.inputAt(1).getOutputColumns();
        // the derivation also returns the ON conjuncts, which the match already satisfies
        List<ScalarOperator> onConjuncts = Utils.extractConjuncts(join.getOnPredicate());
        ColumnRefSet rightKeyColumns = new ColumnRefSet();
        for (BinaryPredicateOperator eq : JoinHelper.getEqualsPredicate(leftColumns, rightColumns, onConjuncts)) {
            for (ScalarOperator child : eq.getChildren()) {
                if (child instanceof ColumnRefOperator && rightColumns.contains((ColumnRefOperator) child)) {
                    rightKeyColumns.union((ColumnRefOperator) child);
                }
            }
        }
        List<ScalarOperator> remainingFilter = new ArrayList<>();
        for (ScalarOperator e : Utils.extractConjuncts(predicateToPush)) {
            if (onConjuncts.contains(e)) {
                continue;
            }
            ColumnRefSet usedColumns = e.getUsedColumns();
            if (Utils.canPushDownPredicate(e) && leftColumns.containsAll(usedColumns)) {
                leftPushDown.add(e);
            } else if (Utils.canPushDownPredicate(e) && rightKeyColumns.containsAll(usedColumns)) {
                rightPushDown.add(e);
            } else {
                remainingFilter.add(e);
            }
        }
        pushDownPredicate(joinOptExpression, leftPushDown, rightPushDown);
        LogicalJoinOperator newJoinOperator = join;
        if (!remainingFilter.isEmpty()) {
            newJoinOperator = new LogicalJoinOperator.Builder().withOperator(join)
                    .setPredicate(Utils.compoundAnd(Utils.compoundAnd(remainingFilter), join.getPredicate())).build();
        }
        return OptExpression.create(newJoinOperator, joinOptExpression.getInputs());
    }

    private OptExpression pushdownOnPredicate(ScalarOperator predicateToPush) {
        LogicalJoinOperator join = joinOptExpression.getOp().cast();

        List<ScalarOperator> conjunctList = Utils.extractConjuncts(predicateToPush);
        List<BinaryPredicateOperator> eqConjuncts = JoinHelper.getEqualsPredicate(
                joinOptExpression.inputAt(0).getOutputColumns(),
                joinOptExpression.inputAt(1).getOutputColumns(),
                conjunctList);
        conjunctList.removeAll(eqConjuncts);

        getJoinPushdownOnPredicates(joinOptExpression, conjunctList);

        // predicate can be removed from the original on condition should meet at least one rule below:
        // 1. join type is not semi/anti
        // 2. eqConjuncts is not empty
        if (!join.getJoinType().isSemiAntiJoin() || CollectionUtils.isNotEmpty(eqConjuncts)) {
            conjunctList.removeAll(leftPushDown);
            conjunctList.removeAll(rightPushDown);
        }

        ScalarOperator joinEqPredicate = Utils.compoundAnd(Lists.newArrayList(eqConjuncts));
        ScalarOperator postJoinPredicate = Utils.compoundAnd(conjunctList);
        ScalarOperator newJoinOnPredicate = Utils.compoundAnd(joinEqPredicate, postJoinPredicate);

        OptExpression root;
        JoinOperator newJoinType = deriveJoinType(join.getJoinType(), newJoinOnPredicate);
        LogicalJoinOperator newJoinOperator = new LogicalJoinOperator.Builder().withOperator(join)
                .setJoinType(newJoinType)
                .setOnPredicate(newJoinOnPredicate)
                .setOriginalOnPredicate(join.getOnPredicate())
                .build();
        root = OptExpression.create(newJoinOperator, joinOptExpression.getInputs());
        // for mv planner, do not derive the is not null predicate to make mv rewrite cover more cases
        if (!join.hasDeriveIsNotNullPredicate()) {
            deriveIsNotNullPredicate(eqConjuncts, root, leftPushDown, rightPushDown);
        }
        pushDownPredicate(root, leftPushDown, rightPushDown);
        return root;
    }

    private void pushDownPredicate(
            OptExpression root, List<ScalarOperator> leftPushDown, List<ScalarOperator> rightPushDown) {
        if (directToChild) {
            pushDownPredicateDirectly(root, leftPushDown, rightPushDown);
        } else {
            pushDownPredicateByFilter(root, leftPushDown, rightPushDown);
        }
    }

    public void pushDownPredicateDirectly(OptExpression root, List<ScalarOperator> leftPushDown,
                                          List<ScalarOperator> rightPushDown) {
        if (CollectionUtils.isNotEmpty(leftPushDown)) {
            Set<ScalarOperator> set = Sets.newLinkedHashSet(leftPushDown);
            Operator leftOp = root.inputAt(0).getOp().cast();
            ScalarOperator newPredicate =
                    canonizePredicate(Utils.compoundAnd(Utils.compoundAnd(set), leftOp.getPredicate()));
            LogicalOperator.Builder builder = OperatorBuilderFactory.build(leftOp);
            builder.withOperator(leftOp);
            builder.setPredicate(newPredicate);
            Operator newOp = builder.build();
            OptExpression newLeft = OptExpression.create(newOp, root.inputAt(0).getInputs());
            root.getInputs().set(0, newLeft);
        }

        if (CollectionUtils.isNotEmpty(rightPushDown)) {
            Set<ScalarOperator> set = Sets.newLinkedHashSet(rightPushDown);
            Operator rightOp = root.inputAt(1).getOp();
            ScalarOperator newPredicate =
                    canonizePredicate(Utils.compoundAnd(Utils.compoundAnd(set), rightOp.getPredicate()));
            LogicalOperator.Builder builder = OperatorBuilderFactory.build(rightOp);
            builder.withOperator(rightOp);
            builder.setPredicate(newPredicate);
            Operator newOp = builder.build();
            OptExpression newRight = OptExpression.create(newOp, root.inputAt(1).getInputs());
            root.getInputs().set(1, newRight);
        }
    }

    private void pushDownPredicateByFilter(
            OptExpression root, List<ScalarOperator> leftPushDown, List<ScalarOperator> rightPushDown) {
        if (CollectionUtils.isNotEmpty(leftPushDown)) {
            Set<ScalarOperator> set = Sets.newLinkedHashSet(leftPushDown);
            OptExpression newLeft = new OptExpression(new LogicalFilterOperator(Utils.compoundAnd(set)));
            newLeft.getInputs().add(root.getInputs().get(0));
            root.getInputs().set(0, newLeft);
        }

        if (CollectionUtils.isNotEmpty(rightPushDown)) {
            Set<ScalarOperator> set = Sets.newLinkedHashSet(rightPushDown);
            OptExpression newRight = new OptExpression(new LogicalFilterOperator(Utils.compoundAnd(set)));
            newRight.getInputs().add(root.getInputs().get(1));
            root.getInputs().set(1, newRight);
        }
    }

    private void deriveIsNotNullPredicate(
            List<BinaryPredicateOperator> onEQPredicates, OptExpression join,
            List<ScalarOperator> leftPushDown, List<ScalarOperator> rightPushDown) {
        if (!optimizerContext.isEnableJoinIsNullPredicateDerive()) {
            return;
        }

        List<ScalarOperator> leftEQ = Lists.newArrayList();
        List<ScalarOperator> rightEQ = Lists.newArrayList();

        for (BinaryPredicateOperator bpo : onEQPredicates) {
            if (!bpo.getBinaryType().isEqual()) {
                continue;
            }

            if (join.getChildOutputColumns(0).containsAll(bpo.getChild(0).getUsedColumns())) {
                leftEQ.add(bpo.getChild(0));
                rightEQ.add(bpo.getChild(1));
            } else if (join.getChildOutputColumns(0).containsAll(bpo.getChild(1).getUsedColumns())) {
                leftEQ.add(bpo.getChild(1));
                rightEQ.add(bpo.getChild(0));
            }
        }

        LogicalJoinOperator joinOp = ((LogicalJoinOperator) join.getOp());

        JoinOperator joinType = joinOp.getJoinType();
        boolean isLeftEmpty = leftPushDown.isEmpty();
        if (joinType.isAnyInnerJoin() || joinType.isRightSemiJoin()) {
            leftEQ.stream().map(c -> new IsNullPredicateOperator(true, c.clone(), true)).forEach(notNull -> {
                recordPushdownNotNull(join.inputAt(0), notNull);
                if (isLeftEmpty) {
                    leftPushDown.add(notNull);
                }
            });
        }
        boolean isRightEmpty = rightPushDown.isEmpty();
        if (joinType.isAnyInnerJoin() || joinType.isLeftSemiJoin()) {
            rightEQ.stream().map(c -> new IsNullPredicateOperator(true, c.clone(), true)).forEach(notNull -> {
                recordPushdownNotNull(join.inputAt(1), notNull);
                if (isRightEmpty) {
                    rightPushDown.add(notNull);
                }
            });
        }
        joinOp.setHasDeriveIsNotNullPredicate(true);
    }

    // A recorded NULL rejection lets an outer join below turn into an inner join (convertOuterToInner), dropping the
    // NULL-extended rows before they reach this join. That is only right if no operator on the way down picks or
    // computes its output rows from other input rows (a limit, a top-n, a window), so do not record it past one.
    private void recordPushdownNotNull(OptExpression child, IsNullPredicateOperator notNull) {
        if (!isRowDependentOnTheWay(child, notNull.getUsedColumns())) {
            optimizerContext.addPushdownNotNullPredicates(notNull);
        }
    }

    // Walk down the inputs carrying the columns until the operator producing them.
    private static boolean isRowDependentOnTheWay(OptExpression root, ColumnRefSet columns) {
        OptExpression current = root;
        while (current != null) {
            if (dependsOnOtherRows(current.getOp())) {
                return true;
            }
            OptExpression next = null;
            for (OptExpression input : current.getInputs()) {
                if (outputColumns(input).containsAll(columns)) {
                    next = input;
                    break;
                }
            }
            current = next;
        }
        return false;
    }

    private static boolean dependsOnOtherRows(Operator op) {
        return op.hasLimit() || op.getOpType() == OperatorType.LOGICAL_LIMIT ||
                op.getOpType() == OperatorType.LOGICAL_TOPN || op.getOpType() == OperatorType.LOGICAL_WINDOW ||
                op.getOpType() == OperatorType.LOGICAL_ASSERT_ONE_ROW ||
                // an ASOF join picks each left row's match among the right rows
                (op instanceof LogicalJoinOperator && ((LogicalJoinOperator) op).getJoinType().isAsofJoin());
    }

    // an input created by a rewrite of this pass may not have its logical property derived yet
    private static ColumnRefSet outputColumns(OptExpression expression) {
        return expression.getLogicalProperty() != null ? expression.getOutputColumns() :
                expression.getRowOutputInfo().getOutputColumnRefSet();
    }

    private JoinOperator deriveJoinType(JoinOperator originalType, ScalarOperator newJoinOnPredicate) {
        JoinOperator result;
        switch (originalType) {
            case INNER_JOIN:
            case CROSS_JOIN:
                result = newJoinOnPredicate == null ? JoinOperator.CROSS_JOIN : JoinOperator.INNER_JOIN;
                break;
            default:
                result = originalType;
        }
        return result;
    }

    // derive the original predicates by range and equivalence optimization
    public ScalarOperator predicateDerive(ScalarOperator predicateToPush) {
        LogicalJoinOperator join = joinOptExpression.getOp().cast();
        if (isOnPredicate) {
            ScalarOperator newOnPredicate = rangePredicateDerive(predicateToPush);
            newOnPredicate = equivalenceDeriveOnPredicate(newOnPredicate, joinOptExpression, join);
            return newOnPredicate;
        } else {
            if (join.getJoinType().isOuterJoin()) {
                joinOptExpression = convertOuterToInner(joinOptExpression, predicateToPush);
                join = (LogicalJoinOperator) joinOptExpression.getOp();
            }
            if (join.isInnerOrCrossJoin() || join.getJoinType().isAsofInnerJoin()) {
                ScalarOperator predicate =
                        rangePredicateDerive(Utils.compoundAnd(join.getOnPredicate(), predicateToPush, join.getPredicate()));
                return equivalenceDerive(predicate, true);
            } else {
                ScalarOperator predicate = rangePredicateDerive(predicateToPush);
                JoinOperator joinType = join.getJoinType();
                if (optimizerContext.isEnableJoinEquivalenceDerive() ||
                        (!joinType.isAnyLeftOuterJoin() && !joinType.isRightOuterJoin())) {
                    getPushdownPredicatesFromEquivalenceDerive(
                            Utils.compoundAnd(join.getOnPredicate(), predicate), joinOptExpression, join);
                }
                return predicate;
            }
        }
    }

    // get pushdown predicates from equivalence derivation
    private void getPushdownPredicatesFromEquivalenceDerive(
            ScalarOperator predicate, OptExpression joinOpt, LogicalJoinOperator join) {
        // For SQl: selectc * from t1 left join t2 on t1.id = t2.id where t1.id > 1
        // Infer t2.id > 1 and Push down it to right child
        if (!join.getJoinType().isSemiJoin() && !join.getJoinType().isOuterJoin()) {
            return;
        }

        ColumnRefSet leftOutputColumns = joinOpt.getInputs().get(0).getOutputColumns();
        ColumnRefSet rightOutputColumns = joinOpt.getInputs().get(1).getOutputColumns();

        Set<ColumnRefOperator> leftOutputColumnOps = columnRefFactory.getColumnRefs(leftOutputColumns);
        Set<ColumnRefOperator> rightOutputColumnOps = columnRefFactory.getColumnRefs(rightOutputColumns);

        ScalarOperator derivedPredicate = equivalenceDerive(predicate, false);
        List<ScalarOperator> derivedPredicates = Utils.extractConjuncts(derivedPredicate);

        if (join.getJoinType().isLeftSemiJoin()) {
            for (ScalarOperator p : derivedPredicates) {
                if (rightOutputColumns.containsAll(p.getUsedColumns())) {
                    p.setIsPushdown(true);
                    rightPushDown.add(p);
                }
            }
        } else if (join.getJoinType().isAnyLeftOuterJoin()) {
            for (ScalarOperator p : derivedPredicates) {
                if (rightOutputColumns.containsAll(p.getUsedColumns()) &&
                        Utils.canEliminateNull(rightOutputColumnOps, p.clone())) {
                    p.setIsPushdown(true);
                    rightPushDown.add(p);
                }
            }
        } else if (join.getJoinType().isRightSemiJoin()) {
            for (ScalarOperator p : derivedPredicates) {
                if (leftOutputColumns.containsAll(p.getUsedColumns())) {
                    p.setIsPushdown(true);
                    leftPushDown.add(p);
                }
            }
        } else if (join.getJoinType().isRightOuterJoin()) {
            for (ScalarOperator p : derivedPredicates) {
                if (leftOutputColumns.containsAll(p.getUsedColumns()) &&
                        Utils.canEliminateNull(leftOutputColumnOps, p.clone())) {
                    p.setIsPushdown(true);
                    leftPushDown.add(p);
                }
            }
        }
    }

    public ScalarOperator rangePredicateDerive(ScalarOperator predicate) {
        ScalarRangePredicateExtractor scalarRangePredicateExtractor = new ScalarRangePredicateExtractor();
        return scalarRangePredicateExtractor.rewriteAll(Utils.compoundAnd(
                Utils.extractConjuncts(predicate).stream().map(scalarRangePredicateExtractor::rewriteAll)
                        .collect(Collectors.toList())));
    }

    ScalarOperator equivalenceDeriveOnPredicate(ScalarOperator on, OptExpression joinOpt, LogicalJoinOperator join) {
        // For SQl: select * from t1 left join t2 on t1.id = t2.id and t1.id > 1
        // Infer t2.id > 1 and Push down it to right child
        if (!join.getJoinType().isAnyInnerJoin() && !join.getJoinType().isSemiJoin() &&
                !join.getJoinType().isOuterJoin()) {
            return on;
        }

        List<ScalarOperator> pushDown = Lists.newArrayList(on);
        ColumnRefSet leftOutputColumns = joinOpt.getInputs().get(0).getOutputColumns();
        ColumnRefSet rightOutputColumns = joinOpt.getInputs().get(1).getOutputColumns();

        ScalarOperator derivedPredicate = equivalenceDerive(on, false);
        List<ScalarOperator> derivedPredicates = Utils.extractConjuncts(derivedPredicate);

        if (join.getJoinType().isAnyInnerJoin() || join.getJoinType().isSemiJoin()) {
            return Utils.compoundAnd(on, derivedPredicate);
        } else if (join.getJoinType().isAnyLeftOuterJoin()) {
            for (ScalarOperator p : derivedPredicates) {
                if (rightOutputColumns.containsAll(p.getUsedColumns())) {
                    p.setIsPushdown(true);
                    pushDown.add(p);
                }
            }
        } else if (join.getJoinType().isRightOuterJoin()) {
            for (ScalarOperator p : derivedPredicates) {
                if (leftOutputColumns.containsAll(p.getUsedColumns())) {
                    p.setIsPushdown(true);
                    pushDown.add(p);
                }
            }
        }
        return Utils.compoundAnd(pushDown);
    }

    public ScalarOperator  equivalenceDerive(ScalarOperator predicate, boolean returnInputPredicate) {
        ScalarEquivalenceExtractor scalarEquivalenceExtractor = new ScalarEquivalenceExtractor();

        Set<ColumnRefOperator> allColumnRefs = Sets.newLinkedHashSet();
        allColumnRefs.addAll(Utils.extractColumnRef(predicate));

        Set<ScalarOperator> allPredicate = Sets.newLinkedHashSet();
        List<ScalarOperator> inputPredicates = Utils.extractConjuncts(predicate);
        allPredicate.addAll(inputPredicates);

        scalarEquivalenceExtractor.union(inputPredicates);

        for (ColumnRefOperator ref : allColumnRefs) {
            for (ScalarOperator so : scalarEquivalenceExtractor.getEquivalentScalar(ref)) {
                // only use one column predicate
                if (Utils.countColumnRef(so) > 1) {
                    continue;
                }

                if (OperatorType.BINARY.equals(so.getOpType())) {
                    BinaryPredicateOperator bpo = (BinaryPredicateOperator) so;

                    // avoid repeat predicate, like a = b, b = a
                    if (!allPredicate.contains(bpo) && !allPredicate.contains(bpo.commutative())) {
                        allPredicate.add(bpo);
                    }
                    continue;
                }

                allPredicate.add(so);
            }
        }

        if (!returnInputPredicate) {
            inputPredicates.forEach(allPredicate::remove);
        }
        return Utils.compoundAnd(Lists.newArrayList(allPredicate));
    }

    private OptExpression convertOuterToInner(OptExpression joinOpt, ScalarOperator predicateToPush) {
        LogicalJoinOperator join = (LogicalJoinOperator) joinOpt.getOp();

        ColumnRefSet leftColumns = joinOpt.getInputs().get(0).getOutputColumns();
        ColumnRefSet rightColumns = joinOpt.getInputs().get(1).getOutputColumns();

        Set<ColumnRefOperator> leftOutputColumnOps = columnRefFactory.getColumnRefs(leftColumns);
        Set<ColumnRefOperator> rightOutputColumnOps = columnRefFactory.getColumnRefs(rightColumns);

        if (join.getJoinType().isAnyLeftOuterJoin()) {
            if (Utils.canEliminateNull(rightOutputColumnOps, predicateToPush)
                    || hasPushdownNotNull(rightOutputColumnOps, optimizerContext.getPushdownNotNullPredicates())) {
                JoinOperator newJoinType = join.getJoinType().isAsofLeftOuterJoin() ? JoinOperator.ASOF_INNER_JOIN :
                        JoinOperator.INNER_JOIN;
                OptExpression newOpt = OptExpression.create(new LogicalJoinOperator.Builder().withOperator(join)
                                .setJoinType(newJoinType)
                                .build(),
                        joinOpt.getInputs());
                return newOpt;
            }
        } else if (join.getJoinType().isRightOuterJoin()) {
            if (Utils.canEliminateNull(leftOutputColumnOps, predicateToPush)
                    || hasPushdownNotNull(leftOutputColumnOps, optimizerContext.getPushdownNotNullPredicates())) {
                OptExpression newOpt = OptExpression.create(new LogicalJoinOperator.Builder().withOperator(join)
                                .setJoinType(JoinOperator.INNER_JOIN)
                                .build(),
                        joinOpt.getInputs());
                return newOpt;
            }
        } else if (join.getJoinType().isFullOuterJoin()) {
            boolean canConvertLeft = false;
            boolean canConvertRight = false;

            if (Utils.canEliminateNull(leftOutputColumnOps, predicateToPush)) {
                canConvertLeft = true;
            }
            if (Utils.canEliminateNull(rightOutputColumnOps, predicateToPush)) {
                canConvertRight = true;
            }

            if (canConvertLeft && canConvertRight) {
                return OptExpression.create(new LogicalJoinOperator.Builder().withOperator(join)
                                .setJoinType(JoinOperator.INNER_JOIN)
                                .build(),
                        joinOpt.getInputs());
            } else if (canConvertLeft) {
                return OptExpression.create(new LogicalJoinOperator.Builder().withOperator(join)
                                .setJoinType(JoinOperator.LEFT_OUTER_JOIN)
                                .build(),
                        joinOpt.getInputs());
            } else if (canConvertRight) {
                return OptExpression.create(new LogicalJoinOperator.Builder().withOperator(join)
                                .setJoinType(JoinOperator.RIGHT_OUTER_JOIN)
                                .build(),
                        joinOpt.getInputs());
            }
        }
        return joinOpt;
    }

    // A recorded `expr IS NOT NULL` rejects the NULL-extended rows only when expr is NULL for them: an equality on
    // `if(c is null, 1, c)` records `if(c is null, 1, c) IS NOT NULL`, which a NULL c satisfies.
    private boolean hasPushdownNotNull(Set<ColumnRefOperator> outputColumnOps, List<IsNullPredicateOperator> pushdownNotNulls) {
        return pushdownNotNulls.stream().anyMatch(p -> outputColumnOps.containsAll(p.getColumnRefs())
                && Utils.canEliminateNull(outputColumnOps, p));
    }

    private ScalarOperator canonizePredicate(ScalarOperator predicate) {
        if (predicate == null) {
            return null;
        }
        // do not change original predicate, clone it here
        ScalarOperator cloned = predicate.clone();
        ScalarOperatorRewriter rewrite = new ScalarOperatorRewriter();
        return rewrite.rewrite(cloned, ScalarOperatorRewriter.DEFAULT_REWRITE_SCAN_PREDICATE_RULES);
    }
}
