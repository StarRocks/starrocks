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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.optimizer.JoinHelper;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.ColumnOutputInfo;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ReplaceColumnRefRewriter;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.optimizer.rewrite.scalar.NormalizePredicateRule;
import com.starrocks.sql.optimizer.rule.RuleType;
import com.starrocks.sql.optimizer.rule.join.JoinReorderHelper;
import com.starrocks.sql.optimizer.rule.join.JoinReorderProperty;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;

import static com.starrocks.sql.optimizer.rule.join.JoinReorderProperty.ASSOCIATIVITY_BOTTOM_MASK;
import static com.starrocks.sql.optimizer.rule.join.JoinReorderProperty.ASSOCIATIVITY_TOP_MASK;
import static com.starrocks.sql.optimizer.rule.join.JoinReorderProperty.LEFT_ASSCOM_BOTTOM_MASK;
import static com.starrocks.sql.optimizer.rule.join.JoinReorderProperty.LEFT_ASSCOM_TOP_MASK;

/*       Join            Join
 *      /    \          /    \
 *     Join   C  =>    A     Join
 *    /    \                /    \
 *   A      B              B      C
 */

public class JoinAssociativityRule extends JoinAssociateBaseRule {
    public static final JoinAssociativityRule INNER_JOIN_ASSOCIATIVITY_RULE = new JoinAssociativityRule(
            RuleType.TF_JOIN_ASSOCIATIVITY_INNER, true);

    public static final JoinAssociativityRule OUTER_JOIN_ASSOCIATIVITY_RULE = new JoinAssociativityRule(
            RuleType.TF_JOIN_ASSOCIATIVITY_OUTER, false);

    private JoinAssociativityRule(RuleType ruleType, boolean isInnerMode) {
        super(ruleType, Pattern.create(OperatorType.LOGICAL_JOIN)
                .addChildren(Pattern.create(OperatorType.LOGICAL_JOIN)
                        .addChildren(Pattern.create(OperatorType.PATTERN_LEAF, OperatorType.PATTERN_MULTI_LEAF))
                        .addChildren(Pattern.create(OperatorType.PATTERN_LEAF, OperatorType.PATTERN_MULTI_LEAF)))
                .addChildren(Pattern.create(OperatorType.PATTERN_LEAF)), JoinAssociateBaseRule.ASSOCIATE_MODE,
                isInnerMode);
    }

    @Override
    public boolean check(final OptExpression input, OptimizerContext context) {
        LogicalJoinOperator topJoin = (LogicalJoinOperator) input.getOp();
        LogicalJoinOperator bottomJoin = (LogicalJoinOperator) input.inputAt(0).getOp();
        if ((topJoin.getTransformMask() & (ASSOCIATIVITY_TOP_MASK | LEFT_ASSCOM_TOP_MASK)) > 0 &&
                (bottomJoin.getTransformMask() & (ASSOCIATIVITY_BOTTOM_MASK | LEFT_ASSCOM_BOTTOM_MASK)) > 0) {
            return false;
        }
        if (StringUtils.isNotEmpty(topJoin.getJoinHint()) || StringUtils.isNotEmpty(bottomJoin.getJoinHint())) {
            return false;
        }

        if (bottomJoin.hasLimit()) {
            return false;
        }

        if (JoinReorderHelper.hasNonDeterministicPredicate(topJoin) ||
                JoinReorderHelper.hasNonDeterministicPredicate(bottomJoin)) {
            return false;
        }

        if (JoinReorderProperty.getAssociativityProperty(bottomJoin.getJoinType(), topJoin.getJoinType(), isInnerMode)
                != JoinReorderProperty.SUPPORTED) {
            return false;
        }

        return JoinReorderHelper.isAssoc(input.inputAt(0), input);
    }

    @Override
    public ScalarOperator rewriteNewTopOnCondition(JoinOperator topJoinType, ProjectionSplitter splitter,
                                                   ScalarOperator newTopOnCondition,
                                                   ColumnRefSet newBotJoinOutputCols,
                                                   ColumnRefFactory columnRefFactory) {
        if (JoinOperator.INNER_JOIN == topJoinType && newTopOnCondition != null) {
            // The new bottom join can have all the columns of an operand like 'tblB.col + tblC.col', so the condition
            // 'tblA.col = tblB.col + tblC.col' is a hash join key now. Add the operand to the projection of the bottom
            // join, and one like 'cast(tblA.col)' to the projection of the other child.
            ColumnRefSet newTopJoinChildCols = newTopOnCondition.getUsedColumns();
            newTopJoinChildCols.except(newBotJoinOutputCols);
            Map<ColumnRefOperator, ScalarOperator> topChildOperands = Maps.newHashMap();
            Map<ColumnRefOperator, ScalarOperator> botJoinOperands = Maps.newHashMap();
            newTopOnCondition = JoinHelper.replaceEqualityOperandsWithColumns(newTopOnCondition, newTopJoinChildCols,
                    newBotJoinOutputCols, op -> columnRefFactory.create(op, op.getType(), op.isNullable()),
                    topChildOperands, botJoinOperands);
            newTopOnCondition = new ScalarOperatorRewriter().rewrite(newTopOnCondition,
                    ImmutableList.of(new NormalizePredicateRule()));

            // The operands are evaluated by the same projection that defines the columns below. Those are its outputs,
            // not its inputs, so an operand must use their definitions rather than refer to them.
            addOperands(topChildOperands, splitter.getTopJoinChildCols(), Lists.newArrayList());
            addOperands(botJoinOperands, splitter.getBotJoinCols(), splitter.getConstCols());
        }
        return newTopOnCondition;
    }

    private static void addOperands(Map<ColumnRefOperator, ScalarOperator> operands, List<ColumnOutputInfo> projectedCols,
                                    List<ColumnOutputInfo> constCols) {
        Map<ColumnRefOperator, ScalarOperator> definitions = Maps.newHashMap();
        projectedCols.forEach(e -> definitions.put(e.getColumnRef(), e.getScalarOp()));
        constCols.forEach(e -> definitions.put(e.getColumnRef(), e.getScalarOp()));
        ReplaceColumnRefRewriter inliner = new ReplaceColumnRefRewriter(definitions);
        operands.forEach((column, operand) ->
                projectedCols.add(new ColumnOutputInfo(column, inliner.rewrite(operand))));
    }

    @Override
    public OptExpression createNewTopJoinExpr(LogicalJoinOperator newTopJoin, OptExpression newTopJoinChild,
                                              OptExpression newBotJoinExpr) {
        return OptExpression.create(newTopJoin, newTopJoinChild, newBotJoinExpr);
    }

    @Override
    public int createTransformMask(boolean isTop) {
        return isTop ? ASSOCIATIVITY_TOP_MASK : ASSOCIATIVITY_BOTTOM_MASK;
    }
}
