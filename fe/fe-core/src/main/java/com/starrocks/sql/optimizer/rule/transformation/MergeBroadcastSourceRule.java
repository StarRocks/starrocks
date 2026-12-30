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

import com.starrocks.sql.ast.HintNode;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.optimizer.JoinHelper;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.rule.RuleType;

import java.util.List;

/**
 * Lets a MERGE INTO without WHEN NOT MATCHED broadcast its source. Such a MERGE ignores the source rows without a
 * match, so its join
 *   source LEFT OUTER JOIN target [SHUFFLE_COMMUTATIVE]
 * can also run as
 *   target INNER JOIN source [UNREORDER]
 * The hint keeps the target on the left, the side a hash join never replicates. The duplicate-match check above the
 * join depends on that.
 *
 * This is not an equivalent rewrite, so MergeIntoPlanner adds the rule for such a statement only. It adds a candidate
 * to the memo instead of building the inner join up front, because the rules before the memo may split or remove an
 * inner join.
 */
public class MergeBroadcastSourceRule extends TransformationRule {
    // Tells the MERGE join from the joins of the source.
    private final ColumnRefOperator targetFilePath;

    public MergeBroadcastSourceRule(ColumnRefOperator targetFilePath) {
        super(RuleType.TF_MERGE_BROADCAST_SOURCE, Pattern.create(OperatorType.LOGICAL_JOIN)
                .addChildren(Pattern.create(OperatorType.PATTERN_LEAF), Pattern.create(OperatorType.PATTERN_LEAF)));
        this.targetFilePath = targetFilePath;
    }

    @Override
    public boolean check(OptExpression input, OptimizerContext context) {
        LogicalJoinOperator join = input.getOp().cast();
        ColumnRefSet sourceColumns = input.inputAt(0).getOutputColumns();
        ColumnRefSet targetColumns = input.inputAt(1).getOutputColumns();
        return join.getJoinType().isLeftOuterJoin()
                && HintNode.HINT_JOIN_SHUFFLE_COMMUTATIVE.equals(join.getJoinHint())
                && targetColumns.contains(targetFilePath)
                // a hash join needs one
                && !JoinHelper.getEqualsPredicate(sourceColumns, targetColumns,
                        Utils.extractConjuncts(join.getOnPredicate())).isEmpty();
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {
        LogicalJoinOperator innerJoin = new LogicalJoinOperator.Builder()
                .withOperator((LogicalJoinOperator) input.getOp())
                .setJoinType(JoinOperator.INNER_JOIN)
                .setJoinHint(HintNode.HINT_JOIN_UNREORDER)
                .build();
        return List.of(OptExpression.create(innerJoin, input.inputAt(1), input.inputAt(0)));
    }
}
