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

import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.logical.LogicalFilterOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalValuesOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PruneEmptyJoinRuleTest {
    private final ColumnRefFactory factory = new ColumnRefFactory();
    private final OptimizerContext context = OptimizerFactory.mockContext(factory);
    private final ColumnRefOperator left = factory.create("l", IntegerType.INT, true);
    private final ColumnRefOperator right = factory.create("r", IntegerType.INT, true);

    @Test
    public void testAntiJoinOverEmptyInputKeepsItsPredicate() {
        OptExpression leftRows = OptExpression.create(
                new LogicalValuesOperator(List.of(left), List.of(List.of(ConstantOperator.createInt(1)))));
        OptExpression emptyRight = OptExpression.create(new LogicalValuesOperator(List.of(right)));
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.GT, left, ConstantOperator.createInt(0));
        LogicalJoinOperator antiJoin = new LogicalJoinOperator.Builder()
                .setJoinType(JoinOperator.LEFT_ANTI_JOIN)
                .setOnPredicate(new BinaryPredicateOperator(BinaryType.EQ, left, right))
                .setPredicate(predicate)
                .build();
        OptExpression join = OptExpression.create(antiJoin, leftRows, emptyRight);
        derive(join);

        assertTrue(PruneEmptyJoinRule.JOIN_RIGHT_EMPTY.check(join, context));
        OptExpression pruned = single(PruneEmptyJoinRule.JOIN_RIGHT_EMPTY.transform(join, context));
        assertInstanceOf(LogicalFilterOperator.class, pruned.getOp());
        assertEquals(predicate, pruned.getOp().getPredicate());
        assertSame(leftRows, pruned.inputAt(0));
    }

    private static void derive(OptExpression expression) {
        expression.getInputs().forEach(PruneEmptyJoinRuleTest::derive);
        expression.deriveLogicalPropertyItself();
    }

    private static OptExpression single(List<OptExpression> result) {
        assertEquals(1, result.size());
        return result.get(0);
    }
}
