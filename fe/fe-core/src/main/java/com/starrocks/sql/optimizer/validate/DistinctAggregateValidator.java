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

package com.starrocks.sql.optimizer.validate;

import com.starrocks.catalog.AggregateFunction;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptExpressionVisitor;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHashAggregateOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalTopNOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalWindowOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.rewrite.AggregateDistinctUtils;
import com.starrocks.sql.optimizer.task.TaskContext;

/**
 * Validate aggregate execution requirements after DISTINCT lowering, including window and embedded Top-N calls.
 */
public final class DistinctAggregateValidator implements PlanValidator.Checker {
    private static final DistinctAggregateValidator INSTANCE = new DistinctAggregateValidator();
    private static final Visitor VISITOR = new Visitor();

    private DistinctAggregateValidator() {
    }

    public static DistinctAggregateValidator getInstance() {
        return INSTANCE;
    }

    @Override
    public void validate(OptExpression root, TaskContext taskContext) {
        root.getOp().accept(VISITOR, root, null);
    }

    private static final class Visitor extends OptExpressionVisitor<Void, Void> {
        @Override
        public Void visit(OptExpression expression, Void context) {
            for (OptExpression input : expression.getInputs()) {
                input.getOp().accept(this, input, null);
            }
            return null;
        }

        @Override
        public Void visitPhysicalHashAggregate(OptExpression expression, Void context) {
            PhysicalHashAggregateOperator aggregate = expression.getOp().cast();
            aggregate.getAggregations().forEach((output, call) -> {
                check(output, call, "hash aggregate (" + aggregate.getType() + ")");
            });
            return visit(expression, context);
        }

        @Override
        public Void visitPhysicalAnalytic(OptExpression expression, Void context) {
            PhysicalWindowOperator window = expression.getOp().cast();
            window.getAnalyticCall().forEach((output, call) -> check(output, call, "window"));
            return visit(expression, context);
        }

        @Override
        public Void visitPhysicalTopN(OptExpression expression, Void context) {
            PhysicalTopNOperator topN = expression.getOp().cast();
            if (topN.getPreAggCall() != null) {
                topN.getPreAggCall().forEach((output, call) -> check(output, call, "Top-N aggregate"));
            }
            return visit(expression, context);
        }

        private void check(ColumnRefOperator output, CallOperator call, String owner) {
            if (call.isDistinct()) {
                throw new StarRocksPlannerException(ErrorType.INTERNAL_ERROR,
                        "Invalid plan: optimizer DISTINCT remains on %s %s: %s", owner, output, call);
            }
            if (call.getFunction() instanceof AggregateFunction function && function.isDistinct() &&
                    !AggregateDistinctUtils.supportsNativeDistinct(function)) {
                throw new StarRocksPlannerException(ErrorType.INTERNAL_ERROR,
                        "Invalid plan: backend DISTINCT is unsupported for %s %s: %s", owner, output, call);
            }
        }
    }
}
