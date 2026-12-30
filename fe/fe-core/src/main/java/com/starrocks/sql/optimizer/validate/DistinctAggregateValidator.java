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
import com.starrocks.sql.optimizer.rewrite.AggregateDistinctUtils;
import com.starrocks.sql.optimizer.task.TaskContext;

/**
 * Validate hash-aggregate execution requirements after DISTINCT lowering. Window and embedded Top-N
 * aggregates retain their existing fragment-time handling and are outside this lowering boundary.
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
                if (call.isDistinct()) {
                    throw new StarRocksPlannerException(ErrorType.INTERNAL_ERROR,
                            "Invalid plan: optimizer DISTINCT remains on hash aggregate %s (%s): %s",
                            output, aggregate.getType(), call);
                }
                if (call.getFunction() instanceof AggregateFunction function && function.isDistinct() &&
                        !AggregateDistinctUtils.supportsNativeDistinct(function)) {
                    throw new StarRocksPlannerException(ErrorType.INTERNAL_ERROR,
                            "Invalid plan: backend DISTINCT is unsupported for hash aggregate %s (%s): %s",
                            output, aggregate.getType(), call);
                }
            });
            return visit(expression, context);
        }
    }
}
