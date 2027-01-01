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

package com.starrocks.sql.optimizer.rule.tree;

import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptExpressionVisitor;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHashAggregateOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalTopNOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalWindowOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.rewrite.AggregateDistinctUtils;
import com.starrocks.sql.optimizer.task.TaskContext;

import java.util.LinkedHashMap;
import java.util.Map;

/** Resolve aggregate DISTINCT execution requirements after splitting, dictionary rewriting and plan tuning. */
public class RewriteDistinctAggregateRule implements TreeRewriteRule {
    @Override
    public OptExpression rewrite(OptExpression root, TaskContext taskContext) {
        return root.getOp().accept(new Visitor(), root, null);
    }

    private static class Visitor extends OptExpressionVisitor<OptExpression, Void> {
        @Override
        public OptExpression visit(OptExpression expression, Void context) {
            for (int i = 0; i < expression.arity(); i++) {
                OptExpression child = expression.inputAt(i);
                expression.setChild(i, child.getOp().accept(this, child, context));
            }
            return expression;
        }

        @Override
        public OptExpression visitPhysicalHashAggregate(OptExpression expression, Void context) {
            visit(expression, context);
            PhysicalHashAggregateOperator aggregate = expression.getOp().cast();
            if (aggregate.getAggregations().values().stream().noneMatch(CallOperator::isDistinct)) {
                return expression;
            }
            Map<ColumnRefOperator, CallOperator> rewritten = new LinkedHashMap<>();
            aggregate.getAggregations().forEach((column, call) ->
                    rewritten.put(column, AggregateDistinctUtils.rewriteForExecution(call, aggregate)));
            aggregate.setAggregations(rewritten);
            return expression;
        }

        @Override
        public OptExpression visitPhysicalAnalytic(OptExpression expression, Void context) {
            visit(expression, context);
            PhysicalWindowOperator window = expression.getOp().cast();
            if (window.getAnalyticCall().values().stream().noneMatch(CallOperator::isDistinct)) {
                return expression;
            }
            Map<ColumnRefOperator, CallOperator> rewritten = new LinkedHashMap<>();
            window.getAnalyticCall().forEach((column, call) ->
                    rewritten.put(column, AggregateDistinctUtils.rewriteForExecution(call, window)));
            return replaceOperator(expression, window.withAnalyticCalls(rewritten));
        }

        @Override
        public OptExpression visitPhysicalTopN(OptExpression expression, Void context) {
            visit(expression, context);
            PhysicalTopNOperator topN = expression.getOp().cast();
            if (topN.getPreAggCall() == null || topN.getPreAggCall().values().stream().noneMatch(CallOperator::isDistinct)) {
                return expression;
            }
            Map<ColumnRefOperator, CallOperator> rewritten = new LinkedHashMap<>();
            topN.getPreAggCall().keySet().forEach(column ->
                    rewritten.put(column, AggregateDistinctUtils.rewriteForExecution(column, topN)));
            PhysicalTopNOperator replacement = PhysicalTopNOperator.builder().withOperator(topN)
                    .setPreAggregate(rewritten).build();
            return replaceOperator(expression, replacement);
        }

        private OptExpression replaceOperator(OptExpression expression, Operator operator) {
            OptExpression result = OptExpression.builder().with(expression).setOp(operator).build();
            // Builder.with copies all other OptExpression fields. Binding-only rewrites also preserve
            // the constraints and distribution requirement that the builder leaves unset.
            result.setConstraints(expression.getConstraints());
            result.setExistRequiredDistribution(expression.isExistRequiredDistribution());
            return result;
        }
    }
}
