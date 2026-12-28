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

import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptExpressionVisitor;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.OperatorBuilderFactory;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.logical.LogicalCTEConsumeOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalCTEProduceOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalRepeatOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.optimizer.task.TaskContext;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class SimplifyCaseWhenPredicateRule implements TreeRewriteRule {
    public static final SimplifyCaseWhenPredicateRule INSTANCE = new SimplifyCaseWhenPredicateRule();

    private SimplifyCaseWhenPredicateRule() {
    }

    private static final class Rewriter extends OptExpressionVisitor<Optional<OptExpression>, Void> {
        // Whether the plan producing a CTE generates nulls, by CTE id. A consumer of a shared CTE has no children, so
        // this is the only way to see what is below it. The tree is rewritten bottom-up and the producer is the first
        // child of the CTE anchor, so a CTE is recorded here before any of its consumers is visited.
        private final Map<Integer, Boolean> cteGeneratesNull = Maps.newHashMap();

        // case when simplification is a null-sensitive Rule.
        // We should not apply this rule to operators whose child produces a null output.
        private boolean hasNullableGenerateChild(OptExpression optExpression, ScalarOperator... predicates) {
            Set<ColumnRefOperator> usedColumns = Sets.newHashSet();
            for (ScalarOperator predicate : predicates) {
                usedColumns.addAll(Utils.extractColumnRef(predicate));
            }
            return generatesNull(optExpression, usedColumns);
        }

        /**
         * Whether nulls generated in {@code optExpression} may reach {@code usedColumns} without the column refs telling.
         *
         * @param usedColumns the columns of interest, or null if any column is.
         */
        private boolean generatesNull(OptExpression optExpression, Set<ColumnRefOperator> usedColumns) {
            final Operator op = optExpression.getOp();
            if (op instanceof LogicalRepeatOperator) {
                return true;
            }
            if (op instanceof LogicalJoinOperator join) {
                return join.getJoinType().isOuterJoin() || joinInputGeneratesNull(optExpression, usedColumns);
            }
            if (op instanceof LogicalCTEConsumeOperator consume && optExpression.getInputs().isEmpty()) {
                return cteGeneratesNull.getOrDefault(consume.getCteId(), true);
            }

            for (OptExpression input : optExpression.getInputs()) {
                boolean isPassedThrough = usedColumns != null &&
                        input.getRowOutputInfo().getOutputColRefs().containsAll(usedColumns);
                if (generatesNull(input, isPassedThrough ? usedColumns : null)) {
                    return true;
                }
            }

            return false;
        }

        // A join that is not an outer join passes on the nulls its inputs generate. An outer join below it makes columns
        // null whose column refs may still say NOT NULL. Only those are a problem: the simplification handles a column
        // that is known to be nullable. So look only into the inputs that provide a used NOT NULL column.
        private boolean joinInputGeneratesNull(OptExpression join, Set<ColumnRefOperator> usedColumns) {
            Set<ColumnRefOperator> inputColumns = null;
            if (usedColumns != null) {
                Projection projection = join.getOp().getProjection();
                inputColumns = Sets.newHashSet();
                for (ColumnRefOperator column : usedColumns) {
                    ScalarOperator expr = projection == null ? null : projection.getColumnRefMap().get(column);
                    inputColumns.addAll(expr == null ? List.of(column) : Utils.extractColumnRef(expr));
                }
                Set<ColumnRefOperator> provided = join.getInputs().stream()
                        .flatMap(input -> input.getRowOutputInfo().getOutputColRefs().stream())
                        .collect(Collectors.toSet());
                if (!provided.containsAll(inputColumns)) {
                    inputColumns = null;
                }
            }

            for (OptExpression input : join.getInputs()) {
                Set<ColumnRefOperator> notNullColumns = null;
                if (inputColumns != null) {
                    notNullColumns = input.getRowOutputInfo().getOutputColRefs().stream()
                            .filter(inputColumns::contains)
                            .filter(column -> !column.isNullable())
                            .collect(Collectors.toSet());
                    if (notNullColumns.isEmpty()) {
                        continue;
                    }
                }
                if (generatesNull(input, notNullColumns)) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public Optional<OptExpression> visit(OptExpression optExpression, Void context) {
            ScalarOperator predicate = optExpression.getOp().getPredicate();
            if (predicate == null || hasNullableGenerateChild(optExpression, predicate)) {
                return Optional.empty();
            }
            ScalarOperator newPredicate = ScalarOperatorRewriter.simplifyCaseWhen(predicate, true);
            if (newPredicate == predicate) {
                return Optional.empty();
            }
            Operator newOperator = OperatorBuilderFactory.build(optExpression.getOp())
                    .withOperator(optExpression.getOp())
                    .setPredicate(newPredicate).build();
            return Optional.of(OptExpression.create(newOperator, optExpression.getInputs()));
        }

        @Override
        public Optional<OptExpression> visitLogicalCTEProduce(OptExpression optExpression, Void context) {
            LogicalCTEProduceOperator produce = optExpression.getOp().cast();
            cteGeneratesNull.put(produce.getCteId(), generatesNull(optExpression, null));
            return visit(optExpression, context);
        }

        @Override
        public Optional<OptExpression> visitLogicalJoin(OptExpression optExpression, Void context) {
            LogicalJoinOperator joinOperator = optExpression.getOp().cast();
            if (hasNullableGenerateChild(optExpression, joinOperator.getOnPredicate(), joinOperator.getPredicate())) {
                return Optional.empty();
            }
            Optional<ScalarOperator> optNewOnPredicate =
                    Optional.ofNullable(joinOperator.getOnPredicate()).map(predicate -> {
                        ScalarOperator newPredicate = ScalarOperatorRewriter.simplifyCaseWhen(predicate, true);
                        return newPredicate == predicate ? null : newPredicate;
                    });
            Optional<ScalarOperator> optNewPredicate =
                    Optional.ofNullable(joinOperator.getPredicate()).map(predicate -> {
                        ScalarOperator newPredicate = ScalarOperatorRewriter.simplifyCaseWhen(predicate, true);
                        return newPredicate == predicate ? null : newPredicate;
                    });
            Operator newOperator = LogicalJoinOperator.builder().withOperator(joinOperator)
                    .setOnPredicate(optNewOnPredicate.orElse(joinOperator.getOnPredicate()))
                    .setPredicate(optNewPredicate.orElse(joinOperator.getPredicate()))
                    .build();
            return Optional.of(OptExpression.create(newOperator, optExpression.getInputs()));
        }

        private Optional<OptExpression> processImpl(OptExpression optExpression) {
            List<Optional<OptExpression>> optNewInputs =
                    optExpression.getInputs().stream()
                            .map(this::processImpl)
                            .collect(Collectors.toList());
            List<OptExpression> newInputs = IntStream.range(0, optNewInputs.size())
                    .mapToObj(i -> optNewInputs.get(i).orElse(optExpression.getInputs().get(i)))
                    .collect(Collectors.toList());

            OptExpression newExpression = OptExpression.create(optExpression.getOp(), newInputs);
            return optExpression.getOp().accept(this, newExpression, null);
        }

        public OptExpression process(OptExpression optExpression) {
            return processImpl(optExpression).orElse(optExpression);
        }
    }

    @Override
    public OptExpression rewrite(OptExpression root, TaskContext taskContext) {
        if (taskContext.getOptimizerContext().getSessionVariable().isEnableSimplifyCaseWhen()) {
            return new Rewriter().process(root);
        } else {
            return root;
        }
    }
}
