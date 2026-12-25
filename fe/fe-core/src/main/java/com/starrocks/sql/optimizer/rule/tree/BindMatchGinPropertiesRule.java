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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Table;
import com.starrocks.common.Pair;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.physical.PhysicalCTEConsumeOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalCTEProduceOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalJoinOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalSetOperation;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.MatchExprOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.task.TaskContext;
import com.starrocks.sql.optimizer.transformer.MatchGinProperties;

import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * Gives a MATCH the properties of the GIN indexes its column is read from, when planning could not: the column
 * is the output of a UNION or a CTE, and the MATCH stays above the scans (in a projection, or a predicate that
 * cannot be pushed down), so the BE evaluates it row by row.
 *
 * <p>The column is traced down the plan to the scanned columns it takes its values from. When all of them have
 * GIN indexes that tokenize alike, the MATCH gets their properties; when the indexes differ, no single tokenizer
 * fits every row, and the MATCH is rejected. A column not traced to scanned columns alone (e.g. an aggregate
 * output) is left as it is.
 */
public class BindMatchGinPropertiesRule implements TreeRewriteRule {
    @Override
    public OptExpression rewrite(OptExpression root, TaskContext taskContext) {
        // Each operator once, even where the plan shares a subtree between parents.
        Set<OptExpression> operators = Collections.newSetFromMap(new IdentityHashMap<>());
        collectOperators(root, operators);
        Map<Integer, OptExpression> cteProducers = new HashMap<>();
        for (OptExpression expr : operators) {
            if (expr.getOp() instanceof PhysicalCTEProduceOperator) {
                cteProducers.put(((PhysicalCTEProduceOperator) expr.getOp()).getCteId(), expr);
            }
        }
        Lineage lineage = new Lineage(cteProducers);
        for (OptExpression expr : operators) {
            bind(expr, lineage);
        }
        return root;
    }

    private static void collectOperators(OptExpression expr, Set<OptExpression> operators) {
        if (operators.add(expr)) {
            for (OptExpression input : expr.getInputs()) {
                collectOperators(input, operators);
            }
        }
    }

    private static void bind(OptExpression expr, Lineage lineage) {
        Operator op = expr.getOp();
        // Predicates and projections of an operator read its own output, before its projection.
        Function<MatchExprOperator, Map<String, String>> resolver = match -> resolve(expr, match, lineage);
        if (op.getPredicate() != null) {
            ScalarOperator bound = MatchGinProperties.bind(op.getPredicate(), resolver);
            if (bound != op.getPredicate()) {
                op.setPredicate(bound);
            }
        }
        if (op instanceof PhysicalJoinOperator && ((PhysicalJoinOperator) op).getOnPredicate() != null) {
            PhysicalJoinOperator join = (PhysicalJoinOperator) op;
            ScalarOperator bound = MatchGinProperties.bind(join.getOnPredicate(), resolver);
            if (bound != join.getOnPredicate()) {
                join.setOnPredicate(bound);
            }
        }
        Projection projection = op.getProjection();
        if (projection != null) {
            Map<ColumnRefOperator, ScalarOperator> columnRefMap = bindAll(projection.getColumnRefMap(), resolver);
            Map<ColumnRefOperator, ScalarOperator> commonSubOperatorMap =
                    bindAll(projection.getCommonSubOperatorMap(), resolver);
            if (columnRefMap != projection.getColumnRefMap()
                    || commonSubOperatorMap != projection.getCommonSubOperatorMap()) {
                op.setProjection(new Projection(columnRefMap, commonSubOperatorMap,
                        projection.needReuseLambdaDependentExpr()));
            }
        }
    }

    private static Map<ColumnRefOperator, ScalarOperator> bindAll(
            Map<ColumnRefOperator, ScalarOperator> scalars,
            Function<MatchExprOperator, Map<String, String>> resolver) {
        if (scalars == null) {
            return null;
        }
        Map<ColumnRefOperator, ScalarOperator> result = scalars;
        for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : scalars.entrySet()) {
            ScalarOperator bound = MatchGinProperties.bind(entry.getValue(), resolver);
            if (bound != entry.getValue()) {
                if (result == scalars) {
                    result = new HashMap<>(scalars);
                }
                result.put(entry.getKey(), bound);
            }
        }
        return result;
    }

    /**
     * Returns the properties of the GIN indexes the MATCH's column is read from in {@code expr}'s output, or null
     * when the column is not traced to scanned columns alone.
     */
    private static Map<String, String> resolve(OptExpression expr, MatchExprOperator match, Lineage lineage) {
        ColumnRefOperator column = (ColumnRefOperator) match.getChild(0);
        Set<Pair<Table, Column>> sources = lineage.traceOwnOutput(expr, column);
        if (sources == null || sources.isEmpty()) {
            return null;
        }
        Map<String, String> properties = null;
        for (Pair<Table, Column> source : sources) {
            Map<String, String> sourceProperties =
                    MatchGinProperties.resolve(match.getMatchOperator(), source.first, source.second);
            if (properties == null) {
                properties = sourceProperties;
            } else if (!MatchGinProperties.sameIndex(properties, sourceProperties)) {
                throw new SemanticException("MATCH on '" + column.getName() + "' reads columns whose GIN " +
                        "indexes tokenize differently; filter each of them before they are combined instead");
            }
        }
        return properties;
    }

    /**
     * Traces columns down the plan to the scanned columns they take their values from. A CTE producer is reached
     * through each of its consumers and a set operation's inputs may share subtrees, so every (operator, column) is
     * traced once and its scanned columns are kept as a set: the work stays linear in the plan size.
     */
    private static final class Lineage {
        // Absent from the inner map: not traced yet; mapped to UNTRACED: not traced to scanned columns alone.
        private static final Set<Pair<Table, Column>> UNTRACED = Collections.emptySet();

        private final Map<Integer, OptExpression> cteProducers;
        private final Map<OptExpression, Map<ColumnRefOperator, Set<Pair<Table, Column>>>> traced =
                new IdentityHashMap<>();

        Lineage(Map<Integer, OptExpression> cteProducers) {
            this.cteProducers = cteProducers;
        }

        // Traces a column of what expr outputs after its projection; null when not traced to scanned columns alone.
        Set<Pair<Table, Column>> traceOutput(OptExpression expr, ColumnRefOperator column) {
            Map<ColumnRefOperator, Set<Pair<Table, Column>>> columns =
                    traced.computeIfAbsent(expr, k -> new HashMap<>());
            Set<Pair<Table, Column>> sources = columns.get(column);
            if (sources == null) {
                sources = traceOutputUncached(expr, column);
                columns.put(column, sources == null ? UNTRACED : sources);
            }
            return sources == UNTRACED ? null : sources;
        }

        private Set<Pair<Table, Column>> traceOutputUncached(OptExpression expr, ColumnRefOperator column) {
            Projection projection = expr.getOp().getProjection();
            if (projection != null) {
                ScalarOperator projected = projection.resolveColumnRef(column);
                if (!(projected instanceof ColumnRefOperator)) {
                    return null;
                }
                column = (ColumnRefOperator) projected;
            }
            return traceOwnOutput(expr, column);
        }

        // Traces a column of what expr outputs before its projection; null when not traced to scanned columns alone.
        Set<Pair<Table, Column>> traceOwnOutput(OptExpression expr, ColumnRefOperator column) {
            Operator op = expr.getOp();
            if (op instanceof PhysicalScanOperator) {
                PhysicalScanOperator scan = (PhysicalScanOperator) op;
                Column scanned = scan.getColRefToColumnMetaMap().get(column);
                return scanned == null ? null : Set.of(Pair.create(scan.getTable(), scanned));
            }
            if (op instanceof PhysicalSetOperation) {
                PhysicalSetOperation setOperation = (PhysicalSetOperation) op;
                int index = setOperation.getOutputColumnRefOp().indexOf(column);
                if (index < 0) {
                    return null;
                }
                Set<Pair<Table, Column>> sources = new LinkedHashSet<>();
                for (int i = 0; i < expr.arity(); i++) {
                    Set<Pair<Table, Column>> input =
                            traceOutput(expr.inputAt(i), setOperation.getChildOutputColumns().get(i).get(index));
                    if (input == null) {
                        return null;
                    }
                    sources.addAll(input);
                }
                return sources;
            }
            if (op instanceof PhysicalCTEConsumeOperator) {
                PhysicalCTEConsumeOperator consume = (PhysicalCTEConsumeOperator) op;
                ColumnRefOperator produced = consume.getCteOutputColumnRefMap().get(column);
                OptExpression producer = cteProducers.get(consume.getCteId());
                return produced == null || producer == null ? null : traceOutput(producer, produced);
            }
            // Any other operator passes on the columns of its inputs unchanged, and outputs new ones for what it
            // computes (aggregates, window functions, ...), which are not traced.
            for (OptExpression input : expr.getInputs()) {
                if (input.getOutputColumns().contains(column)) {
                    return traceOutput(input, column);
                }
            }
            return null;
        }
    }
}
