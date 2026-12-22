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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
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
        Map<Integer, OptExpression> cteProducers = new HashMap<>();
        collectCteProducers(root, cteProducers);
        bind(root, cteProducers);
        return root;
    }

    private static void collectCteProducers(OptExpression expr, Map<Integer, OptExpression> producers) {
        if (expr.getOp() instanceof PhysicalCTEProduceOperator) {
            producers.put(((PhysicalCTEProduceOperator) expr.getOp()).getCteId(), expr);
        }
        for (OptExpression input : expr.getInputs()) {
            collectCteProducers(input, producers);
        }
    }

    private static void bind(OptExpression expr, Map<Integer, OptExpression> cteProducers) {
        for (OptExpression input : expr.getInputs()) {
            bind(input, cteProducers);
        }
        Operator op = expr.getOp();
        // Predicates and projections of an operator read its own output, before its projection.
        Function<MatchExprOperator, Map<String, String>> resolver = match -> resolve(expr, match, cteProducers);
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
    private static Map<String, String> resolve(OptExpression expr, MatchExprOperator match,
                                               Map<Integer, OptExpression> cteProducers) {
        ColumnRefOperator column = (ColumnRefOperator) match.getChild(0);
        List<Pair<Table, Column>> sources = new ArrayList<>();
        if (!traceOwnOutput(expr, column, cteProducers, sources) || sources.isEmpty()) {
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

    // Traces a column of what expr outputs after its projection.
    private static boolean traceOutput(OptExpression expr, ColumnRefOperator column,
                                       Map<Integer, OptExpression> cteProducers, List<Pair<Table, Column>> sources) {
        Projection projection = expr.getOp().getProjection();
        if (projection != null) {
            ScalarOperator projected = projection.resolveColumnRef(column);
            if (!(projected instanceof ColumnRefOperator)) {
                return false;
            }
            column = (ColumnRefOperator) projected;
        }
        return traceOwnOutput(expr, column, cteProducers, sources);
    }

    // Traces a column of what expr outputs before its projection, adding the scanned columns it comes from.
    private static boolean traceOwnOutput(OptExpression expr, ColumnRefOperator column,
                                          Map<Integer, OptExpression> cteProducers,
                                          List<Pair<Table, Column>> sources) {
        Operator op = expr.getOp();
        if (op instanceof PhysicalScanOperator) {
            PhysicalScanOperator scan = (PhysicalScanOperator) op;
            Column scanned = scan.getColRefToColumnMetaMap().get(column);
            if (scanned == null) {
                return false;
            }
            sources.add(Pair.create(scan.getTable(), scanned));
            return true;
        }
        if (op instanceof PhysicalSetOperation) {
            PhysicalSetOperation setOperation = (PhysicalSetOperation) op;
            int index = setOperation.getOutputColumnRefOp().indexOf(column);
            if (index < 0) {
                return false;
            }
            for (int i = 0; i < expr.arity(); i++) {
                if (!traceOutput(expr.inputAt(i), setOperation.getChildOutputColumns().get(i).get(index),
                        cteProducers, sources)) {
                    return false;
                }
            }
            return true;
        }
        if (op instanceof PhysicalCTEConsumeOperator) {
            PhysicalCTEConsumeOperator consume = (PhysicalCTEConsumeOperator) op;
            ColumnRefOperator produced = consume.getCteOutputColumnRefMap().get(column);
            OptExpression producer = cteProducers.get(consume.getCteId());
            return produced != null && producer != null && traceOutput(producer, produced, cteProducers, sources);
        }
        // Any other operator passes on the columns of its inputs unchanged, and outputs new ones for what it
        // computes (aggregates, window functions, ...), which are not traced.
        for (OptExpression input : expr.getInputs()) {
            if (input.getOutputColumns().contains(column)) {
                return traceOutput(input, column, cteProducers, sources);
            }
        }
        return false;
    }
}
