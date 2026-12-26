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

import com.starrocks.catalog.FunctionSet;
import com.starrocks.common.VectorIndexParams;
import com.starrocks.connector.paimon.PaimonGlobalIndexMode;
import com.starrocks.connector.paimon.PaimonVectorSearchQuery;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalCTEConsumeOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalLimitOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalSetOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTopNOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalWindowOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalValuesOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.transformation.VectorPlanRewriteUtils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Keeps an explicit ANN-only request from disappearing when the vector rewrite cannot run. */
public final class PaimonAnnIndexedOnlyGuard {
    private static final PaimonAnnIndexedOnlyGuard DISABLED = new PaimonAnnIndexedOnlyGuard(List.of());

    private record Target(int columnId, VectorIndexParams.MetricsType metric, long k) {
    }

    private final List<Target> targets;

    private PaimonAnnIndexedOnlyGuard(List<Target> targets) {
        this.targets = List.copyOf(targets);
    }

    public static PaimonAnnIndexedOnlyGuard capture(OptExpression original, OptimizerContext context) {
        if (!context.getSessionVariable().isPaimonAnnIndexedOnly()
                || context.getOptimizerOptions().isRuleBased()) {
            return DISABLED;
        }
        Map<ColumnRefOperator, ScalarOperator> definitions = new HashMap<>();
        Set<ColumnRefOperator> paimonColumns = new HashSet<>();
        collectDefinitions(original, definitions, paimonColumns);
        // A UNION/CTE can hide the original relation id. Such unsupported shapes must fail closed,
        // rather than being mistaken for a scalar query because the vector column was renamed.
        Map<ColumnRefOperator, List<ColumnRefOperator>> aliases = new HashMap<>();
        collectAliases(original, aliases);
        int previous;
        do {
            previous = paimonColumns.size();
            aliases.forEach((output, inputs) -> {
                Set<ColumnRefOperator> sources = new HashSet<>();
                for (ColumnRefOperator input : inputs) {
                    collectPaimonColumns(input, definitions, paimonColumns, sources, new HashSet<>());
                }
                if (!sources.isEmpty()) {
                    paimonColumns.add(output);
                }
            });
        } while (paimonColumns.size() != previous);
        List<Target> targets = new ArrayList<>();
        collectTargets(original, -1, 0, definitions, aliases, paimonColumns, targets);
        if (targets.isEmpty()) {
            return DISABLED;
        }
        if (!(context.getStatement() instanceof QueryStatement query) || query.hasOutFileClause()
                || context.isMaterializedViewRefresh()) {
            throw rejected("is supported only for read-only ANN queries, not writes or materialized-view refresh");
        }
        PaimonGlobalIndexMode mode = context.getSessionVariable().getPaimonGlobalIndexMode();
        if (mode != PaimonGlobalIndexMode.AUTO && mode != PaimonGlobalIndexMode.DISTRIBUTED) {
            throw rejected("requires paimon_global_index_mode=auto or distributed for the target ANN query");
        }
        return new PaimonAnnIndexedOnlyGuard(targets);
    }

    private static void collectDefinitions(OptExpression tree, Map<ColumnRefOperator, ScalarOperator> definitions,
                                           Set<ColumnRefOperator> paimonColumns) {
        if (tree.getOp() instanceof LogicalPaimonScanOperator scan) {
            paimonColumns.addAll(scan.getColRefToColumnMetaMap().keySet());
        }
        if (tree.getOp() instanceof LogicalProjectOperator project) {
            addDefinitions(definitions, project.getColumnRefMap());
        } else if (tree.getOp() instanceof LogicalAggregationOperator aggregate) {
            addDefinitions(definitions, aggregate.getAggregations());
        } else if (tree.getOp() instanceof LogicalWindowOperator window) {
            addDefinitions(definitions, window.getWindowCall());
        }
        if (tree.getOp().getProjection() != null) {
            addDefinitions(definitions, tree.getOp().getProjection().getColumnRefMap());
        }
        tree.getInputs().forEach(child -> collectDefinitions(child, definitions, paimonColumns));
    }

    private static void addDefinitions(Map<ColumnRefOperator, ScalarOperator> definitions,
                                       Map<ColumnRefOperator, ? extends ScalarOperator> projection) {
        projection.forEach((column, expression) -> {
            if (!column.equals(expression)) {
                definitions.put(column, expression);
            }
        });
    }

    private static void collectAliases(OptExpression tree,
                                        Map<ColumnRefOperator, List<ColumnRefOperator>> aliases) {
        if (tree.getOp() instanceof LogicalSetOperator set) {
            for (ColumnRefOperator output : set.getOutputColumnRefOp()) {
                aliases.put(output, set.resolveColumnRef(output));
            }
        } else if (tree.getOp() instanceof LogicalCTEConsumeOperator consume) {
            consume.getCteOutputColumnRefMap().forEach((output, input) -> aliases.put(output, List.of(input)));
        }
        tree.getInputs().forEach(child -> collectAliases(child, aliases));
    }

    // The input to the optimizer has LIMIT over ORDER BY; the TopN's own limit may not be set yet.
    private static void collectTargets(OptExpression tree, long limit, long offset,
                                       Map<ColumnRefOperator, ScalarOperator> definitions,
                                       Map<ColumnRefOperator, List<ColumnRefOperator>> aliases,
                                       Set<ColumnRefOperator> paimonColumns, List<Target> targets) {
        if (tree.getOp() instanceof LogicalLimitOperator logicalLimit) {
            limit = logicalLimit.getLimit();
            offset = logicalLimit.getOffset();
        }
        if (tree.getOp() instanceof LogicalTopNOperator topN) {
            long requestedLimit = topN.hasLimit() ? topN.getLimit() : limit;
            long requestedOffset = topN.hasLimit() ? topN.getOffset() : offset;
            if (requestedLimit > 0 && !topN.getOrderByElements().isEmpty()) {
                var ordering = topN.getOrderByElements().get(0);
                List<CallOperator> scores = new ArrayList<>();
                collectAnnScores(ordering.getColumnRef(), definitions, aliases, scores, new HashSet<>());
                for (CallOperator call : scores) {
                    Set<ColumnRefOperator> columns = new HashSet<>();
                    collectPaimonColumns(call, definitions, paimonColumns, columns, new HashSet<>());
                    long k;
                    try {
                        k = Math.addExact(requestedLimit, requestedOffset);
                    } catch (ArithmeticException overflow) {
                        throw rejected("cannot execute the requested LIMIT and OFFSET");
                    }
                    for (ColumnRefOperator column : columns) {
                        targets.add(new Target(column.getId(),
                                VectorPlanRewriteUtils.resolveMetricType(call.getFnName(), ordering.isAscending()), k));
                    }
                }
            }
            limit = -1;
            offset = 0;
        } else if (tree.getInputs().size() != 1) {
            limit = -1;
            offset = 0;
        }
        for (OptExpression child : tree.getInputs()) {
            collectTargets(child, limit, offset, definitions, aliases, paimonColumns, targets);
        }
    }

    private static boolean isAnnFunction(String name) {
        return switch (name.toLowerCase(Locale.ROOT)) {
            case FunctionSet.APPROX_L2_DISTANCE, FunctionSet.APPROX_COSINE_SIMILARITY,
                    FunctionSet.APPROX_INNER_PRODUCT -> true;
            default -> false;
        };
    }

    private static ScalarOperator resolve(ScalarOperator expression,
                                          Map<ColumnRefOperator, ScalarOperator> definitions) {
        Set<ColumnRefOperator> visited = new HashSet<>();
        while (expression instanceof ColumnRefOperator column && visited.add(column)
                && definitions.containsKey(column)) {
            expression = definitions.get(column);
        }
        return expression;
    }

    private static ScalarOperator resolveScore(ScalarOperator expression,
                                               Map<ColumnRefOperator, ScalarOperator> definitions) {
        Set<ScalarOperator> visited = new HashSet<>();
        while (visited.add(expression)) {
            ScalarOperator expanded = VectorPlanRewriteUtils.unwrapFloatingPointCast(resolve(expression, definitions));
            if (expanded == expression) {
                return expression;
            }
            expression = expanded;
        }
        return expression;
    }

    private static void collectAnnScores(ScalarOperator expression,
                                          Map<ColumnRefOperator, ScalarOperator> definitions,
                                          Map<ColumnRefOperator, List<ColumnRefOperator>> aliases,
                                          List<CallOperator> scores, Set<ScalarOperator> visited) {
        expression = resolveScore(expression, definitions);
        if (!visited.add(expression)) {
            return;
        }
        if (expression instanceof CallOperator call && isAnnFunction(call.getFnName())) {
            scores.add(call);
        } else if (expression instanceof ColumnRefOperator column && aliases.containsKey(column)) {
            for (ColumnRefOperator input : aliases.get(column)) {
                collectAnnScores(input, definitions, aliases, scores, visited);
            }
        }
    }

    private static void collectPaimonColumns(ScalarOperator expression,
                                             Map<ColumnRefOperator, ScalarOperator> definitions,
                                             Set<ColumnRefOperator> paimonColumns, Set<ColumnRefOperator> selected,
                                             Set<ColumnRefOperator> visited) {
        if (expression instanceof ColumnRefOperator column) {
            if (!visited.add(column)) {
                return;
            }
            if (paimonColumns.contains(column)) {
                selected.add(column);
            } else if (definitions.containsKey(column)) {
                collectPaimonColumns(definitions.get(column), definitions, paimonColumns, selected, visited);
            }
            return;
        }
        for (ScalarOperator child : expression.getChildren()) {
            collectPaimonColumns(child, definitions, paimonColumns, selected, visited);
        }
    }

    public void validate(OptExpression result) {
        if (targets.isEmpty() || isKnownEmpty(result)) {
            return;
        }
        List<PhysicalPaimonScanOperator> scans = new ArrayList<>();
        collectScans(result, scans);
        for (Target target : targets) {
            boolean preserved = scans.stream().anyMatch(scan -> {
                PaimonVectorSearchQuery vector = scan.getVectorSearchQuery();
                return vector != null && vector.metricType() == target.metric() && vector.k() == target.k()
                        && scan.getColRefToColumnMetaMap().entrySet().stream().anyMatch(entry ->
                        entry.getKey().getId() == target.columnId()
                                && entry.getValue().getName().equals(vector.columnName()));
            });
            if (!preserved) {
                throw rejected("cannot preserve the target ANN search; its query shape or parameters are unsupported");
            }
        }
    }

    private static boolean isKnownEmpty(OptExpression tree) {
        if (tree.getOp() instanceof PhysicalValuesOperator values) {
            return values.getRows().isEmpty();
        }
        if (tree.getInputs().size() != 1) {
            return false;
        }
        return switch (tree.getOp().getOpType()) {
            case PHYSICAL_PROJECT, PHYSICAL_TOPN, PHYSICAL_FILTER, PHYSICAL_DISTRIBUTION, PHYSICAL_LIMIT ->
                    isKnownEmpty(tree.inputAt(0));
            default -> false;
        };
    }

    private static void collectScans(OptExpression tree, List<PhysicalPaimonScanOperator> scans) {
        if (tree.getOp() instanceof PhysicalPaimonScanOperator scan) {
            scans.add(scan);
        }
        tree.getInputs().forEach(child -> collectScans(child, scans));
    }

    private static SemanticException rejected(String reason) {
        return new SemanticException("paimon_ann_indexed_only " + reason + "; disable it to allow a full scan");
    }
}
