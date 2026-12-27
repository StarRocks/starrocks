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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.AggType;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalCTEAnchorOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalCTEConsumeOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalFilterOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalUnionOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.RuleType;
import com.starrocks.sql.optimizer.rule.transformation.materialization.OptExpressionDuplicator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Pre-filter the aggregation of a shared CTE with the keys its consumers can match.
 *
 * <p>A join above a CTE consumer cannot filter the producer: runtime filters do not cross the multicast, and
 * PushLimitAndFilterToCTEProduceRule only collects predicates that sit on the consumer itself. When every consumer
 * is joined on the same group key with a small filtered table, e.g. (TPC-DS Q59)
 * <pre>
 * WITH wss AS (SELECT d_week_seq, sum(...) FROM store_sales JOIN date_dim ON ... GROUP BY d_week_seq)
 * SELECT ... FROM (SELECT ... FROM wss JOIN date_dim d ON d.d_week_seq = wss.d_week_seq AND d.d_month_seq IN (P1)) y
 *            JOIN (SELECT ... FROM wss JOIN date_dim d ON d.d_week_seq = wss.d_week_seq AND d.d_month_seq IN (P2)) x
 * </pre>
 * the producer is planned as if it were written
 * <pre>
 * SELECT d_week_seq, sum(...) FROM store_sales JOIN date_dim ON ...
 * WHERE d_week_seq IN (SELECT d_week_seq FROM date_dim WHERE d_month_seq IN (P1)
 *                      UNION ALL SELECT d_week_seq FROM date_dim WHERE d_month_seq IN (P2))
 * GROUP BY d_week_seq
 * </pre>
 * and the semi join is pushed onto the table the key comes from, so its result feeds an ordinary runtime filter.
 *
 * <p>Soundness: every operator between a consumer and the join its keys are taken from keeps or drops each consumer
 * row independently of the others, and that join drops the rows whose key is not in the key set. So a consumer only
 * needs the producer rows whose key is in its key set, and the producer needs the union over ALL consumers: one
 * consumer without a key set disables the rewrite. The key is a group key, so filtering on it commutes with the
 * aggregation. The consumer-side joins stay in place.
 */
public class CTESemiJoinReductionRule extends TransformationRule {
    // The key set must drop at least half of the producer's keys, so that the estimate can be off by a fair amount
    // before the extra scans and the semi join buy nothing.
    private static final double MAX_KEY_RATIO = 0.5;
    // Below this the producer is too cheap to be worth reading the filtering tables a second time.
    private static final double MIN_INPUT_ROWS = 1_000_000;

    // the rewritten plan reuses the anchor operator, do not fire on it again
    private final Set<Operator> rewrittenAnchors = Sets.newIdentityHashSet();

    public CTESemiJoinReductionRule() {
        super(RuleType.TF_CTE_SEMI_JOIN_REDUCTION,
                Pattern.create(OperatorType.LOGICAL_CTE_ANCHOR, OperatorType.PATTERN_LEAF, OperatorType.PATTERN_LEAF));
    }

    @Override
    public boolean check(OptExpression input, OptimizerContext context) {
        return context.getSessionVariable().isEnableCteSemiJoinReduction() && !rewrittenAnchors.contains(input.getOp());
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {
        OptExpression produce = input.inputAt(0);
        Producer producer = Producer.collect(produce);
        if (producer == null) {
            return Collections.emptyList();
        }

        int cteId = ((LogicalCTEAnchorOperator) input.getOp()).getCteId();
        List<List<KeySource>> consumers = Lists.newArrayList();
        collectConsumers(input.inputAt(1), cteId, Lists.newArrayList(), producer, consumers);
        // a single consumer is inlined, and then runtime filters reach the scans by themselves
        if (consumers.size() < 2 || consumers.stream().anyMatch(List::isEmpty)) {
            return Collections.emptyList();
        }

        List<KeySource> keySet = chooseKeySet(producer, consumers, context);
        if (keySet == null) {
            return Collections.emptyList();
        }
        OptExpression aggInput = createSemiJoin(producer.agg.inputAt(0), keySet, context);
        if (aggInput == null) {
            return Collections.emptyList();
        }
        rewrittenAnchors.add(input.getOp());
        return Lists.newArrayList(OptExpression.create(input.getOp(), producer.rebuild(aggInput), input.inputAt(1)));
    }

    /**
     * The producer: the aggregation and the projects / filters above it.
     */
    private static final class Producer {
        // top-down from the produce operator, the aggregation excluded
        final List<OptExpression> nodes = Lists.newArrayList();
        OptExpression agg;

        static Producer collect(OptExpression produce) {
            Producer producer = new Producer();
            producer.nodes.add(produce);
            OptExpression cur = produce.inputAt(0);
            while (true) {
                Operator op = cur.getOp();
                if (!isRowWise(op)) {
                    return null;
                }
                if (op instanceof LogicalAggregationOperator) {
                    LogicalAggregationOperator aggOp = (LogicalAggregationOperator) op;
                    if (aggOp.getType() != AggType.GLOBAL || aggOp.isSplit() || aggOp.getGroupingKeys().isEmpty()
                            || cur.inputAt(0).getOp().getOpType() == OperatorType.LOGICAL_REPEAT) {
                        return null;
                    }
                    producer.agg = cur;
                    return producer;
                }
                if (!(op instanceof LogicalProjectOperator) && !(op instanceof LogicalFilterOperator)) {
                    return null;
                }
                producer.nodes.add(cur);
                cur = cur.inputAt(0);
            }
        }

        /**
         * The group key a column of the producer's output is a plain rename of, or null.
         */
        ColumnRefOperator resolveToGroupKey(ColumnRefOperator column) {
            ColumnRefOperator cur = column;
            for (OptExpression node : nodes) {
                if (node.getOp() instanceof LogicalProjectOperator) {
                    ScalarOperator mapped = ((LogicalProjectOperator) node.getOp()).getColumnRefMap().get(cur);
                    if (!(mapped instanceof ColumnRefOperator)) {
                        return null;
                    }
                    cur = (ColumnRefOperator) mapped;
                }
            }
            return ((LogicalAggregationOperator) agg.getOp()).getGroupingKeys().contains(cur) ? cur : null;
        }

        OptExpression rebuild(OptExpression aggInput) {
            OptExpression child = OptExpression.create(agg.getOp(), aggInput);
            for (int i = nodes.size() - 1; i >= 0; i--) {
                child = OptExpression.create(nodes.get(i).getOp(), child);
            }
            return child;
        }
    }

    /**
     * {@code column} of {@code scan} (a scan with only projects and filters on it) contains every value of
     * {@code groupKey} one consumer can match.
     */
    private static final class KeySource {
        final ColumnRefOperator groupKey;
        final OptExpression scan;
        final ColumnRefOperator column;

        KeySource(ColumnRefOperator groupKey, OptExpression scan, ColumnRefOperator column) {
            this.groupKey = groupKey;
            this.scan = scan;
            this.column = column;
        }
    }

    // Dropping input rows of such an operator early changes nothing but the output rows they would have produced.
    private static boolean isRowWise(Operator op) {
        return op.getProjection() == null && !op.hasLimit() && !OuterJoinSemiJoinReductionRule.hasNonDeterministicExpr(op);
    }

    // The inlined copies under other consumers are searched as well: they become real consumers if those are inlined.
    private static void collectConsumers(OptExpression node, int cteId, List<OptExpression> path, Producer producer,
                                         List<List<KeySource>> consumers) {
        if (node.getOp() instanceof LogicalCTEConsumeOperator
                && ((LogicalCTEConsumeOperator) node.getOp()).getCteId() == cteId) {
            consumers.add(collectKeySources(node, path, producer));
            return;
        }
        path.add(node);
        for (OptExpression child : node.getInputs()) {
            collectConsumers(child, cteId, path, producer, consumers);
        }
        path.remove(path.size() - 1);
    }

    private static List<KeySource> collectKeySources(OptExpression consume, List<OptExpression> path,
                                                     Producer producer) {
        List<KeySource> sources = Lists.newArrayList();
        if (!isRowWise(consume.getOp())) {
            return sources;
        }
        // column visible at the current node -> group key of the producer
        Map<ColumnRefOperator, ColumnRefOperator> keys = Maps.newHashMap();
        ((LogicalCTEConsumeOperator) consume.getOp()).getCteOutputColumnRefMap().forEach((column, produced) -> {
            ColumnRefOperator key = producer.resolveToGroupKey(produced);
            if (key != null && OuterJoinSemiJoinReductionRule.isSupportedKeyType(key.getType())) {
                keys.put(column, key);
            }
        });

        OptExpression child = consume;
        for (int i = path.size() - 1; i >= 0 && !keys.isEmpty(); i--) {
            OptExpression node = path.get(i);
            Operator op = node.getOp();
            if (!isRowWise(op)) {
                break;
            }
            if (op instanceof LogicalProjectOperator) {
                Map<ColumnRefOperator, ColumnRefOperator> renamed = Maps.newHashMap();
                ((LogicalProjectOperator) op).getColumnRefMap().forEach((column, expr) -> {
                    if (expr instanceof ColumnRefOperator && keys.containsKey(expr)) {
                        renamed.put(column, keys.get(expr));
                    }
                });
                keys.clear();
                keys.putAll(renamed);
            } else if (op instanceof LogicalJoinOperator) {
                LogicalJoinOperator join = (LogicalJoinOperator) op;
                JoinOperator type = join.getJoinType();
                boolean onLeft = node.inputAt(0) == child;
                boolean filters = type == JoinOperator.INNER_JOIN || (onLeft && type == JoinOperator.LEFT_SEMI_JOIN);
                boolean preserves = type == JoinOperator.CROSS_JOIN
                        || (onLeft && (type == JoinOperator.LEFT_OUTER_JOIN || type == JoinOperator.LEFT_ANTI_JOIN));
                if (!filters && !preserves) {
                    break;
                }
                if (filters) {
                    collectKeySources(join, node.inputAt(onLeft ? 1 : 0), keys, sources);
                }
            } else if (!(op instanceof LogicalFilterOperator)) {
                break;
            }
            child = node;
        }
        return sources;
    }

    private static void collectKeySources(LogicalJoinOperator join, OptExpression otherSide,
                                          Map<ColumnRefOperator, ColumnRefOperator> keys, List<KeySource> sources) {
        for (ScalarOperator conjunct : Utils.extractConjuncts(join.getOnPredicate())) {
            if (!(conjunct instanceof BinaryPredicateOperator)
                    || ((BinaryPredicateOperator) conjunct).getBinaryType() != BinaryType.EQ
                    || !conjunct.getChild(0).isColumnRef() || !conjunct.getChild(1).isColumnRef()) {
                continue;
            }
            ColumnRefOperator mine = (ColumnRefOperator) conjunct.getChild(0);
            ColumnRefOperator other = (ColumnRefOperator) conjunct.getChild(1);
            if (!keys.containsKey(mine)) {
                ColumnRefOperator tmp = mine;
                mine = other;
                other = tmp;
            }
            ColumnRefOperator key = keys.get(mine);
            if (key == null || !otherSide.getOutputColumns().contains(other) || !key.getType().equals(other.getType())) {
                continue;
            }
            KeySource source = findKeySource(key, otherSide, other);
            if (source != null) {
                sources.add(source);
            }
        }
    }

    /**
     * Follow a column down to the scan it is read from. Every operator passed on the way only drops, repeats or
     * null-extends the scan's rows, so the scan holds a superset of the column's non-null values. Only a plain scan
     * is accepted: the key set is a second read of it.
     */
    private static KeySource findKeySource(ColumnRefOperator key, OptExpression node, ColumnRefOperator column) {
        ColumnRefOperator curColumn = column;
        OptExpression cur = node;
        // the highest node with only projects and filters between it and the scan, and the column there
        OptExpression top = null;
        ColumnRefOperator topColumn = null;
        while (true) {
            Operator op = cur.getOp();
            if (!isRowWise(op)) {
                return null;
            }
            if (top == null) {
                top = cur;
                topColumn = curColumn;
            }
            if (op instanceof LogicalScanOperator) {
                // a second read of a sampled table returns other rows
                if (op instanceof LogicalOlapScanOperator && ((LogicalOlapScanOperator) op).isSample()) {
                    return null;
                }
                return new KeySource(key, top, topColumn);
            } else if (op instanceof LogicalProjectOperator) {
                ScalarOperator mapped = ((LogicalProjectOperator) op).getColumnRefMap().get(curColumn);
                if (!(mapped instanceof ColumnRefOperator)) {
                    return null;
                }
                curColumn = (ColumnRefOperator) mapped;
                cur = cur.inputAt(0);
            } else if (op instanceof LogicalFilterOperator) {
                cur = cur.inputAt(0);
            } else if (op instanceof LogicalJoinOperator) {
                top = null;
                cur = cur.inputAt(cur.inputAt(0).getOutputColumns().contains(curColumn) ? 0 : 1);
            } else {
                return null;
            }
        }
    }

    /**
     * One source per consumer, all on the same group key, that leave the fewest keys; null when it is not worth it.
     */
    private static List<KeySource> chooseKeySet(Producer producer, List<List<KeySource>> consumers,
                                                OptimizerContext context) {
        Utils.calculateStatistics(producer.agg.inputAt(0), context);
        Statistics inputStats = producer.agg.inputAt(0).getStatistics();
        if (inputStats == null || inputStats.getOutputRowCount() < MIN_INPUT_ROWS) {
            return null;
        }

        List<KeySource> best = null;
        double bestRatio = MAX_KEY_RATIO;
        for (ColumnRefOperator key : ((LogicalAggregationOperator) producer.agg.getOp()).getGroupingKeys()) {
            ColumnStatistic keyStats = inputStats.getColumnStatistics().get(key);
            if (keyStats == null || keyStats.isUnknown()) {
                continue;
            }
            List<KeySource> chosen = Lists.newArrayList();
            double keySetScanRows = 0;
            double keySetNdv = 0;
            for (List<KeySource> sources : consumers) {
                KeySource smallest = null;
                double smallestNdv = Double.MAX_VALUE;
                for (KeySource source : sources) {
                    if (!source.groupKey.equals(key)) {
                        continue;
                    }
                    double ndv = estimateKeys(source, context);
                    if (ndv < smallestNdv) {
                        smallest = source;
                        smallestNdv = ndv;
                    }
                }
                if (smallest == null) {
                    break;
                }
                chosen.add(smallest);
                keySetNdv += smallestNdv;
                keySetScanRows += estimateScanRows(smallest);
            }
            double ratio = keySetNdv / Math.max(1, keyStats.getDistinctValuesCount());
            // the rows scanned for the key set must be fewer than the rows it saves; false for an unknown (NaN) count
            if (chosen.size() == consumers.size() && ratio <= bestRatio
                    && keySetScanRows < (1 - ratio) * inputStats.getOutputRowCount()
                    && filterReachesLargeInput(producer, key, ratio)) {
                best = chosen;
                bestRatio = ratio;
            }
        }
        return best;
    }

    /**
     * The semi join ends up on the table the key comes from (see pushDownSemiJoin). If that table is small, the rows
     * to save are on the other side of a join above it, and a runtime filter only gets there when the key's side is
     * the build side. That fails when the aggregation can be pre-computed below the join: with GROUP BY d_week_seq
     * alone (TPC-DS Q02) the fact side shrinks to one row per ss_sold_date_sk, fewer than date_dim has, so it becomes
     * the build side itself, is scanned in full, and the key set is read for nothing.
     */
    private static boolean filterReachesLargeInput(Producer producer, ColumnRefOperator key, double ratio) {
        ColumnRefSet keys = new ColumnRefSet(key.getId());
        // columns of the current node that a pre-aggregation right on top of it has to keep
        ColumnRefSet required = new ColumnRefSet(((LogicalAggregationOperator) producer.agg.getOp()).getGroupingKeys());
        OptExpression node = producer.agg.inputAt(0);
        while (true) {
            Operator op = node.getOp();
            if (!isRowWise(op)) {
                break;
            }
            if (op instanceof LogicalProjectOperator) {
                LogicalProjectOperator project = (LogicalProjectOperator) op;
                if (!OuterJoinSemiJoinReductionRule.passesThrough(project, keys)) {
                    break;
                }
                ColumnRefSet below = new ColumnRefSet();
                for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : project.getColumnRefMap().entrySet()) {
                    if (required.contains(entry.getKey())) {
                        below.union(entry.getValue().getUsedColumns());
                    }
                }
                required = below;
                node = node.inputAt(0);
            } else if (op instanceof LogicalFilterOperator) {
                required.union(op.getPredicate().getUsedColumns());
                node = node.inputAt(0);
            } else if (op instanceof LogicalJoinOperator) {
                LogicalJoinOperator join = (LogicalJoinOperator) op;
                int keySide = node.inputAt(0).getOutputColumns().containsAll(keys) ? 0 : 1;
                boolean inner = join.getJoinType() == JoinOperator.INNER_JOIN;
                if (!node.inputAt(keySide).getOutputColumns().containsAll(keys)
                        || !(inner || (keySide == 0 && join.getJoinType() == JoinOperator.LEFT_OUTER_JOIN))) {
                    break;
                }
                if (join.getOnPredicate() != null) {
                    required.union(join.getOnPredicate().getUsedColumns());
                }
                if (join.getPredicate() != null) {
                    required.union(join.getPredicate().getUsedColumns());
                }
                // a hint may pin the key's side as the probe side
                boolean canBuild = keySide == 1 || JoinCommutativityRule.isCommutableByHint(join.getJoinHint());
                if (inner && canBuild && estimatePreAggRows(node.inputAt(1 - keySide), required)
                        > ratio * node.inputAt(keySide).getStatistics().getOutputRowCount()) {
                    return true;
                }
                node = node.inputAt(keySide);
            } else {
                break;
            }
        }
        // the semi join stays here and filters this input directly
        return node.getStatistics().getOutputRowCount() >= MIN_INPUT_ROWS;
    }

    private static double estimatePreAggRows(OptExpression input, ColumnRefSet required) {
        Statistics stats = input.getStatistics();
        double groups = 1;
        for (Map.Entry<ColumnRefOperator, ColumnStatistic> entry : stats.getColumnStatistics().entrySet()) {
            if (required.contains(entry.getKey()) && input.getOutputColumns().contains(entry.getKey())) {
                if (entry.getValue().isUnknown()) {
                    return stats.getOutputRowCount();
                }
                groups *= Math.max(1, entry.getValue().getDistinctValuesCount());
            }
        }
        return Math.min(groups, stats.getOutputRowCount());
    }

    private static double estimateKeys(KeySource source, OptimizerContext context) {
        if (source.scan.getStatistics() == null) {
            Utils.calculateStatistics(source.scan, context);
        }
        Statistics stats = source.scan.getStatistics();
        ColumnStatistic columnStats = stats == null ? null : stats.getColumnStatistics().get(source.column);
        if (columnStats == null || columnStats.isUnknown()) {
            return Double.MAX_VALUE;
        }
        return Math.min(stats.getOutputRowCount(), columnStats.getDistinctValuesCount());
    }

    // what a second read of the source costs: a selective filter leaves few keys but may still scan a large table
    private static double estimateScanRows(KeySource source) {
        OptExpression node = source.scan;
        while (!(node.getOp() instanceof LogicalScanOperator)) {
            node = node.inputAt(0);
        }
        return node.getStatistics().getOutputRowCountBeforePredicate();
    }

    private static OptExpression createSemiJoin(OptExpression aggInput, List<KeySource> keySet,
                                                OptimizerContext context) {
        ColumnRefFactory factory = context.getColumnRefFactory();
        ColumnRefOperator key = keySet.get(0).groupKey;
        List<OptExpression> branches = Lists.newArrayList();
        List<List<ColumnRefOperator>> branchKeys = Lists.newArrayList();
        for (KeySource source : keySet) {
            OptExpressionDuplicator duplicator = new OptExpressionDuplicator(factory, context);
            OptExpression branch = duplicator.duplicate(source.scan);
            ColumnRefOperator column = duplicator.getColumnMapping().get(source.column);
            if (!OuterJoinSemiJoinReductionRule.isFullyDuplicated(branch) || column == null) {
                return null;
            }
            branches.add(branch);
            branchKeys.add(Lists.newArrayList(column));
        }
        // not deduplicated: a semi join ignores duplicates on its build side
        ColumnRefOperator keySetColumn = factory.create(key, key.getType(), true);
        OptExpression union = OptExpression.create(
                new LogicalUnionOperator(Lists.newArrayList(keySetColumn), branchKeys, true), branches);

        return OuterJoinSemiJoinReductionRule.pushDownSemiJoin(aggInput, input -> {
            // built after column pruning, so it has to drop the key set's column itself
            Map<ColumnRefOperator, ScalarOperator> output = Maps.newHashMap();
            factory.getColumnRefs(input.getOutputColumns()).forEach(c -> output.put(c, c));
            return OptExpression.create(LogicalJoinOperator.builder().setJoinType(JoinOperator.LEFT_SEMI_JOIN)
                    .setOnPredicate(BinaryPredicateOperator.eq(key, keySetColumn))
                    .setProjection(new Projection(output)).build(), input, union);
        }, new ColumnRefSet(key.getId()), factory);
    }
}
