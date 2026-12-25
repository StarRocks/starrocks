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

package com.starrocks.sql.optimizer.statistics.scan;

import com.google.common.collect.ImmutableList;
import com.starrocks.common.Pair;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Histogram;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.statistic.StatisticUtils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

/**
 * Estimates an operator's predicate over its statistics when those statistics may already include some of its
 * conjuncts: a scan whose row count was counted from the partitions or files the predicate keeps. The conjuncts the
 * row count already includes ({@link ScanAppliedConjuncts}) are left out of the selectivity, so none is applied twice,
 * and the columns they fall on still get the refinement they imply. Every operator goes through here; one that is not
 * a scan has no applied conjunct, and its predicate is estimated as a whole.
 */
public final class ScanPredicateStatistics {
    private final BiFunction<List<ScalarOperator>, Statistics, Statistics> estimator;
    private final SessionVariable sessionVariable;

    /**
     * @param estimator       estimates the selectivity of the conjuncts over the statistics
     * @param sessionVariable the session's variables, or null when there is no session
     */
    public ScanPredicateStatistics(BiFunction<List<ScalarOperator>, Statistics, Statistics> estimator,
                                   SessionVariable sessionVariable) {
        this.estimator = estimator;
        this.sessionVariable = sessionVariable;
    }

    /**
     * The statistics of {@code operator} after its {@code predicate}, estimated over {@code statistics}; the
     * statistics as they are when there is nothing left to estimate.
     */
    public Statistics estimate(ScalarOperator predicate, Operator operator, Statistics statistics) {
        return estimate(predicate, operator, statistics, false);
    }

    /**
     * As {@link #estimate(ScalarOperator, Operator, Statistics)}; {@code predicateEstimated} says the statistics
     * already applied the operator's whole predicate (the per-partition estimate of a list partitioned table), so a
     * predicate that is TRUE once the applied conjuncts are removed is not estimated again. It is passed per call
     * instead of marked on the shared ConstantOperator.TRUE.
     */
    public Statistics estimate(ScalarOperator predicate, Operator operator, Statistics statistics,
                               boolean predicateEstimated) {
        ScalarOperator selectivityPredicate = selectivityPredicate(predicate, operator, statistics);
        if (selectivityPredicate == null || selectivityPredicate.isNotEvalEstimate()
                || (predicateEstimated && selectivityPredicate.isConstantTrue())) {
            return statistics;
        }
        if (selectivityPredicate != predicate
                && statistics.getStatsSource() == Statistics.StatsSource.ANALYZE_PARTITIONS) {
            // the per-partition ANALYZE rows already applied the removed conjuncts: estimate the rest over
            // statistics that already reflect them
            return estimator.apply(ImmutableList.of(selectivityPredicate),
                    narrowRemovedPredicateColumns(predicate, selectivityPredicate, statistics));
        }
        if (selectivityPredicate == predicate) {
            return estimator.apply(ImmutableList.of(selectivityPredicate), statistics);
        }
        Statistics estimated = estimator.apply(ImmutableList.of(selectivityPredicate),
                withHistogramsInRemovedRanges(predicate, selectivityPredicate, statistics));
        ScalarOperator refinePredicate = withoutFullyAppliedExpressions(predicate, selectivityPredicate, operator);
        return refinePredicate == null ? estimated
                : keepRemovedPredicateColumnStatistics(refinePredicate, selectivityPredicate, statistics, estimated);
    }

    // The scan statistics with each column that both a removed range (column op constant) and a kept conjunct fall on
    // narrowed to that range, its histogram clipped to it: the row count holds the rows of the range only, so a kept
    // conjunct (e.g. ts NOT IN (...) next to an applied ts >= ...) takes its share of those, not of the whole table's.
    // The range dropped the NULLs of the column too. Row count and NDV stay.
    private static Statistics withHistogramsInRemovedRanges(ScalarOperator predicate, ScalarOperator kept,
                                                            Statistics scanStatistics) {
        List<ScalarOperator> keptConjuncts = Utils.extractConjuncts(kept);
        ColumnRefSet keptColumns = kept.getUsedColumns();
        Map<ColumnRefOperator, Pair<Double, Double>> ranges = new HashMap<>();
        for (ScalarOperator conjunct : Utils.extractConjuncts(predicate)) {
            if (keptConjuncts.contains(conjunct) || !isRange(conjunct)
                    || !(conjunct.getChild(0) instanceof ColumnRefOperator column) || !keptColumns.contains(column)
                    || !(conjunct.getChild(1) instanceof ConstantOperator constant)) {
                continue;
            }
            Optional<Double> value =
                    StatisticUtils.convertStatisticsToDouble(constant.getType(), constant.toString());
            if (value.isEmpty()) {
                continue;
            }
            // an open end is the closest value inside it, so the rows of the constant itself are clipped
            Pair<Double, Double> range = switch (((BinaryPredicateOperator) conjunct).getBinaryType()) {
                case GE -> Pair.create(value.get(), Double.POSITIVE_INFINITY);
                case GT -> Pair.create(Math.nextUp(value.get()), Double.POSITIVE_INFINITY);
                case LE -> Pair.create(Double.NEGATIVE_INFINITY, value.get());
                default -> Pair.create(Double.NEGATIVE_INFINITY, Math.nextDown(value.get()));
            };
            ranges.merge(column, range,
                    (a, b) -> Pair.create(Math.max(a.first, b.first), Math.min(a.second, b.second)));
        }
        Statistics.Builder builder = null;
        for (Map.Entry<ColumnRefOperator, Pair<Double, Double>> entry : ranges.entrySet()) {
            ColumnRefOperator column = entry.getKey();
            ColumnStatistic statistic = scanStatistics.getColumnStatistics().get(column);
            if (statistic == null || statistic.getHistogram() == null) {
                continue;
            }
            double min = Math.max(statistic.getMinValue(), entry.getValue().first);
            double max = Math.min(statistic.getMaxValue(), entry.getValue().second);
            if (column.getType().isFixedPointType()) {
                // the ends an integer column can take: id < 100 ends at 99
                min = Math.ceil(min);
                max = Math.floor(max);
            }
            if (!(min <= max)) {
                continue;
            }
            Histogram clipped = ScanStatsCombiner.clipHistogram(statistic.getHistogram(), min, max, column.getType());
            if (builder == null) {
                builder = Statistics.buildFrom(scanStatistics);
            }
            builder.addColumnStatistic(column, ColumnStatistic.buildFrom(statistic).setNullsFraction(0)
                    .setMinValue(min).setMaxValue(max)
                    .setHistogram(ScanStatsCombiner.histogramForRows(clipped, scanStatistics.getOutputRowCount(), 0))
                    .build());
        }
        return builder == null ? scanStatistics : builder.build();
    }

    // The removed conjuncts whose refinement of their columns the estimator can derive, null when none is left:
    // - a partition expression conjunct the pruner applied exactly (e.g. p * 2 IN (2, 4)) implies no refinement the
    //   estimator can derive: estimating it only applies a default selectivity again and caps their NDV with it, so it
    //   is left out;
    // - a function conjunct with a preimage on the partition columns of a Hive or Hudi scan (e.g. year(p) = 2024) is
    //   replaced by the range of its preimage (p >= 2024-01-01, p < 2025-01-01), which narrows the column's min/max
    //   as the function cannot. A preimage that is an OR of ranges (an IN list) is left out like the above: the
    //   estimator fits the OR to the column's whole min/max and caps its NDV with that, though the gaps between the
    //   ranges hold no partition the row count counted;
    // - the function conjuncts a preimage comes from together, removed as a group (year(p) = 2024 and
    //   quarter(p) = 1), are replaced by that preimage alone (the first quarter's range), like a single one: a member
    //   of the group has no range of its own that holds what the group keeps.
    private static ScalarOperator withoutFullyAppliedExpressions(ScalarOperator predicate, ScalarOperator kept,
                                                                 Operator operator) {
        List<ScalarOperator> fullyApplied = ScanAppliedConjuncts.fullyAppliedPartitionConjuncts(operator);
        if (fullyApplied.isEmpty() && !ScanAppliedConjuncts.hasPreimagePieces(operator)) {
            return predicate;
        }
        List<ScalarOperator> keptConjuncts = Utils.extractConjuncts(kept);
        List<ScalarOperator> predicateConjuncts = Utils.extractConjuncts(predicate);
        Map<ScalarOperator, ExternalScanPredicates.JointPreimage> groups = new HashMap<>();
        for (ExternalScanPredicates.JointPreimage joint :
                ScanAppliedConjuncts.jointPreimagePieces(operator, predicateConjuncts)) {
            if (joint.inputs().stream().noneMatch(input -> keptConjuncts.contains(input) || groups.containsKey(input))
                    && predicateConjuncts.containsAll(joint.inputs())) {
                joint.inputs().forEach(input -> groups.put(input, joint));
            }
        }
        List<ScalarOperator> conjuncts = new ArrayList<>();
        boolean changed = false;
        for (ScalarOperator conjunct : predicateConjuncts) {
            if (keptConjuncts.contains(conjunct)) {
                conjuncts.add(conjunct);
                continue;
            }
            ExternalScanPredicates.JointPreimage joint = groups.get(conjunct);
            if (joint != null) {
                if (joint.pieces().stream().allMatch(ScanPredicateStatistics::isRange)) {
                    joint.pieces().stream().filter(piece -> !conjuncts.contains(piece)).forEach(conjuncts::add);
                }
                changed = true;
                continue;
            }
            List<ScalarOperator> pieces = ScanAppliedConjuncts.preimagePieces(operator, conjunct);
            if (!pieces.isEmpty()) {
                if (pieces.stream().allMatch(ScanPredicateStatistics::isRange)) {
                    pieces.stream().filter(piece -> !conjuncts.contains(piece)).forEach(conjuncts::add);
                }
                changed = true;
            } else if (fullyApplied.contains(conjunct)) {
                changed = true;
            } else {
                conjuncts.add(conjunct);
            }
        }
        if (!changed) {
            return predicate;
        }
        if (conjuncts.stream().allMatch(keptConjuncts::contains)) {
            return null;
        }
        return Utils.compoundAnd(conjuncts);
    }

    private static boolean isRange(ScalarOperator conjunct) {
        return conjunct instanceof BinaryPredicateOperator binary && binary.getBinaryType().isRange();
    }

    /**
     * The predicate without the conjuncts whose selectivity the scan's row count already includes, so a partition
     * conjunct is not applied twice; TRUE when it includes all of them, null for no predicate.
     */
    public ScalarOperator selectivityPredicate(ScalarOperator predicate, Operator operator,
                                               Statistics scanStatistics) {
        if (predicate == null) {
            return null;
        }
        List<ScalarOperator> applied =
                ScanAppliedConjuncts.resolve(operator, predicate, scanStatistics, sessionVariable);
        if (applied.isEmpty()) {
            return predicate;
        }
        List<ScalarOperator> kept = Utils.extractConjuncts(predicate).stream()
                .filter(conjunct -> !applied.contains(conjunct)).collect(Collectors.toList());
        return kept.isEmpty() ? ConstantOperator.TRUE : Utils.compoundAnd(kept);
    }

    // The row count already reflects the removed partition conjuncts, but their columns still get the refinement the
    // conjuncts imply (an IN list caps the NDV, a range narrows min/max), as estimated with the whole predicate.
    // A range does not cap the NDV: the estimate fits it to the rows the range keeps of the column's whole range
    // (ANALYZE's table-wide range, or the bounds of a partly kept partition), which the row count already applied, so
    // such a column keeps the NDV the kept conjuncts leave it, capped at the scan's rows.
    private Statistics keepRemovedPredicateColumnStatistics(ScalarOperator predicate, ScalarOperator kept,
                                                            Statistics scanStatistics, Statistics estimated) {
        List<ScalarOperator> keptConjuncts = Utils.extractConjuncts(kept);
        ColumnRefSet removedColumns = removedColumns(predicate, keptConjuncts);
        if (removedColumns.isEmpty()) {
            return estimated;
        }
        Statistics filtered = estimator.apply(ImmutableList.of(predicate), scanStatistics);
        Statistics.Builder builder = Statistics.buildFrom(estimated);
        for (Map.Entry<ColumnRefOperator, ColumnStatistic> entry : filtered.getColumnStatistics().entrySet()) {
            if (!removedColumns.contains(entry.getKey())) {
                continue;
            }
            ColumnStatistic narrowed = entry.getValue();
            ColumnStatistic keptColumn = estimated.getColumnStatistics().get(entry.getKey());
            if (keptColumn != null && !keptColumn.isUnknown() && !narrowed.isUnknown()
                    && onlyRangesRemoved(predicate, keptConjuncts, entry.getKey())) {
                // a range narrowed to a single value leaves one distinct value (a string column's min/max are a
                // placeholder, not its range)
                double ndv = !entry.getKey().getType().isStringType()
                        && narrowed.getMinValue() == narrowed.getMaxValue()
                        && Double.isFinite(narrowed.getMinValue()) ? 1
                        : Math.max(1, Math.min(keptColumn.getDistinctValuesCount(), estimated.getOutputRowCount()));
                narrowed = ColumnStatistic.buildFrom(narrowed).setDistinctValuesCount(ndv).build();
            }
            builder.addColumnStatistic(entry.getKey(), narrowed);
        }
        return builder.build();
    }

    // Whether every removed conjunct on `column` is a range comparison of it (`<`, `<=`, `>`, `>=`).
    private static boolean onlyRangesRemoved(ScalarOperator predicate, List<ScalarOperator> keptConjuncts,
                                             ColumnRefOperator column) {
        boolean any = false;
        for (ScalarOperator conjunct : Utils.extractConjuncts(predicate)) {
            if (keptConjuncts.contains(conjunct) || !conjunct.getUsedColumns().contains(column)) {
                continue;
            }
            if (!(conjunct instanceof BinaryPredicateOperator binary) || !binary.getBinaryType().isRange()) {
                return false;
            }
            any = true;
        }
        return any;
    }

    // The scan statistics with the columns of the conjuncts the per-partition ANALYZE rows handled narrowed to what
    // those conjuncts select, without filtering the rows again: their range, no NULL (a comparison or IN drops it),
    // NDV capped at the rows and at the values an equality or IN allows, and no whole-table histogram, which would
    // apply table-wide fractions to the already filtered rows when the kept conjuncts are estimated.
    private Statistics narrowRemovedPredicateColumns(ScalarOperator predicate, ScalarOperator kept,
                                                     Statistics scanStatistics) {
        List<ScalarOperator> keptConjuncts = Utils.extractConjuncts(kept);
        ColumnRefSet removedColumns = removedColumns(predicate, keptConjuncts);
        if (removedColumns.isEmpty()) {
            return scanStatistics;
        }
        List<ScalarOperator> removed = Utils.extractConjuncts(predicate).stream()
                .filter(conjunct -> !keptConjuncts.contains(conjunct)).collect(Collectors.toList());
        Statistics filtered = estimator.apply(ImmutableList.of(Utils.compoundAnd(removed)), scanStatistics);
        Statistics.Builder builder = Statistics.buildFrom(scanStatistics);
        for (Map.Entry<ColumnRefOperator, ColumnStatistic> entry : filtered.getColumnStatistics().entrySet()) {
            ColumnStatistic scanColumn = scanStatistics.getColumnStatistics().get(entry.getKey());
            if (!removedColumns.contains(entry.getKey()) || scanColumn == null || scanColumn.isUnknown()) {
                continue;
            }
            builder.addColumnStatistic(entry.getKey(), ColumnStatistic.buildFrom(scanColumn)
                    .setHistogram(null)
                    .setMinValue(entry.getValue().getMinValue())
                    .setMaxValue(entry.getValue().getMaxValue())
                    .setNullsFraction(0)
                    .setDistinctValuesCount(Math.min(Math.min(scanColumn.getDistinctValuesCount(),
                            Math.max(1, scanStatistics.getOutputRowCount())),
                            removedPointCount(predicate, keptConjuncts, entry.getKey())))
                    .build());
        }
        return builder.build();
    }

    private static ColumnRefSet removedColumns(ScalarOperator predicate, List<ScalarOperator> keptConjuncts) {
        ColumnRefSet removedColumns = new ColumnRefSet();
        for (ScalarOperator conjunct : Utils.extractConjuncts(predicate)) {
            if (!keptConjuncts.contains(conjunct)) {
                removedColumns.union(conjunct.getUsedColumns());
            }
        }
        return removedColumns;
    }

    // The fewest values an equality or IN among the removed conjuncts allows the column (infinity when none does).
    private static double removedPointCount(ScalarOperator predicate, List<ScalarOperator> keptConjuncts,
                                            ColumnRefOperator column) {
        double count = Double.POSITIVE_INFINITY;
        for (ScalarOperator conjunct : Utils.extractConjuncts(predicate)) {
            if (keptConjuncts.contains(conjunct) || conjunct.getChildren().isEmpty()
                    || !column.equals(conjunct.getChild(0))) {
                continue;
            }
            if (conjunct instanceof BinaryPredicateOperator binary && binary.getBinaryType() == BinaryType.EQ) {
                count = Math.min(count, 1);
            } else if (conjunct instanceof InPredicateOperator in && !in.isNotIn()) {
                count = Math.min(count, in.getListChildren().size());
            }
        }
        return count;
    }
}
