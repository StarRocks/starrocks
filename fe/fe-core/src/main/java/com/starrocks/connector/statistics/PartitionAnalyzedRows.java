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

package com.starrocks.connector.statistics;

import com.starrocks.common.Pair;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.ConstantOperatorUtils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
<<<<<<< HEAD
=======
import com.starrocks.sql.optimizer.statistics.scan.CollectedFreshnessRule;
import com.starrocks.sql.optimizer.statistics.scan.DeclineReason;
import com.starrocks.sql.optimizer.statistics.scan.PartitionRowsEstimate;
>>>>>>> 37e9c71 ([Refactor] Restructure the external table scan statistics code (#86468))

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.Set;

/**
 * The rows a scan of a partitioned external table reads, estimated from the ANALYZE rows of its partitions instead
 * of the whole-table aggregate: a conjunct on a partition source column is applied partition by partition, to that
 * partition's own row count and value range, and the partitions' shares are added up.
 *
 * <p>The aggregate (one row count, one min / max over the table) spreads a range predicate over the table's whole
 * value range as if every value were equally frequent, so a window on a table with unevenly sized partitions, a
 * stretched max, or a few old partitions is off by the table's skew. Per partition the same interpolation runs over
 * the few partitions the predicate touches, and a partition outside it contributes nothing.
 *
 * <p>Nothing here reads a partition name or a partition value, and nothing is specific to a connector: the range is
 * the one the ANALYZE rows measured on the column itself, so it holds for a transform (day, hour, ...), an identity
 * column and a table whose partition spec changed alike. A connector takes part by saying which columns its table is
 * partitioned by ({@link com.starrocks.catalog.Table#getPartitionColumnGranules}) and, optionally, the
 * value range its current partitions cover ({@link com.starrocks.connector.ConnectorMetadata#getPartitionSourceColumnRanges}).
 */
public final class PartitionAnalyzedRows {
    private PartitionAnalyzedRows() {
    }

    /**
     * Whether {@link #estimate} accounts for this conjunct in its row count, so the optimizer must not apply its
     * selectivity again: a comparison (<, <=, >, >=, =) or an IN list of constants on a partition source column.
     * A string column is handled for = and IN only.
     */
    public static boolean isHandled(ScalarOperator conjunct, Set<String> partitionColumns) {
        return constraintOf(conjunct, partitionColumns) != null;
    }

    private static final class Constraint {
        final String column;
        final boolean isString;
        // a DATE holds its day as seconds, so consecutive partitions are a day apart
        boolean isDate;
        // whole numbers are at least 1 apart; other values can sit arbitrarily close
        boolean isIntegral;
        // range
        double lo = Double.NEGATIVE_INFINITY;
        double hi = Double.POSITIVE_INFINITY;
        // whether the bound itself is excluded (> and <)
        boolean loOpen;
        boolean hiOpen;
        // points (= and IN)
        double[] points;
        String[] stringPoints;

        Constraint(String column, boolean isString) {
            this.column = column;
            this.isString = isString;
        }

        void intersectRange(Constraint other) {
            if (other.lo > lo) {
                lo = other.lo;
                loOpen = other.loOpen;
            } else if (other.lo == lo) {
                loOpen |= other.loOpen;
            }
            if (other.hi < hi) {
                hi = other.hi;
                hiOpen = other.hiOpen;
            } else if (other.hi == hi) {
                hiOpen |= other.hiOpen;
            }
        }

        // false when no point is left
        boolean keepPointsInRange() {
            points = Arrays.stream(points)
                    .filter(p -> (loOpen ? p > lo : p >= lo) && (hiOpen ? p < hi : p <= hi)).toArray();
            lo = Double.NEGATIVE_INFINITY;
            hi = Double.POSITIVE_INFINITY;
            loOpen = false;
            hiOpen = false;
            return points.length > 0;
        }

        void distinctPoints() {
            if (points != null) {
                points = Arrays.stream(points).distinct().toArray();
            } else if (stringPoints != null) {
                stringPoints = Arrays.stream(stringPoints).distinct().toArray(String[]::new);
            }
        }

        void intersectPoints(Constraint other) {
            if (points != null) {
                Set<Double> keep = new HashSet<>();
                for (double point : other.points) {
                    keep.add(point);
                }
                points = Arrays.stream(points).filter(keep::contains).distinct().toArray();
            } else {
                Set<String> keep = new HashSet<>(Arrays.asList(other.stringPoints));
                stringPoints = Arrays.stream(stringPoints).filter(keep::contains).distinct()
                        .toArray(String[]::new);
            }
        }
    }

    // A DATETIME constant with a fraction cannot be compared with the second-resolution bounds of the summaries
    private static boolean isExact(ConstantOperator c) {
        return !c.getType().isDatetime() || c.getDatetime().getNano() == 0;
    }

    private static Constraint constraintOf(ScalarOperator conjunct, Set<String> partitionColumns) {
        // a conjunct derived only to help pruning is not estimated, so the original keeps its selectivity
        if (conjunct.isNotEvalEstimate()) {
            return null;
        }
        if (conjunct instanceof BinaryPredicateOperator binary) {
            if (!(binary.getChild(0) instanceof ColumnRefOperator ref) || !(binary.getChild(1) instanceof ConstantOperator c)
                    || c.isNull() || !isExact(c) || !partitionColumns.contains(ref.getName().toLowerCase(Locale.ROOT))) {
                return null;
            }
            BinaryType type = binary.getBinaryType();
            boolean isString = ref.getType().getPrimitiveType().isCharFamily();
            Constraint constraint = new Constraint(ref.getName().toLowerCase(Locale.ROOT), isString);
            constraint.isDate = ref.getType().isDate();
            constraint.isIntegral = ref.getType().isIntegerType();
            if (type == BinaryType.EQ) {
                return withPoints(constraint, List.of(c)) ? constraint : null;
            }
            if (isString) {
                return null;
            }
            OptionalDouble value = ConstantOperatorUtils.doubleValueFromConstant(c);
            if (value.isEmpty()) {
                return null;
            }
            switch (type) {
                case LT:
                case LE:
                    constraint.hi = value.getAsDouble();
                    constraint.hiOpen = type == BinaryType.LT;
                    return constraint;
                case GT:
                case GE:
                    constraint.lo = value.getAsDouble();
                    constraint.loOpen = type == BinaryType.GT;
                    return constraint;
                default:
                    return null;
            }
        }
        if (conjunct instanceof InPredicateOperator in && !in.isNotIn()
                && in.getChild(0) instanceof ColumnRefOperator ref
                && partitionColumns.contains(ref.getName().toLowerCase(Locale.ROOT))) {
            List<ConstantOperator> constants = new ArrayList<>();
            for (ScalarOperator child : in.getListChildren()) {
                if (!(child instanceof ConstantOperator c) || c.isNull() || !isExact(c)) {
                    return null;
                }
                constants.add(c);
            }
            Constraint constraint = new Constraint(ref.getName().toLowerCase(Locale.ROOT),
                    ref.getType().getPrimitiveType().isCharFamily());
            constraint.isDate = ref.getType().isDate();
            constraint.isIntegral = ref.getType().isIntegerType();
            return !constants.isEmpty() && withPoints(constraint, constants) ? constraint : null;
        }
        return null;
    }

    private static boolean withPoints(Constraint constraint, List<ConstantOperator> constants) {
        if (constraint.isString) {
            constraint.stringPoints = new String[constants.size()];
            for (int i = 0; i < constants.size(); i++) {
                if (!constants.get(i).getType().getPrimitiveType().isCharFamily()) {
                    return false;
                }
                constraint.stringPoints[i] = constants.get(i).getVarchar();
            }
            return true;
        }
        constraint.points = new double[constants.size()];
        for (int i = 0; i < constants.size(); i++) {
            OptionalDouble value = ConstantOperatorUtils.doubleValueFromConstant(constants.get(i));
            if (value.isEmpty()) {
                return false;
            }
            constraint.points[i] = value.getAsDouble();
        }
        return true;
    }

    /**
<<<<<<< HEAD
     * The rows the handled conjuncts leave, or NaN when the per-partition rows cannot answer: no conjunct is
     * handled, a handled column has no summary, the summaries do not cover the same partitions or do not add up to
     * the column's row count (a SAMPLE analysis, or rows collected at different times), a bound reaches into
     * partitions the table has but ANALYZE has not seen, or no analyzed partition matches.
=======
     * The rows the handled conjuncts leave, or a declined estimate when the per-partition rows cannot answer: no
     * conjunct is handled, no handled column has a usable summary, a bound reaches into partitions the table has but
     * ANALYZE has not seen, or no analyzed partition matches.
>>>>>>> 37e9c71 ([Refactor] Restructure the external table scan statistics code (#86468))
     *
     * @param partitionColumns every column the table is partitioned by (lower-cased): a conjunct on any of them is
     *                         accounted for, so each needs a summary in {@code stats}
     * @param stats the cached statistics of the partition columns that have some, by lower-cased column name
     * @param tableRanges the value range the table's current partitions cover, by lower-cased column name
     * @param granules {@link com.starrocks.catalog.Table#getPartitionColumnGranules}
     * @param scanRowCount the row count the scan would be planned with, NaN when unknown: a summary that adds up
     *                     to less was collected before rows the scan's statistics already know about
     */
    public static double estimate(List<ScalarOperator> conjuncts, Set<String> partitionColumns,
                                  Map<String, ConnectorTableColumnStats> stats,
                                  Map<String, Pair<Double, Double>> tableRanges, Map<String, Double> granules,
                                  double scanRowCount) {
        return estimate(conjuncts, partitionColumns, stats, tableRanges, granules, scanRowCount,
                TableChangesSince.UNKNOWN);
    }

    /**
<<<<<<< HEAD
     * {@link #estimate(List, Set, Map, Map, Map, double)} that also knows what the table version holds beyond the
     * version ANALYZE read, as the table format tells it.
     * <ul>
     *   <li>{@link TableChangesSince#isUnchanged() unchanged}: no partition was added since ANALYZE, so a bound past
     *       or between the analyzed partitions selects nothing more, and a table partitioned by several columns can
     *       be answered (otherwise a partition added inside every column's analyzed values would go unnoticed).</li>
     *   <li>{@link TableChangesSince#appendedRows() appended}: a bound that may reach a partition ANALYZE has not seen,
     *       and still meets the table's current range, adds the appended rows (an upper bound of what it can select
     *       there) to the analyzed partitions' share.</li>
     * </ul>
=======
     * {@link #estimate(List, Set, Map, Map, Map, double)} that also reports what the table version holds beyond the
     * version ANALYZE read, as the table format tells it for the columns used. The rows are those of the analyzed
     * partitions only: what to make of the rows written since is {@link CollectedFreshnessRule}'s to decide, from the
     * {@link PartitionRowsEstimate.AnalyzedPartitionFreshness} reported with them.
     *
     * @param changesSince what the table holds beyond the ANALYZE of the given (lower-cased) columns
>>>>>>> 37e9c71 ([Refactor] Restructure the external table scan statistics code (#86468))
     */
    public static double estimate(List<ScalarOperator> conjuncts, Set<String> partitionColumns,
                                  Map<String, ConnectorTableColumnStats> stats,
                                  Map<String, Pair<Double, Double>> tableRanges, Map<String, Double> granules,
                                  double scanRowCount, TableChangesSince changes) {
        List<Constraint> constraints = new ArrayList<>();
        for (ScalarOperator conjunct : conjuncts) {
            Constraint constraint = constraintOf(conjunct, partitionColumns);
            if (constraint != null) {
                constraints.add(constraint);
            }
        }
        if (constraints.isEmpty()) {
<<<<<<< HEAD
            return Double.NaN;
        }
        constraints = mergeConstraints(constraints);
        if (constraints == null) {
            return Double.NaN;
        }

        // every handled column needs a summary of the right kind, over the same partitions
        Map<String, ConnectorPartitionSummary> summaries = new java.util.HashMap<>();
        ConnectorPartitionSummary reference = null;
        for (Constraint constraint : constraints) {
            ConnectorTableColumnStats columnStats = stats.get(constraint.column);
            ConnectorPartitionSummary summary = columnStats == null ? null : columnStats.getPartitionSummary();
            if (summary == null || summary.isString() != constraint.isString
                    || summary.totalRowCount() != columnStats.getRowCount()
                    || summary.totalRowCount() < scanRowCount) {
                return Double.NaN;
            }
            if (reference == null) {
                reference = summary;
            } else if (summary.size() != reference.size() || summary.getFingerprint() != reference.getFingerprint()) {
                return Double.NaN;
            }
            summaries.put(constraint.column, summary);
        }

        // summaries loaded at different times (a column analyzed again alone) can cover the same partitions with
        // different row counts, and the row count of each partition comes from one of them
        for (ConnectorPartitionSummary summary : summaries.values()) {
            for (int i = 0; i < reference.size(); i++) {
                if (summary.rowCount(i) != reference.rowCount(i)) {
                    return Double.NaN;
                }
            }
        }
        for (Constraint constraint : constraints) {
            if (!isComparable(constraint, summaries.get(constraint.column))) {
                return Double.NaN;
            }
=======
            return PartitionRowsEstimate.declined(DeclineReason.NOT_APPLICABLE);
        }
        constraints = mergeConstraints(constraints);
        if (constraints == null) {
            return PartitionRowsEstimate.declined(DeclineReason.NOT_APPLICABLE);
        }
        Map<String, ConnectorPartitionSummary> summaries = usableSummaries(constraints, stats, scanRowCount);
        if (summaries.isEmpty()) {
            return PartitionRowsEstimate.declined(DeclineReason.NO_PARTITION_SUMMARY);
>>>>>>> 37e9c71 ([Refactor] Restructure the external table scan statistics code (#86468))
        }

        // every point is looked up in every partition: bound the work of a long IN list over many partitions
        long work = 0;
        for (Constraint constraint : constraints) {
            int points = constraint.isString ? constraint.stringPoints == null ? 0 : constraint.stringPoints.length
                    : constraint.points == null ? 0 : constraint.points.length;
            work += (long) points * summaries.get(constraint.column).size();
        }
        if (work > MAX_POINT_PARTITION_COMPARISONS) {
<<<<<<< HEAD
            return Double.NaN;
=======
            return PartitionRowsEstimate.declined(DeclineReason.OVER_BUDGET);
>>>>>>> 37e9c71 ([Refactor] Restructure the external table scan statistics code (#86468))
        }
        boolean unchanged = changes.isUnchanged();
        // one granule per column the table is partitioned by
<<<<<<< HEAD
        if (granules.size() > 1 && !unchanged) {
            return Double.NaN;
=======
        boolean severalPartitionColumns = granules.size() > 1;
        DeclineReason stale = CollectedFreshnessRule.declineReason(changes, severalPartitionColumns, false);
        if (stale != null) {
            return PartitionRowsEstimate.declined(stale);
>>>>>>> 37e9c71 ([Refactor] Restructure the external table scan statistics code (#86468))
        }
        boolean reachesUnanalyzed = false;
        if (!unchanged) {
            for (Constraint constraint : constraints) {
                ConnectorPartitionSummary summary = summaries.get(constraint.column);
                double granule = granules.getOrDefault(constraint.column, 0.0);
                if (constraint.isString ? !stringPointsCovered(constraint, summary)
                        : !numericCovered(constraint, summary.spans(granule, constraint.isDate, constraint.isIntegral),
                                tableRanges.get(constraint.column))) {
                    reachesUnanalyzed = true;
                }
            }
<<<<<<< HEAD
            // rows appended since can only be selected by a predicate that still meets the table's current range
            if (reachesUnanalyzed && (addedRows <= 0 || !meetsTableRanges(constraints, tableRanges))) {
                return Double.NaN;
=======
            stale = CollectedFreshnessRule.declineReason(changes, severalPartitionColumns, reachesUnanalyzed);
            if (stale != null) {
                return PartitionRowsEstimate.declined(stale);
            }
            // rows written since can only be selected by a predicate that still meets the table's current range
            if (reachesUnanalyzed && !meetsTableRanges(constraints, tableRanges)) {
                return PartitionRowsEstimate.declined(DeclineReason.NO_MATCH);
>>>>>>> 37e9c71 ([Refactor] Restructure the external table scan statistics code (#86468))
            }
        }

        double total = 0;
        for (int i = 0; i < reference.size(); i++) {
            double rows = reference.rowCount(i);
            if (rows <= 0) {
                continue;
            }
            Set<String> nullAccounted = new HashSet<>();
            for (Constraint constraint : constraints) {
                ConnectorPartitionSummary summary = summaries.get(constraint.column);
                if (nullAccounted.add(constraint.column)) {
                    // NULL never satisfies a comparison
                    rows *= (summary.rowCount(i) - summary.nullCount(i)) / (double) summary.rowCount(i);
                }
                rows *= share(constraint, summary, i);
                if (rows <= 0) {
                    break;
                }
            }
            if (rows > 0) {
                // a partition the predicate reaches holds at least one row
                total += Math.max(rows, 1);
            }
        }
<<<<<<< HEAD
        if (reachesUnanalyzed) {
            total += addedRows;
        }
        if (total > 0) {
            return total;
        }
        // no analyzed partition matches: with no write since ANALYZE, nothing else can either
        return unchanged ? 1 : Double.NaN;
=======
        return new PartitionRowsEstimate(total, applied, covered, false,
                new PartitionRowsEstimate.AnalyzedPartitionFreshness(changes, reachesUnanalyzed,
                        severalPartitionColumns));
    }

    /**
     * The summaries of the handled columns the estimate uses, by column: those of the right kind that add up to the
     * column's row count and compare exactly with the constraint, and of these the largest group over the same
     * partitions (the one over more partitions first, then by column name). Empty when no column can be used.
     */
    private static Map<String, ConnectorPartitionSummary> usableSummaries(List<Constraint> constraints,
                                                                          Map<String, ConnectorTableColumnStats> stats,
                                                                          double scanRowCount) {
        Map<String, ConnectorPartitionSummary> usable = new TreeMap<>();
        for (Constraint constraint : constraints) {
            ConnectorTableColumnStats columnStats = stats.get(constraint.column);
            ConnectorPartitionSummary summary = columnStats == null ? null : columnStats.getPartitionSummary();
            if (summary != null && summary.isString() == constraint.isString
                    && summary.totalRowCount() == columnStats.getRowCount()
                    && !(summary.totalRowCount() < scanRowCount)
                    && isComparable(constraint, summary)) {
                usable.put(constraint.column, summary);
            }
        }
        Map<String, ConnectorPartitionSummary> best = Map.of();
        for (ConnectorPartitionSummary reference : usable.values()) {
            Map<String, ConnectorPartitionSummary> group = new TreeMap<>();
            usable.forEach((column, summary) -> {
                if (samePartitions(summary, reference)) {
                    group.put(column, summary);
                }
            });
            if (group.size() > best.size() || (group.size() == best.size() && !best.isEmpty()
                    && reference.size() > best.values().iterator().next().size())) {
                best = group;
            }
        }
        return best;
    }

    private static int indexOf(List<ScalarOperator> conjuncts, ScalarOperator conjunct) {
        for (int i = 0; i < conjuncts.size(); i++) {
            if (conjuncts.get(i) == conjunct) {
                return i;
            }
        }
        return conjuncts.size();
    }

    // Summaries loaded at different times (a column analyzed again alone) can cover the same partitions with
    // different row counts, and the row count of each partition comes from one of them.
    private static boolean samePartitions(ConnectorPartitionSummary summary, ConnectorPartitionSummary reference) {
        if (summary == reference) {
            return true;
        }
        if (summary.size() != reference.size() || summary.getFingerprint() != reference.getFingerprint()) {
            return false;
        }
        for (int i = 0; i < reference.size(); i++) {
            if (summary.rowCount(i) != reference.rowCount(i)) {
                return false;
            }
        }
        return true;
>>>>>>> 37e9c71 ([Refactor] Restructure the external table scan statistics code (#86468))
    }

    // Whether every numeric constraint can select a value inside the table's current range of its column (a column
    // without a known range can). A string constraint has no range to check.
    private static boolean meetsTableRanges(List<Constraint> constraints, Map<String, Pair<Double, Double>> ranges) {
        for (Constraint constraint : constraints) {
            Pair<Double, Double> range = ranges.get(constraint.column);
            if (constraint.isString || range == null) {
                continue;
            }
            if (constraint.points != null) {
                if (Arrays.stream(constraint.points).noneMatch(p -> p >= range.first && p <= range.second)) {
                    return false;
                }
            } else if ((constraint.loOpen ? constraint.lo >= range.second : constraint.lo > range.second)
                    || (constraint.hiOpen ? constraint.hi <= range.first : constraint.hi < range.first)) {
                return false;
            }
        }
        return true;
    }

    // A double tells integers apart up to 2^53, and ANALYZE keeps a character column's min / max cut to a prefix:
    // past either, a value would match partitions it is not in, or miss the one it is in.
    private static final long MAX_POINT_PARTITION_COMPARISONS = 20_000_000L;
    private static final double EXACT_DOUBLE_LIMIT = 9007199254740992.0;
    // see StatisticsCollectJob#getMinMaxFunction
    private static final int STRING_STATS_PREFIX_LENGTH = 200;

    private static boolean isComparable(Constraint constraint, ConnectorPartitionSummary summary) {
        if (constraint.isString) {
            for (String point : constraint.stringPoints) {
                if (point.length() >= STRING_STATS_PREFIX_LENGTH) {
                    return false;
                }
            }
            return true;
        }
        if (isLossy(constraint.lo) || isLossy(constraint.hi)) {
            return false;
        }
        if (constraint.points != null) {
            for (double point : constraint.points) {
                if (isLossy(point)) {
                    return false;
                }
            }
        }
        for (int i = 0; i < summary.size(); i++) {
            if (isLossy(summary.min(i)) || isLossy(summary.max(i))) {
                return false;
            }
        }
        return true;
    }

    // an infinite bound (no bound) is exact, NaN (not collected) never compares
    private static boolean isLossy(double value) {
        return !Double.isInfinite(value) && Math.abs(value) >= EXACT_DOUBLE_LIMIT;
    }

    // The conjuncts on one column are one condition, applied once: the range comparisons bound one interval
    // [lo, hi], and the equalities / IN lists keep the values they all allow (a repeated value counts once).
    // Applied one by one their shares would multiply, as if they were independent.
    private static List<Constraint> mergeConstraints(List<Constraint> constraints) {
        List<Constraint> merged = new ArrayList<>();
        Map<String, Constraint> byColumn = new HashMap<>();
        for (Constraint constraint : constraints) {
            boolean isPoints = constraint.points != null || constraint.stringPoints != null;
            Constraint first = byColumn.putIfAbsent(constraint.column, constraint);
            if (first == null) {
                constraint.distinctPoints();
                merged.add(constraint);
            } else if (!isPoints) {
                first.intersectRange(constraint);
            } else if (first.points == null && first.stringPoints == null) {
                // the points of the first range-only constraint: keep its bounds, adopt the points
                first.points = constraint.points;
                first.stringPoints = constraint.stringPoints;
                first.distinctPoints();
            } else {
                first.intersectPoints(constraint);
            }
        }
        // the range keeps only the points inside it, and is then one condition with them
        for (Constraint constraint : merged) {
            if (constraint.points != null && !constraint.keepPointsInRange()) {
                return null;
            }
        }
        return merged;
    }

    // The share of partition i's non-null rows that satisfy the constraint.
    private static double share(Constraint constraint, ConnectorPartitionSummary summary, int i) {
        double distinct = Math.max(1, summary.distinctCount(i));
        if (constraint.isString) {
            String min = summary.stringMin(i);
            String max = summary.stringMax(i);
            int inside = 0;
            for (String point : constraint.stringPoints) {
                if ((min == null || point.compareTo(min) >= 0) && (max == null || point.compareTo(max) <= 0)) {
                    inside++;
                }
            }
            return Math.min(1.0, inside / distinct);
        }
        double min = summary.min(i);
        double max = summary.max(i);
        boolean known = !Double.isNaN(min) && !Double.isNaN(max);
        if (constraint.points != null) {
            int inside = 0;
            for (double point : constraint.points) {
                if (!known || (point >= min && point <= max)) {
                    inside++;
                }
            }
            return Math.min(1.0, inside / distinct);
        }
        if (!known) {
            return 1.0;
        }
        // a partition whose largest value is an excluded lower bound (or smallest an excluded upper bound) is out
        if (max < constraint.lo || min > constraint.hi
                || (constraint.loOpen && max == constraint.lo) || (constraint.hiOpen && min == constraint.hi)) {
            return 0.0;
        }
        if (max == min) {
            return 1.0;
        }
        double width = Math.min(max, constraint.hi) - Math.max(min, constraint.lo);
        if (width <= 0) {
            // the range only touches an end of the partition: the rows with that one value
            return Math.min(1.0, 1.0 / distinct);
        }
        return Math.min(1.0, width / (max - min));
    }

    // Each string point lies in some analyzed partition's [min, max]: a point in none may live in a partition
    // ingested after ANALYZE, so the summaries cannot answer for it.
    private static boolean stringPointsCovered(Constraint constraint, ConnectorPartitionSummary summary) {
        for (String point : constraint.stringPoints) {
            boolean covered = false;
            for (int i = 0; i < summary.size() && !covered; i++) {
                String min = summary.stringMin(i);
                String max = summary.stringMax(i);
                covered = summary.rowCount(i) > summary.nullCount(i) && min != null && max != null
                        && point.compareTo(min) >= 0 && point.compareTo(max) <= 0;
            }
            if (!covered) {
                return false;
            }
        }
        return true;
    }

    // Whether the constraint stays inside what the analyzed partitions span. A point outside every span, a range
    // through a hole between spans, or a range past the spans where the table now has partitions may select a
    // partition ANALYZE has not seen.
    private static boolean numericCovered(Constraint constraint, PartitionSpans spans, Pair<Double, Double> tableRange) {
        if (spans.isEmpty()) {
            return false;
        }
        if (constraint.points != null) {
            for (double point : constraint.points) {
                if (!spans.covers(point)) {
                    return false;
                }
            }
            return true;
        }
        if (spans.crossesHole(constraint.lo, constraint.hi, constraint.hiOpen)) {
            return false;
        }
        // without the table's current partition bounds (a truncate field, manifests without bounds) a range past
        // the analyzed spans cannot be told apart from one onto a partition added after ANALYZE
        if (tableRange == null) {
            return constraint.lo >= spans.first()
                    && (constraint.hiOpen ? constraint.hi <= spans.last() : constraint.hi < spans.last());
        }
        // the table range ends inside its last partition (23:59:59 of a day): it reaches the end of the analyzed
        // spans only when a later partition exists
        boolean belowAnalyzed = tableRange.first < spans.first();
        boolean aboveAnalyzed = tableRange.second >= spans.last();
        boolean reachesBelow = constraint.lo < spans.first();
        boolean reachesAbove = constraint.hiOpen ? constraint.hi > spans.last() : constraint.hi >= spans.last();
        return !(belowAnalyzed && reachesBelow) && !(aboveAnalyzed && reachesAbove);
    }
}
