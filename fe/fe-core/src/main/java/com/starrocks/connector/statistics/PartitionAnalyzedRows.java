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
import com.starrocks.sql.optimizer.statistics.scan.CollectedFreshnessRule;
import com.starrocks.sql.optimizer.statistics.scan.DeclineReason;
import com.starrocks.sql.optimizer.statistics.scan.PartitionRowsEstimate;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.Collectors;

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
     * Whether {@link #estimate} can account for this conjunct in its row count: a comparison (<, <=, >, >=, =) or an
     * IN list of constants on a partition source column. A string column is handled for = and IN only. Whether it
     * does is told by the estimate's applied conjuncts.
     */
    public static boolean isHandled(ScalarOperator conjunct, Set<String> partitionColumns) {
        return constraintOf(conjunct, partitionColumns) != null;
    }

    private static final class Constraint {
        final String column;
        final boolean isString;
        // a DATE holds its day as seconds, so consecutive partitions are a day apart
        boolean isDate;
        // a DATE or DATETIME: its values are spread over time rather than skewed, see selectionRank
        boolean isTime;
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
        // String points looked up among the point entries of the column's summary instead of compared with each entry,
        // when comparing would run past the planning budget
        boolean indexed;
        // For indexed string points, how many fall in each point entry (see pointHits); null when not computed, the
        // points then compared with each entry
        int[] pointHits;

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
            constraint.isTime = ref.getType().isDateType();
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
            constraint.isTime = ref.getType().isDateType();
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
     * The rows the handled conjuncts leave, or a declined estimate when the per-partition rows cannot answer: no
     * conjunct is handled, no handled column has a usable summary, a bound reaches into partitions the table has but
     * ANALYZE has not seen, or no analyzed partition matches.
     *
     * <p>A handled column is used only when its summary covers the analyzed partitions in full (it adds up to the
     * column's row count, which a SAMPLE analysis of a column's values does not) and covers the same partitions as
     * the other columns used. When the handled columns' summaries disagree (an identity column collected from the
     * partition metadata over every partition, a transformed one sampled over a few), the largest group of columns
     * that agree is used, the one over more partitions first; the conjuncts on the other columns are not in the
     * estimate's applied conjuncts, and the optimizer estimates their selectivity as without per-partition rows.
     *
     * @param partitionColumns every column the table is partitioned by (lower-cased)
     * @param stats the cached statistics of the partition columns that have some, by lower-cased column name
     * @param tableRanges the value range the table's current partitions cover, by lower-cased column name
     * @param granules {@link com.starrocks.catalog.Table#getPartitionColumnGranules}
     * @param scanRowCount the row count the scan would be planned with, NaN when unknown: a summary that adds up
     *                     to less was collected before rows the scan's statistics already know about
     */
    public static PartitionRowsEstimate estimate(List<ScalarOperator> conjuncts, Set<String> partitionColumns,
                                                 Map<String, ConnectorTableColumnStats> stats,
                                                 Map<String, Pair<Double, Double>> tableRanges,
                                                 Map<String, Double> granules, double scanRowCount) {
        return estimate(conjuncts, partitionColumns, stats, tableRanges, granules, scanRowCount,
                columns -> TableChangesSince.UNKNOWN);
    }

    /**
     * {@link #estimate(List, Set, Map, Map, Map, double)} that also reports what the table version holds beyond the
     * version ANALYZE read, as the table format tells it for the columns used. The rows are those of the analyzed
     * partitions only: what to make of the rows written since is {@link CollectedFreshnessRule}'s to decide, from the
     * {@link PartitionRowsEstimate.AnalyzedPartitionFreshness} reported with them.
     *
     * @param changesSince what the table holds beyond the ANALYZE of the given (lower-cased) columns
     */
    public static PartitionRowsEstimate estimate(List<ScalarOperator> conjuncts, Set<String> partitionColumns,
                                                 Map<String, ConnectorTableColumnStats> stats,
                                                 Map<String, Pair<Double, Double>> tableRanges,
                                                 Map<String, Double> granules, double scanRowCount,
                                                 Function<Set<String>, TableChangesSince> changesSince) {
        List<Constraint> constraints = new ArrayList<>();
        Map<String, List<ScalarOperator>> handledByColumn = new HashMap<>();
        for (ScalarOperator conjunct : conjuncts) {
            Constraint constraint = constraintOf(conjunct, partitionColumns);
            if (constraint != null) {
                constraints.add(constraint);
                handledByColumn.computeIfAbsent(constraint.column, column -> new ArrayList<>()).add(conjunct);
            }
        }
        if (constraints.isEmpty()) {
            return PartitionRowsEstimate.declined(DeclineReason.NOT_APPLICABLE);
        }
        constraints = mergeConstraints(constraints);
        if (constraints == null) {
            return PartitionRowsEstimate.declined(DeclineReason.NOT_APPLICABLE);
        }
        // sorted, a partition counts the numeric points inside its [min, max] by binary search (see share)
        for (Constraint constraint : constraints) {
            if (constraint.points != null) {
                Arrays.sort(constraint.points);
            }
        }
        Map<String, ConnectorPartitionSummary> summaries = usableSummaries(constraints, stats, scanRowCount);
        if (summaries.isEmpty()) {
            return PartitionRowsEstimate.declined(DeclineReason.NO_PARTITION_SUMMARY);
        }
        constraints = constraints.stream().filter(constraint -> summaries.containsKey(constraint.column))
                .collect(Collectors.toList());
        // A partition with non-NULL values but no min / max (not collected, or not parsed) cannot be told to match or
        // not; counting it whole would count rows the conjuncts may remove.
        for (Constraint constraint : constraints) {
            if (missesBounds(constraint, summaries.get(constraint.column))) {
                return PartitionRowsEstimate.declined(DeclineReason.NO_PARTITION_SUMMARY);
            }
        }
        ConnectorPartitionSummary reference = summaries.get(constraints.get(0).column);
        Set<String> covered = new TreeSet<>(summaries.keySet());
        // the conjuncts themselves, in predicate order: only those on the columns used are in the row count
        List<ScalarOperator> applied = new ArrayList<>();
        covered.forEach(column -> applied.addAll(handledByColumn.get(column)));
        applied.sort(Comparator.comparingInt(conjunct -> indexOf(conjuncts, conjunct)));
        TableChangesSince changes = changesSince.apply(covered);

        // every partition looks up the points: bound the work of a long IN list over many partitions. A string point
        // is compared with every partition, the sorted numeric points are searched (two binary searches per partition).
        long work = 0;
        for (Constraint constraint : constraints) {
            long perPartition = constraint.isString
                    ? constraint.stringPoints == null ? 0 : constraint.stringPoints.length
                    : constraint.points == null ? 0 : 2 * (64 - Long.numberOfLeadingZeros(constraint.points.length));
            work += perPartition * summaries.get(constraint.column).size();
        }
        if (work > MAX_POINT_PARTITION_COMPARISONS) {
            // over the budget compared one by one: the string points are looked up among the entries of one value
            // (merged entries) instead, the index of those entries built on first use
            work = 0;
            for (Constraint constraint : constraints) {
                ConnectorPartitionSummary summary = summaries.get(constraint.column);
                if (constraint.isString) {
                    long points = constraint.stringPoints == null ? 0 : constraint.stringPoints.length;
                    if (points > 0) {
                        constraint.indexed = true;
                        work += points + points * (summary.size() - pointEntryCount(summary));
                    }
                } else {
                    long perPartition = constraint.points == null ? 0
                            : 2 * (64 - Long.numberOfLeadingZeros(constraint.points.length));
                    work += perPartition * summary.size();
                }
            }
            if (work > MAX_POINT_PARTITION_COMPARISONS) {
                return PartitionRowsEstimate.declined(DeclineReason.OVER_BUDGET);
            }
        }
        boolean unchanged = changes.isUnchanged();
        // one granule per column the table is partitioned by
        boolean severalPartitionColumns = granules.size() > 1;
        DeclineReason stale = CollectedFreshnessRule.declineReason(changes, severalPartitionColumns, false);
        if (stale != null) {
            return PartitionRowsEstimate.declined(stale);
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
            stale = CollectedFreshnessRule.declineReason(changes, severalPartitionColumns, reachesUnanalyzed);
            if (stale != null) {
                return PartitionRowsEstimate.declined(stale);
            }
            // rows written since can only be selected by a predicate that still meets the table's current range
            if (reachesUnanalyzed && !meetsTableRanges(constraints, tableRanges)) {
                return PartitionRowsEstimate.declined(DeclineReason.NO_MATCH);
            }
        }

        // the point entries each indexed constraint's points fall in, once the estimate is not declined
        for (Constraint constraint : constraints) {
            if (constraint.indexed) {
                constraint.pointHits = pointHits(constraint.stringPoints, summaries.get(constraint.column));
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
            if (isBetterGroup(group, best, constraints)) {
                best = group;
            }
        }
        return best;
    }

    // More columns first. Between two summaries merged each on its own values (a tenant and a date, see
    // ConnectorPartitionSummaryLoader#loadGrouped), the one that counts the rows of the values a predicate selects on
    // a non-time column: that is where rows are skewed, while a time range is left to the table's spread. An equality
    // or IN names those values ahead of a range (a date kept as an integer is a range too). Then the one with more
    // entries.
    private static boolean isBetterGroup(Map<String, ConnectorPartitionSummary> group,
                                         Map<String, ConnectorPartitionSummary> best, List<Constraint> constraints) {
        if (group.size() != best.size()) {
            return group.size() > best.size();
        }
        if (best.isEmpty()) {
            return false;
        }
        int groupRank = selectionRank(group, constraints);
        int bestRank = selectionRank(best, constraints);
        if (groupRank != bestRank) {
            return groupRank > bestRank;
        }
        return group.values().iterator().next().size() > best.values().iterator().next().size();
    }

    // whether a group holds summaries merged per value: their entries are values, not partitions, and carry no
    // partition name hashes
    private static boolean isMerged(Map<String, ConnectorPartitionSummary> group) {
        return group.values().stream().allMatch(summary -> summary.getPartitionNameHashes() == null);
    }

    // For a group merged per value: 2 for an equality or IN on a non-time column, 1 for a range on one, 0 for a time
    // column only. 0 for a group of partitions, which keeps the order between those and makes one sort key for all
    // the groups.
    private static int selectionRank(Map<String, ConnectorPartitionSummary> group, List<Constraint> constraints) {
        if (!isMerged(group)) {
            return 0;
        }
        int rank = 0;
        for (Constraint constraint : constraints) {
            if (group.containsKey(constraint.column) && !constraint.isTime) {
                rank = Math.max(rank, constraint.points != null || constraint.stringPoints != null ? 2 : 1);
            }
        }
        return rank;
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

    // Planning-time bound on matching IN points against partitions (tens of milliseconds)
    private static final long MAX_POINT_PARTITION_COMPARISONS = 20_000_000L;
    // A double tells integers apart up to 2^53, and ANALYZE keeps a character column's min / max cut to a prefix:
    // past either, a value would match partitions it is not in, or miss the one it is in.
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

    private static boolean missesBounds(Constraint constraint, ConnectorPartitionSummary summary) {
        for (int i = 0; i < summary.size(); i++) {
            if (summary.rowCount(i) <= summary.nullCount(i)) {
                continue;
            }
            boolean missing = constraint.isString
                    ? summary.stringMin(i) == null || summary.stringMax(i) == null
                    : Double.isNaN(summary.min(i)) || Double.isNaN(summary.max(i));
            if (missing) {
                return true;
            }
        }
        return false;
    }

    // The share of partition i's non-null rows that satisfy the constraint.
    private static double share(Constraint constraint, ConnectorPartitionSummary summary, int i) {
        double distinct = Math.max(1, summary.distinctCount(i));
        if (constraint.isString) {
            if (constraint.pointHits != null && summary.isPointEntry(i)) {
                return Math.min(1.0, constraint.pointHits[i] / distinct);
            }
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
            int inside = known ? firstAbove(constraint.points, max) - firstNotBelow(constraint.points, min)
                    : constraint.points.length;
            return Math.min(1.0, Math.max(0, inside) / distinct);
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

    // In ascending points: the index of the first point >= value (points.length when none is)
    private static int firstNotBelow(double[] points, double value) {
        int lo = 0;
        int hi = points.length;
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (points[mid] < value) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    // In ascending points: the index of the first point > value (points.length when none is)
    private static int firstAbove(double[] points, double value) {
        int lo = 0;
        int hi = points.length;
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (points[mid] <= value) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static final int[] NO_ENTRIES = new int[0];

    private static int pointEntryCount(ConnectorPartitionSummary summary) {
        int count = 0;
        for (int[] entries : summary.pointEntries().values()) {
            count += entries.length;
        }
        return count;
    }

    // How many of the points fall in each point entry of the summary (0 for the other entries): a point lies in a point
    // entry exactly when it equals the entry's value, so each point is looked up once instead of compared with each
    // entry. Not a binary search over the sorted entries: they are sorted in SQL byte order, not String#compareTo's.
    private static int[] pointHits(String[] points, ConnectorPartitionSummary summary) {
        Map<String, int[]> pointEntries = summary.pointEntries();
        if (pointEntries.isEmpty()) {
            return null;
        }
        int[] hits = new int[summary.size()];
        for (String point : points) {
            for (int i : pointEntries.getOrDefault(point, NO_ENTRIES)) {
                hits[i]++;
            }
        }
        return hits;
    }

    // Each string point lies in some analyzed partition's [min, max]: a point in none may live in a partition
    // ingested after ANALYZE, so the summaries cannot answer for it.
    private static boolean stringPointsCovered(Constraint constraint, ConnectorPartitionSummary summary) {
        Map<String, int[]> pointEntries = constraint.indexed ? summary.pointEntries() : Map.of();
        for (String point : constraint.stringPoints) {
            boolean covered = false;
            for (int i : pointEntries.getOrDefault(point, NO_ENTRIES)) {
                covered |= summary.rowCount(i) > summary.nullCount(i);
            }
            for (int i = 0; i < summary.size() && !covered; i++) {
                // an indexed point entry not equal to the point does not hold it
                if (constraint.indexed && summary.isPointEntry(i)) {
                    continue;
                }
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
