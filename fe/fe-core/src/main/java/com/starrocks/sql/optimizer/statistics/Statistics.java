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

package com.starrocks.sql.optimizer.statistics;

import com.google.common.collect.Lists;
import com.starrocks.common.Pair;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubfieldOperator;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static java.lang.Double.NaN;

public class Statistics {
    public enum StatsSource {
        NONE,
        TABLE_METADATA,
        // The row count from table metadata, the value distribution (NDV, histogram, average size) of the columns that
        // have ANALYZE statistics from ANALYZE (see ScanStatsCombiner). Kept between TABLE_METADATA and ANALYZE: the
        // order ranks how strong a source is (see JDBCPushDownRuleUtils).
        TABLE_METADATA_WITH_ANALYZE,
        ANALYZE,
        // ANALYZE statistics whose row count already applies the scan's partition-column conjuncts, from the
        // per-partition ANALYZE rows (see PartitionAnalyzedRows)
        ANALYZE_PARTITIONS;

        // Whether the row count comes from table metadata, which counts the files or partitions planned for the scan.
        public boolean isTableMetadataRowCount() {
            return this == TABLE_METADATA || this == TABLE_METADATA_WITH_ANALYZE;
        }
    }

    private final double outputRowCount;
    private final Map<ColumnRefOperator, ColumnStatistic> columnStatistics;
    // This flag set true if get table row count from GlobalStateMgr LE 1
    // Table row count in FE depends on BE reporting，but FE may not get report from BE which just started，
    // this causes the table row count stored in FE to be inaccurate.
    private final boolean tableRowCountMayInaccurate;
    private final Collection<ColumnRefOperator> shadowColumns;
    private final StatsSource statsSource;
    // The conjuncts of the scan predicate the row count already includes, as reported by the source that computed
    // the statistics; null when the source does not report them (see ScanAppliedConjuncts).
    private final List<ScalarOperator> appliedConjuncts;
    // The applied conjuncts whose selectivity the row count includes as an estimate rather than exactly: a partition
    // conjunct that keeps some partitions only in part, counted by the share of their range it covers. Never null.
    private final List<ScalarOperator> estimatedConjuncts;
    public enum RowCountGranularity {
        TABLE, MANIFEST, PARTITION
    }

    private final RowCountGranularity rowCountGranularity;

    private final Map<Set<ColumnRefOperator>, MultiColumnCombinedStats> multiColumnCombinedStats;

    // The NDVs the source read for the table version scanned (an Iceberg Puffin sketch of the snapshot, the identity
    // partition values of the counted files), by column, whether or not the column's statistics carry them, with the
    // time each was computed at: a merge with ANALYZE statistics takes whichever NDV is newer. Never null.
    private final Map<ColumnRefOperator, VersionNdv> versionDistinctValues;

    // The statistics collected for a subfield path of a scanned column (s.a, a STRUCT field), by the expression that
    // reads it, so that a predicate on the path is estimated with them. A subfield read has no column ref of its own,
    // so these are not in columnStatistics. Never null.
    private final Map<SubfieldOperator, ColumnStatistic> subfieldStatistics;

    // The output row count of a scan before its predicate is applied, the base its predicate selectivity was
    // estimated over. Kept for a projection above the scan, whose input rows already include the predicate and
    // which narrows a projected path with the predicate again. NaN when not a scan whose statistics were computed
    // here.
    private final double outputRowCountBeforePredicate;
    // The column statistics of the same scan before its predicate. Empty when its row count is not that of the whole table.
    private final Map<ColumnRefOperator, ColumnStatistic> columnStatisticsBeforePredicate;

    // The columns each scan below outputs, and the rows it outputs. However many times joins repeat those rows, the
    // columns of one scan never take more distinct combinations than the scan has rows, which bounds a GROUP BY on
    // several of them. Never null; empty above operators that do not keep it (UNION, CTE consumers).
    private final Map<ColumnRefSet, Double> scanOutputRows;

    /**
     * An NDV read for the table version scanned, and when it was computed (epoch millis): {@link #EXACT} when it
     * counts the very rows scanned (identity partition values of the counted files), so it is never older than
     * statistics collected for the whole table.
     */
    public record VersionNdv(double ndv, long computedAtMillis) {
        public static final long EXACT = Long.MAX_VALUE;

        public static VersionNdv exact(double ndv) {
            return new VersionNdv(ndv, EXACT);
        }
    }

    private static double clampOutputRowCount(double outputRowCount) {
        // Due to the influence of the default filter coefficient,
        // the number of calculated rows may be less than 1.
        // The minimum value of rowCount is set to 1, and values less than 1 are meaningless.
        if (outputRowCount < 1D) {
            return 1D;
        } else {
            return Math.min(outputRowCount, StatisticsEstimateCoefficient.MAXIMUM_ROW_COUNT);
        }
    }

    private Statistics(Builder builder) {
        this.outputRowCount = builder.outputRowCount;
        this.columnStatistics = Collections.unmodifiableMap(builder.columnStatistics);
        this.tableRowCountMayInaccurate = builder.tableRowCountMayInaccurate;
        this.shadowColumns = Collections.unmodifiableCollection(builder.shadowColumns);
        this.statsSource = builder.statsSource;
        this.appliedConjuncts = builder.appliedConjuncts;
        this.estimatedConjuncts = builder.estimatedConjuncts;
        this.rowCountGranularity = builder.rowCountGranularity;
        this.multiColumnCombinedStats = Collections.unmodifiableMap(builder.multiColumnCombinedStats);
        this.versionDistinctValues = Collections.unmodifiableMap(builder.versionDistinctValues);
        this.subfieldStatistics = builder.subfieldStatistics;
        this.outputRowCountBeforePredicate = builder.outputRowCountBeforePredicate;
        this.columnStatisticsBeforePredicate = builder.columnStatisticsBeforePredicate;
        this.scanOutputRows = Collections.unmodifiableMap(builder.scanOutputRows);
    }

    private Statistics(double outputRowCount,
                       Map<ColumnRefOperator, ColumnStatistic> columnStatistics,
                       boolean tableRowCountMayInaccurate,
                       Collection<ColumnRefOperator> shadowColumns,
                       StatsSource statsSource,
                       List<ScalarOperator> appliedConjuncts,
                       List<ScalarOperator> estimatedConjuncts,
                       RowCountGranularity rowCountGranularity,
                       Map<Set<ColumnRefOperator>, MultiColumnCombinedStats> multiColumnCombinedStats,
                       Map<ColumnRefOperator, VersionNdv> versionDistinctValues,
                       Map<SubfieldOperator, ColumnStatistic> subfieldStatistics,
                       double outputRowCountBeforePredicate,
                       Map<ColumnRefOperator, ColumnStatistic> columnStatisticsBeforePredicate,
                       Map<ColumnRefSet, Double> scanOutputRows) {
        this.outputRowCount = outputRowCount;
        this.columnStatistics = Collections.unmodifiableMap(columnStatistics);
        this.tableRowCountMayInaccurate = tableRowCountMayInaccurate;
        this.shadowColumns = Collections.unmodifiableCollection(shadowColumns);
        this.statsSource = statsSource;
        this.appliedConjuncts = appliedConjuncts;
        this.estimatedConjuncts = estimatedConjuncts;
        this.rowCountGranularity = rowCountGranularity;
        this.multiColumnCombinedStats = Collections.unmodifiableMap(multiColumnCombinedStats);
        this.versionDistinctValues = versionDistinctValues;
        this.subfieldStatistics = subfieldStatistics;
        this.outputRowCountBeforePredicate = outputRowCountBeforePredicate;
        this.columnStatisticsBeforePredicate = columnStatisticsBeforePredicate;
        this.scanOutputRows = scanOutputRows;
    }

    public double getOutputRowCount() {
        return outputRowCount;
    }

    public Statistics withOutputRowCount(double newOutputRowCount) {
        double clamped = clampOutputRowCount(newOutputRowCount);
        if (Double.compare(this.outputRowCount, clamped) == 0) {
            return this;
        }
        return new Statistics(clamped, columnStatistics, tableRowCountMayInaccurate, shadowColumns, statsSource,
                appliedConjuncts, estimatedConjuncts, rowCountGranularity, multiColumnCombinedStats,
                versionDistinctValues, subfieldStatistics, outputRowCountBeforePredicate,
                columnStatisticsBeforePredicate, scanOutputRows);
    }

    public Map<ColumnRefSet, Double> getScanOutputRows() {
        return scanOutputRows;
    }

    public double getOutputSize(ColumnRefSet outputColumns) {
        double totalSize = 0;
        boolean nonEmpty = false;
        for (Map.Entry<ColumnRefOperator, ColumnStatistic> entry : columnStatistics.entrySet()) {
            if (shadowColumns.contains(entry.getKey())) {
                continue;
            }
            if (outputColumns.contains(entry.getKey().getId())) {
                if (!entry.getValue().isUnknown()) {
                    totalSize += entry.getValue().getAverageRowSize();
                } else {
                    totalSize += entry.getKey().getType().getTypeSize();
                }
                nonEmpty = true;
            }
        }
        if (nonEmpty) {
            totalSize = Math.max(totalSize, 1.0);
        }
        return totalSize * outputRowCount;
    }

    public double getComputeSize() {
        return getAvgRowSize() * outputRowCount;
    }

    public double getAvgRowSize() {
        // Make it at least 1 byte, otherwise the cost model would propagate estimate error
        double totalSize = 0;
        for (Map.Entry<ColumnRefOperator, ColumnStatistic> entry : columnStatistics.entrySet()) {
            if (shadowColumns.contains(entry.getKey())) {
                continue;
            }
            if (!entry.getValue().isUnknown()) {
                totalSize += entry.getValue().getAverageRowSize();
            } else {
                totalSize += entry.getKey().getType().getTypeSize();
            }
        }
        return Math.max(totalSize, 1.0);
    }

    public ColumnStatistic getColumnStatistic(ColumnRefOperator column) {
        if (columnStatistics.get(column) == null) {
            throw new StarRocksPlannerException(ErrorType.INTERNAL_ERROR,
                    "only found column statistics: %s, but missing statistic of col: %s.",
                    ColumnRefOperator.toString(columnStatistics.keySet()), column);
        } else {
            return columnStatistics.get(column);
        }
    }

    public Map<ColumnRefOperator, ColumnStatistic> getColumnStatistics() {
        return columnStatistics;
    }

    public Collection<ColumnRefOperator> getShadowColumns() {
        return shadowColumns;
    }

    public Map<Set<ColumnRefOperator>, MultiColumnCombinedStats> getMultiColumnCombinedStats() {
        return multiColumnCombinedStats;
    }

    public boolean isTableRowCountMayInaccurate() {
        return this.tableRowCountMayInaccurate;
    }

    public StatsSource getStatsSource() {
        return statsSource;
    }

    /**
     * The conjuncts of the scan predicate the row count already includes, as reported by the source that computed
     * the statistics, or null when it does not report them.
     */
    public List<ScalarOperator> getAppliedConjuncts() {
        return appliedConjuncts;
    }

    /**
     * Whether the source that computed these statistics reported the applied conjuncts. A source that reports none
     * reports an empty list: that is not the same as not reporting at all, where the connector's resolver still
     * derives them (see ScanAppliedConjuncts).
     */
    public boolean hasReportedAppliedConjuncts() {
        return appliedConjuncts != null;
    }

    /**
     * The applied conjuncts whose selectivity the row count includes as an estimate (a partition conjunct matching
     * some partitions only in part) rather than exactly; empty when none.
     */
    public List<ScalarOperator> getEstimatedConjuncts() {
        return estimatedConjuncts;
    }

    public RowCountGranularity getRowCountGranularity() {
        return rowCountGranularity;
    }

    /**
     * The NDVs read for the table version scanned, by column (see the field); empty when the source read none.
     */
    public Map<ColumnRefOperator, VersionNdv> getVersionDistinctValues() {
        return versionDistinctValues;
    }

    /**
     * The statistics of a subfield path read by {@code subfield}, or null when none were collected (see the field).
     */
    public ColumnStatistic getSubfieldStatistic(SubfieldOperator subfield) {
        return subfieldStatistics.get(subfield);
    }

    /**
     * The output row count of a scan before its predicate was applied, or NaN when not a scan whose statistics were
     * computed here (see the field).
     */
    public double getOutputRowCountBeforePredicate() {
        return outputRowCountBeforePredicate;
    }

    public Map<ColumnRefOperator, ColumnStatistic> getColumnStatisticsBeforePredicate() {
        return columnStatisticsBeforePredicate;
    }

    public boolean isPartitionGranularRowCount() {
        return rowCountGranularity == RowCountGranularity.PARTITION;
    }

    public ColumnRefSet getUsedColumns() {
        ColumnRefSet usedColumns = new ColumnRefSet();
        for (ColumnRefOperator col : columnStatistics.keySet()) {
            if (OperatorType.LAMBDA_ARGUMENT.equals(col.getOpType())) {
                continue;
            }
            usedColumns.union(col.getId());
        }
        return usedColumns;
    }

    /**
     * Gets the largest subset of the target columns that has multi-column statistics
     * @param targetColumns The target column set
     * @return The largest subset and its corresponding statistics, or null if no match found
     */
    public Pair<Set<ColumnRefOperator>, MultiColumnCombinedStats> getLargestSubsetMCStats(Set<ColumnRefOperator> targetColumns) {
        if (multiColumnCombinedStats.isEmpty() || targetColumns.size() <= 1) {
            return null;
        }

        Set<ColumnRefOperator> maxColumns = null;
        MultiColumnCombinedStats maxStats = null;
        int maxSize = 0;
        int targetSize = targetColumns.size();

        for (Map.Entry<Set<ColumnRefOperator>, MultiColumnCombinedStats> entry : multiColumnCombinedStats.entrySet()) {
            Set<ColumnRefOperator> keySet = entry.getKey();
            int keySize = keySet.size();

            if (keySize <= maxSize) {
                continue;
            }

            if (targetColumns.containsAll(keySet)) {
                maxColumns = keySet;
                maxStats = entry.getValue();
                maxSize = keySize;

                if (maxSize == targetSize) {
                    return new Pair<>(maxColumns, maxStats);
                }
            }
        }

        return maxColumns != null ? Pair.create(maxColumns, maxStats) : null;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        Statistics that = (Statistics) o;
        return Double.compare(that.outputRowCount, outputRowCount) == 0
                && tableRowCountMayInaccurate == that.tableRowCountMayInaccurate
                && Objects.equals(columnStatistics.keySet(), that.columnStatistics.keySet());
    }

    @Override
    public int hashCode() {
        return Objects.hash(outputRowCount, columnStatistics.keySet(), tableRowCountMayInaccurate);
    }

    public static Builder buildFrom(Statistics other) {
        return new Builder(
                other.getOutputRowCount(),
                other.columnStatistics,
                other.tableRowCountMayInaccurate,
                other.shadowColumns,
                other.statsSource,
                other.appliedConjuncts,
                other.estimatedConjuncts,
                other.rowCountGranularity,
                other.multiColumnCombinedStats,
                other.versionDistinctValues,
                other.subfieldStatistics,
                other.outputRowCountBeforePredicate,
                other.columnStatisticsBeforePredicate,
                other.scanOutputRows);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private double outputRowCount;
        private final Map<ColumnRefOperator, ColumnStatistic> columnStatistics;
        private boolean tableRowCountMayInaccurate;
        // columns not used to compute costs
        // which is used by mv rewrite to make the cost accurate
        private Collection<ColumnRefOperator> shadowColumns;
        private StatsSource statsSource = StatsSource.NONE;
        private List<ScalarOperator> appliedConjuncts;
        private List<ScalarOperator> estimatedConjuncts = List.of();
        private RowCountGranularity rowCountGranularity;
        private final Map<Set<ColumnRefOperator>, MultiColumnCombinedStats> multiColumnCombinedStats;
        private Map<ColumnRefOperator, VersionNdv> versionDistinctValues = Map.of();
        private Map<SubfieldOperator, ColumnStatistic> subfieldStatistics = Map.of();
        private double outputRowCountBeforePredicate = NaN;
        private Map<ColumnRefOperator, ColumnStatistic> columnStatisticsBeforePredicate = Map.of();
        private final Map<ColumnRefSet, Double> scanOutputRows;

        public Builder() {
            this(NaN, new HashMap<>(), false);
        }

        private Builder(double outputRowCount, Map<ColumnRefOperator, ColumnStatistic> columnStatistics,
                        boolean tableRowCountMayInaccurate, Collection<ColumnRefOperator> shadowColumns,
                        StatsSource statsSource, List<ScalarOperator> appliedConjuncts,
                        List<ScalarOperator> estimatedConjuncts,
                        RowCountGranularity rowCountGranularity,
                        Map<Set<ColumnRefOperator>, MultiColumnCombinedStats> multiColumnCombinedStats,
                        Map<ColumnRefOperator, VersionNdv> versionDistinctValues,
                        Map<SubfieldOperator, ColumnStatistic> subfieldStatistics,
                        double outputRowCountBeforePredicate,
                        Map<ColumnRefOperator, ColumnStatistic> columnStatisticsBeforePredicate,
                        Map<ColumnRefSet, Double> scanOutputRows) {
            this.outputRowCount = outputRowCount;
            this.columnStatistics = new HashMap<>(columnStatistics);
            this.tableRowCountMayInaccurate = tableRowCountMayInaccurate;
            this.shadowColumns = shadowColumns;
            this.statsSource = statsSource;
            this.appliedConjuncts = appliedConjuncts;
            this.estimatedConjuncts = estimatedConjuncts;
            this.rowCountGranularity = rowCountGranularity;
            this.multiColumnCombinedStats = (multiColumnCombinedStats == null || multiColumnCombinedStats.isEmpty()) ?
                    new HashMap<>() : new HashMap<>(multiColumnCombinedStats);
            this.versionDistinctValues = versionDistinctValues;
            this.subfieldStatistics = subfieldStatistics;
            this.outputRowCountBeforePredicate = outputRowCountBeforePredicate;
            this.columnStatisticsBeforePredicate = columnStatisticsBeforePredicate;
            this.scanOutputRows = new HashMap<>(scanOutputRows);
        }

        private Builder(double outputRowCount, Map<ColumnRefOperator, ColumnStatistic> columnStatistics,
                        boolean tableRowCountMayInaccurate) {
            this(outputRowCount, columnStatistics, tableRowCountMayInaccurate, Lists.newArrayList(),
                    StatsSource.NONE, null, List.of(), RowCountGranularity.TABLE, new HashMap<>(), Map.of(), Map.of(),
                    NaN, Map.of(), Map.of());
        }

        public Builder setOutputRowCount(double outputRowCount) {
            this.outputRowCount = clampOutputRowCount(outputRowCount);
            return this;
        }

        public double getOutputRowCount() {
            return outputRowCount;
        }

        public Builder setTableRowCountMayInaccurate(boolean tableRowCountMayInaccurate) {
            this.tableRowCountMayInaccurate = tableRowCountMayInaccurate;
            return this;
        }

        public boolean getTableRowCountMayInaccurate() {
            return tableRowCountMayInaccurate;
        }

        public Builder addColumnStatistic(ColumnRefOperator column, ColumnStatistic statistic) {
            this.columnStatistics.put(column, statistic);
            return this;
        }

        public Builder removeColumnStatistic(ColumnRefOperator column) {
            this.columnStatistics.remove(column);
            return this;
        }

        public Builder addColumnStatistics(Map<ColumnRefOperator, ColumnStatistic> columnStatistics) {
            this.columnStatistics.putAll(columnStatistics);
            return this;
        }

        public Builder addMultiColumnStatistics(Map<Set<ColumnRefOperator>, MultiColumnCombinedStats> mcStats) {
            this.multiColumnCombinedStats.putAll(mcStats);
            return this;
        }

        public Builder addMultiColumnStatistics(Set<ColumnRefOperator> columns, MultiColumnCombinedStats mcStats) {
            this.multiColumnCombinedStats.put(columns, mcStats);
            return this;
        }

        public ColumnStatistic getColumnStatistics(ColumnRefOperator columnRefOperator) {
            return this.columnStatistics.get(columnRefOperator);
        }

        public Builder addColumnStatisticsFromOtherStatistic(Statistics statistics, ColumnRefSet hintRefs, boolean withHist) {
            statistics.getColumnStatistics().forEach((k, v) -> {
                if (hintRefs.contains(k.getId())) {
                    this.columnStatistics.put(k, withHist ? v : ColumnStatistic.buildFrom(v).setHistogram(null).build());
                }
            });
            return this;
        }


        public Builder setShadowColumns(Collection<ColumnRefOperator> shadowColumns) {
            this.shadowColumns = shadowColumns;
            return this;
        }

        public Builder setStatsSource(StatsSource statsSource) {
            this.statsSource = statsSource;
            return this;
        }

        public Builder setAppliedConjuncts(List<ScalarOperator> appliedConjuncts) {
            this.appliedConjuncts = appliedConjuncts == null ? null : List.copyOf(appliedConjuncts);
            return this;
        }

        /** The applied conjuncts (see {@link #setAppliedConjuncts}) the row count includes only as an estimate. */
        public Builder setEstimatedConjuncts(List<ScalarOperator> estimatedConjuncts) {
            this.estimatedConjuncts = estimatedConjuncts == null ? List.of() : List.copyOf(estimatedConjuncts);
            return this;
        }

        /** The NDVs read for the table version scanned, by column; see {@link #getVersionDistinctValues}. */
        public Builder setSubfieldStatistics(Map<SubfieldOperator, ColumnStatistic> subfieldStatistics) {
            this.subfieldStatistics = subfieldStatistics == null ? Map.of() : Map.copyOf(subfieldStatistics);
            return this;
        }

        /** The scan's row count before its predicate; see {@link #getOutputRowCountBeforePredicate}. */
        public Builder setOutputRowCountBeforePredicate(double outputRowCountBeforePredicate) {
            this.outputRowCountBeforePredicate = outputRowCountBeforePredicate;
            return this;
        }

        public Builder setColumnStatisticsBeforePredicate(
                Map<ColumnRefOperator, ColumnStatistic> columnStatisticsBeforePredicate) {
            this.columnStatisticsBeforePredicate = columnStatisticsBeforePredicate;
            return this;
        }

        public Builder addScanOutputRows(Map<ColumnRefSet, Double> scanOutputRows) {
            this.scanOutputRows.putAll(scanOutputRows);
            return this;
        }

        public Builder setVersionDistinctValues(Map<ColumnRefOperator, VersionNdv> versionDistinctValues) {
            this.versionDistinctValues = versionDistinctValues == null ? Map.of() : Map.copyOf(versionDistinctValues);
            return this;
        }

        public Builder setRowCountGranularity(RowCountGranularity granularity) {
            this.rowCountGranularity = granularity;
            return this;
        }

        public Statistics build() {
            return new Statistics(this);
        }
    }
}
