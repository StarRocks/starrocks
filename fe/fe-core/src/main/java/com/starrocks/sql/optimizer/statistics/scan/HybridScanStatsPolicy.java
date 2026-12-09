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

import com.starrocks.catalog.Column;
import com.starrocks.common.Pair;
import com.starrocks.connector.statistics.PartitionAnalyzedRows;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Plans the row count of a scan from the table version's own metadata even when the table has ANALYZE statistics,
 * and takes from ANALYZE only what metadata cannot measure: the value distribution (NDV, histogram, average size).
 * <p>
 * Table metadata describes the version being read and is planned with the scan predicate, so it needs no freshness
 * checks and applies partition conjuncts exactly where the format can. ANALYZE describes the table as of its last
 * collection and as a whole. The per-partition ANALYZE row count is therefore not used.
 * <p>
 * Everything else follows {@link AnalyzeScanStatsPolicy}: tables other than Iceberg, incremental reads, the
 * statistics blacklist, single-table queries with {@code disable_table_stats_from_metadata_for_single_table}, tables
 * without ANALYZE statistics, a connector that returns no metadata statistics (for example with
 * {@code enable_get_stats_from_external_metadata} off), metadata coarser than partitions
 * ({@link Statistics#isPartitionGranularRowCount()}) for a scan with a predicate, and a scan whose predicate has a
 * conjunct on a partition source column that the metadata row count does not include exactly.
 * <p>
 * A partition column predicate is either absorbed exactly by the metadata (an identity partition equality over the
 * planned files) or estimated by the per-partition ANALYZE rows of the analyze policy; the metadata row count of the
 * pruned partitions is never combined with a whole-table distribution of the column, which describes other rows.
 * <p>
 * A partition that the predicate keeps only in part (a few hours of a day partition) is estimated by the per-partition
 * ANALYZE rows when they can answer the predicate: the metadata is then asked for an exact count only, which stops at
 * the first partly kept partition. When they cannot (a bound they do not resolve, such as a sub-second timestamp),
 * the metadata's estimate ({@link Statistics#getEstimatedConjuncts()}, the partly kept partitions interpolated over
 * their range) is absorbed like an exact count instead of falling back to a whole-table selectivity.
 */
public class HybridScanStatsPolicy implements ScanStatsPolicy {
    private static final Logger LOG = LogManager.getLogger(HybridScanStatsPolicy.class);

    private final ScanStatsPolicy fallback = new AnalyzeScanStatsPolicy();

    @Override
    public ScanStatsResult estimate(ScanStatsRequest request, ScanStatsSources sources) {
        // Only Iceberg reports a per-file row count; another format's metadata would be read and thrown away.
        if (!request.table().isIcebergTable() || request.isIncrementalRead()
                || sources.isMetadataStatisticsBlocked(request)
                || (request.session().getSessionVariable().disableTableStatsFromMetadataForSingleTable()
                && request.session().getSourceTablesCount() == 1)) {
            return fallback.estimate(request, sources);
        }
        Statistics analyzed = sources.analyzed(request);
        if (analyzed == null || analyzed.getColumnStatistics().values().stream().allMatch(ColumnStatistic::isUnknown)) {
            return fallback.estimate(request, sources);
        }
        PartitionRanges ranges = new PartitionRanges(request, sources);
        PartitionRows partitionRows = new PartitionRows(request, sources, analyzed, ranges);
        // A partition count the check below would reject is not worth reading the manifests for. An estimate for a
        // partly kept partition is only wanted when the per-partition ANALYZE rows cannot estimate it. The bounds of
        // the other conjuncts' columns over the counted files narrow the ANALYZE distribution to the counted rows.
        Statistics metadata = ScanStatsPolicy.fileMetadata(request.withPredicateColumnBounds(), sources,
                applied -> !hasPartitionConjunctNotAbsorbed(request, applied, true),
                partitionRows::cannotAnswer);
        if (metadata == null) {
            metadata = sources.connectorMetadata(request);
        }
        if (metadata == null || metadata.getStatsSource() != Statistics.StatsSource.TABLE_METADATA
                || Double.isNaN(metadata.getOutputRowCount())
                || (!metadata.isPartitionGranularRowCount() && request.predicate() != null)) {
            // A row count of coarser units (whole manifests) cannot tell the partitions inside one unit apart, where
            // the per-partition ANALYZE rows can. Without a predicate it counts the whole snapshot, which is current
            // where the ANALYZE row count is as of its collection.
            return fallback.estimate(request, sources);
        }
        if (hasPartitionConjunctNotAbsorbed(request, metadata,
                !metadata.getEstimatedConjuncts().isEmpty() && partitionRows.cannotAnswer())) {
            // The metadata only pruned by it (whole day partitions for an hour range or an IN list, the NULL partition
            // for IS NULL, a bucket) or only interpolated it where the per-partition ANALYZE rows can estimate it:
            // its selectivity inside the kept partitions is for those rows to estimate, as the analyze policy does.
            // The metadata row count with a whole-table distribution would apply it twice.
            return fallback.estimate(request, sources);
        }
        List<String> decisions = new ArrayList<>();
        decisions.add(metadata.getEstimatedConjuncts().isEmpty()
                ? "table metadata row count with the ANALYZE value distribution"
                : "table metadata row count, partly kept partitions interpolated, with the ANALYZE value distribution");
        Map<String, Pair<Double, Double>> columnRanges = ranges.get();
        Statistics merged = ScanStatsCombiner.metadataWithAnalyzedDistribution(metadata, analyzed, request.columns(),
                columnRanges == null ? Map.of() : columnRanges);
        // Like other metadata statistics, the dump records them as planned: replay serves them back as they are.
        return new ScanStatsResult(merged, merged, false, decisions);
    }

    // A partition-granular source reports exactly applied conditions (identity, aligned transforms) apart from those
    // it interpolated (getEstimatedConjuncts), which are absorbed only when `absorbEstimated`. Legacy file statistics
    // report interpolated transform ranges as applied without telling them apart: accept only identity conditions from
    // that path. A conjunct derived only to help pruning is never estimated, so it does not count.
    static boolean hasPartitionConjunctNotAbsorbed(ScanStatsRequest request, Statistics metadata,
                                                   boolean absorbEstimated) {
        List<ScalarOperator> applied = metadata.getAppliedConjuncts() == null ? List.of()
                : metadata.getAppliedConjuncts().stream()
                .filter(conjunct -> absorbEstimated || !metadata.getEstimatedConjuncts().contains(conjunct)).toList();
        return hasPartitionConjunctNotAbsorbed(request, applied,
                metadata.getRowCountGranularity() == Statistics.RowCountGranularity.PARTITION);
    }

    // The partition source column ranges, read at most once per scan; null when the read failed.
    private static final class PartitionRanges implements Supplier<Map<String, Pair<Double, Double>>> {
        private final ScanStatsRequest request;
        private final ScanStatsSources sources;
        private boolean read;
        private Map<String, Pair<Double, Double>> ranges;

        PartitionRanges(ScanStatsRequest request, ScanStatsSources sources) {
            this.request = request;
            this.sources = sources;
        }

        @Override
        public Map<String, Pair<Double, Double>> get() {
            if (!read) {
                read = true;
                try {
                    ranges = sources.partitionSourceColumnRanges(request);
                } catch (Exception e) {
                    LOG.warn("Failed to get partition source column ranges of {}.{}", request.catalogName(),
                            request.table().getName(), e);
                    ranges = null;
                }
            }
            return ranges;
        }
    }

    // Whether the per-partition ANALYZE rows can estimate every partition conjunct of the scan predicate they handle,
    // asked at most once per scan. Rows that use only some partition columns (the others' summaries sampled) leave a
    // partly kept partition of the other columns to the metadata's interpolation.
    private static final class PartitionRows {
        private final ScanStatsRequest request;
        private final ScanStatsSources sources;
        private final Statistics analyzed;
        private final PartitionRanges ranges;
        private Boolean cannotAnswer;

        PartitionRows(ScanStatsRequest request, ScanStatsSources sources, Statistics analyzed,
                      PartitionRanges ranges) {
            this.request = request;
            this.sources = sources;
            this.analyzed = analyzed;
            this.ranges = ranges;
        }

        boolean cannotAnswer() {
            if (cannotAnswer == null) {
                PartitionRowsEstimate estimate = request.predicate() == null ? null
                        : sources.analyzedPartitionRows(request, analyzed, ranges);
                cannotAnswer = estimate == null || !coversEveryHandledConjunct(request, estimate);
            }
            return cannotAnswer;
        }

        private static boolean coversEveryHandledConjunct(ScanStatsRequest request, PartitionRowsEstimate estimate) {
            Set<String> partitionColumns = request.table().getPartitionColumnGranules().keySet();
            return Utils.extractConjuncts(request.predicate()).stream()
                    .filter(conjunct -> PartitionAnalyzedRows.isHandled(conjunct, partitionColumns))
                    .allMatch(conjunct -> estimate.appliedConjuncts().stream().anyMatch(applied -> applied == conjunct));
        }
    }

    // `applied`: the conjuncts applied exactly. A partition-granular count applies them exactly whatever the
    // transform, so an applied conjunct on a transformed column counts as absorbed there too.
    static boolean hasPartitionConjunctNotAbsorbed(ScanStatsRequest request, List<ScalarOperator> applied,
                                                   boolean partitionGranular) {
        if (request.predicate() == null) {
            return false;
        }
        Set<String> partitionColumns = request.table().getPartitionSourceColumnNames();
        if (partitionColumns.isEmpty()) {
            return false;
        }
        Set<String> identityColumns = request.table().getIdentityPartitionColumnNames();
        for (ScalarOperator conjunct : Utils.extractConjuncts(request.predicate())) {
            if (conjunct.isNotEvalEstimate()) {
                continue;
            }
            boolean absorbed = applied.contains(conjunct);
            for (ColumnRefOperator ref : Utils.extractColumnRef(conjunct)) {
                Column column = request.columns().get(ref);
                String name = (column != null ? column.getName() : ref.getName()).toLowerCase(Locale.ROOT);
                if (partitionColumns.contains(name)
                        && !(absorbed && (identityColumns.contains(name) || partitionGranular))) {
                    return true;
                }
            }
        }
        return false;
    }
}
