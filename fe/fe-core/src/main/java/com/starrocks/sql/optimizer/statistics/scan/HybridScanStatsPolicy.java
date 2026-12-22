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
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
<<<<<<< HEAD
 * Plans the row count of an Iceberg scan from the table version's own metadata, counted over the partitions of a
 * background summary or over the manifests of the manifest list ({@code enable_iceberg_metadata_count}), even when
 * the table has ANALYZE statistics, and takes from ANALYZE only what the count cannot measure: the value distribution
 * (NDV, histogram, average size).
=======
 * Plans the row count of an external table scan from the table version's own metadata when its connector counts it
 * ({@link com.starrocks.connector.ConnectorMetadata#metadataCount}: Iceberg, Paimon and Delta Lake, over the partitions
 * of a background summary or, for Iceberg, over the manifests of the manifest list and, for Paimon, the snapshot's
 * record count), even when the table has ANALYZE statistics, and takes from ANALYZE only what the count cannot
 * measure: the value distribution (NDV, histogram, average size).
>>>>>>> 998e2c919ec... [Enhancement][RB-1306] Count Paimon and Delta Lake scan rows over an identity partition summary (#74811)
 * <p>
 * The count describes the version being read and owns each partition conjunct it reports applied; every other
 * conjunct is left whole to the optimizer, so none is applied twice. A count over whole manifests that leaves a
 * partition conjunct to the optimizer goes to the per-partition ANALYZE rows of {@link AnalyzeScanStatsPolicy}.
 * <p>
<<<<<<< HEAD
 * Everything else follows {@link AnalyzeScanStatsPolicy}: tables other than Iceberg, incremental reads, the
 * statistics blacklist, a scan with no count (the switch off, a limit, no snapshot, a failed count), and a
=======
 * Everything else follows {@link AnalyzeScanStatsPolicy}: incremental reads, the statistics blacklist, a scan with no
 * count (a connector that does not count, a limit, no snapshot, a failed count), and a
>>>>>>> 998e2c919ec... [Enhancement][RB-1306] Count Paimon and Delta Lake scan rows over an identity partition summary (#74811)
 * single-table query with {@code disable_table_stats_from_metadata_for_single_table} when the count does not come
 * from the partition summary.
 */
public class HybridScanStatsPolicy implements ScanStatsPolicy {
    private final AnalyzeScanStatsPolicy fallback = new AnalyzeScanStatsPolicy();

    @Override
    public ScanStatsResult estimate(ScanStatsRequest request, ScanStatsSources sources, boolean metadataBlocked) {
        ScanStatsSwitches switches = ScanStatsSwitches.read(request, metadataBlocked);
<<<<<<< HEAD
        if (request.table().isIcebergTable() && !switches.incrementalRead() && !switches.metadataBlocked()
                && ScanStatsSwitches.metadataCountEnabled(request)) {
=======
        // the connector decides whether it counts: one that does not answers null
        if (!switches.incrementalRead() && !switches.metadataBlocked()) {
>>>>>>> 998e2c919ec... [Enhancement][RB-1306] Count Paimon and Delta Lake scan rows over an identity partition summary (#74811)
            Statistics count = sources.metadataCount(request);
            // a single-table query that keeps the default statistics without metadata takes the count only from the
            // partition summary, which costs nothing to read once it is built
            if (count != null && (!switches.singleTableDefault()
                    || count.getRowCountGranularity() == Statistics.RowCountGranularity.PARTITION)) {
                Statistics analyzed = sources.analyzed(request);
                // a count over whole manifests leaves a partition conjunct (a range inside day partitions) to the
                // optimizer; the per-partition ANALYZE rows of the analyze policy estimate it better than the
                // whole-table distribution would
                if (count.getRowCountGranularity() != Statistics.RowCountGranularity.PARTITION
                        && !AnalyzeScanStatsPolicy.lacksAnalyzeStatistics(analyzed)
                        && hasPartitionConjunctNotAbsorbed(request, count, false)) {
                    return fallback.estimate(request, sources, switches);
                }
                return countWithAnalyzedDistribution(request, sources, count, analyzed);
            }
        }
        return fallback.estimate(request, sources, switches);
    }

    // The metadata count owns each partition conjunct it reports applied and leaves every other conjunct whole to the
    // optimizer (its rows are not narrowed by them at all), so the count is combined as it is: no conjunct is applied
    // twice. Without ANALYZE statistics the count stands alone.
    private static ScanStatsResult countWithAnalyzedDistribution(ScanStatsRequest request, ScanStatsSources sources,
                                                                 Statistics count, Statistics analyzed) {
        if (AnalyzeScanStatsPolicy.lacksAnalyzeStatistics(analyzed)) {
            Statistics alone = ScanStatsCombiner.withVersionDistinctValues(count);
            if (analyzed != null && analyzed.getColumnStatistics().values().stream()
                    .anyMatch(statistic -> statistic.getHistogram() != null)) {
                // only histograms (UPDATE HISTOGRAM): kept, scaled once to the count; the count's granularity, applied
                // conjuncts and version NDVs stay
                Statistics withHistograms = Statistics.buildFrom(alone)
                        .addColumnStatistics(ScanStatsCombiner.withAnalyzedHistograms(alone, analyzed)
                                .getColumnStatistics())
                        .setStatsSource(Statistics.StatsSource.TABLE_METADATA_WITH_ANALYZE).build();
                return new ScanStatsResult(withHistograms, withHistograms, false,
                        List.of("table metadata count with ANALYZE histograms"));
            }
            return new ScanStatsResult(alone, alone, false, List.of("table metadata count"));
        }
        // a failed read leaves the ranges unknown, as on the other paths
        Map<String, Pair<Double, Double>> columnRanges = new PartitionSourceRanges(request, sources).get();
        // the columns without ANALYZE statistics keep the NDV read for the version, as without ANALYZE at all
        Statistics merged = ScanStatsCombiner.metadataWithAnalyzedDistribution(
                ScanStatsCombiner.withVersionDistinctValues(count), analyzed, request.columns(),
                columnRanges == null ? Map.of() : columnRanges,
                count.getVersionDistinctValues().isEmpty() ? Map.of() : sources.analyzedAtMillis(request));
        return new ScanStatsResult(merged, merged, false,
                List.of("table metadata count with the ANALYZE value distribution"));
    }

    // A partition-granular count reports exactly applied conditions (identity, aligned transforms) apart from those it
    // interpolated (getEstimatedConjuncts), which are absorbed only when `absorbEstimated`. A count over manifests is
    // credited with its identity conditions only. A conjunct derived only to help pruning is never estimated, so it
    // does not count.
    static boolean hasPartitionConjunctNotAbsorbed(ScanStatsRequest request, Statistics metadata,
                                                   boolean absorbEstimated) {
        List<ScalarOperator> applied = !metadata.hasReportedAppliedConjuncts() ? List.of()
                : metadata.getAppliedConjuncts().stream()
                .filter(conjunct -> absorbEstimated || !metadata.getEstimatedConjuncts().contains(conjunct)).toList();
        return hasPartitionConjunctNotAbsorbed(request, applied,
                metadata.getRowCountGranularity() == Statistics.RowCountGranularity.PARTITION);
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
