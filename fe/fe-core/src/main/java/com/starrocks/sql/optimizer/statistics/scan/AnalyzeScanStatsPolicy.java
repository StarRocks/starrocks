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

import com.starrocks.common.Pair;
import com.starrocks.common.profile.Tracers;
import com.starrocks.connector.statistics.StatisticsUtils;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The default way to pick the statistics of an external table scan:
 * <ol>
 *   <li>Whole-table ANALYZE statistics win when any requested column has them. Their partition source columns are
 *       widened to the range the table version covers (data written after ANALYZE), and when the predicate falls
 *       on partition columns the row count is taken from the per-partition ANALYZE rows if they can answer.</li>
 *   <li>Otherwise the table format's metadata statistics, combined with ANALYZE histograms when there are any;
 *       except for a blacklisted table (ANALYZE only) and a single-table query with
 *       {@code disable_table_stats_from_metadata_for_single_table} (default statistics).</li>
 * </ol>
 */
public class AnalyzeScanStatsPolicy implements ScanStatsPolicy {
    static final String PARTITION_ROWS_TRACE = "ScanStats.partitionRows";

    @Override
    public ScanStatsResult estimate(ScanStatsRequest request, ScanStatsSources sources, boolean metadataBlocked) {
        return estimate(request, sources, ScanStatsSwitches.read(request, metadataBlocked));
    }

    ScanStatsResult estimate(ScanStatsRequest request, ScanStatsSources sources, ScanStatsSwitches switches) {
        List<String> decisions = new ArrayList<>();
        PartitionSourceRanges ranges = new PartitionSourceRanges(request, sources);
        Statistics analyzed = sources.analyzed(request);
        boolean usedAnalyze = false;
        Statistics table;
        if (lacksAnalyzeStatistics(analyzed)) {
            if (switches.metadataBlocked()) {
                decisions.add("metadata statistics blocked: ANALYZE only");
                // Their row count is unknown (NaN), and a NaN cost makes the optimizer keep a one-phase top-n below
                // the gather, which loses the order a histogram query depends on.
                table = analyzed == null || Double.isNaN(analyzed.getOutputRowCount())
                        ? StatisticsUtils.buildDefaultStatistics(request.columns().keySet())
                        : analyzed;
            } else if (switches.singleTableDefault()) {
                decisions.add("single-table query: default statistics");
                table = StatisticsUtils.buildDefaultStatistics(request.columns().keySet());
            } else {
                Statistics metadata = new FileStatsCollectionRunner(request, switches,
                        sources.fileSourceBudgetMs(request)).collect(() -> sources.fileMetadata(request));
                if (metadata != null) {
                    decisions.add("row count from the file-level metadata");
                } else {
                    metadata = sources.connectorMetadata(request);
                }
                if (metadata == null) {
                    // the connector has no statistics for this scan: the default statistics, applying nothing
                    decisions.add("no table metadata: default statistics");
                    metadata = StatisticsUtils.buildDefaultStatistics(request.columns().keySet());
                }
                if (metadata != null && analyzed != null && analyzed.getColumnStatistics().values().stream()
                        .anyMatch(statistic -> statistic.getHistogram() != null)) {
                    decisions.add("table metadata with ANALYZE histograms");
                    table = ScanStatsCombiner.withAnalyzedHistograms(metadata, analyzed);
                } else {
                    // A connector serving ANALYZE statistics (query dump replay) keeps that stats source, so the
                    // partition predicate stays in the selectivity like ANALYZE statistics do.
                    decisions.add("table metadata");
                    table = metadata;
                }
            }
        } else {
            usedAnalyze = true;
            decisions.add("ANALYZE, widened to the version's partition ranges");
            Map<String, Pair<Double, Double>> widenTo = ranges.get();
            // the histograms keep the counts of the rows their collection read: scale them to the ANALYZE row count
            Statistics scaled = ScanStatsCombiner.withHistogramsScaledToRowCount(analyzed);
            table = widenTo == null ? scaled
                    : ScanStatsCombiner.widenColumnRanges(scaled, request.columns(), widenTo);
        }
        return new ScanStatsResult(table,
                refineWithAnalyzedPartitionRows(request, sources, switches, table, ranges, decisions),
                usedAnalyze, decisions);
    }

    // No ANALYZE statistics to plan with: none, every column unknown, or only histograms (UPDATE HISTOGRAM without a
    // column ANALYZE), which carry no row count.
    static boolean lacksAnalyzeStatistics(Statistics analyzed) {
        return analyzed == null || Double.isNaN(analyzed.getOutputRowCount())
                || analyzed.getColumnStatistics().values().stream().allMatch(ColumnStatistic::isUnknown);
    }

    // With ANALYZE statistics the row count and min / max are those of the whole table, so a predicate on a partition
    // column would be estimated over the table's value range whatever the sizes of the partitions it selects. The
    // per-partition ANALYZE rows answer it instead when they can; otherwise the aggregate plans the scan.
    private static Statistics refineWithAnalyzedPartitionRows(ScanStatsRequest request, ScanStatsSources sources,
                                                              ScanStatsSwitches switches, Statistics statistics,
                                                              PartitionSourceRanges ranges, List<String> decisions) {
        if (request.predicate() == null || statistics == null
                || statistics.getStatsSource() != Statistics.StatsSource.ANALYZE
                || switches.incrementalRead()) {
            return statistics;
        }
        PartitionRowsEstimate estimate =
                CollectedFreshnessRule.apply(sources.analyzedPartitionRows(request, statistics, ranges));
        if (!PartitionRowsEstimate.answers(estimate)) {
            if (estimate != null) {
                decisions.add("per-partition ANALYZE rows declined: " + estimate.declinedReason());
                Tracers.record(Tracers.Module.EXTERNAL, PARTITION_ROWS_TRACE, "declined: " + estimate.declinedReason());
            }
            return statistics;
        }
        decisions.add("row count from the per-partition ANALYZE rows of " + estimate.coveredPartitionColumns()
                + (estimate.rowsEstimated() ? ", with the rows appended since ANALYZE" : ""));
        return ScanStatsCombiner.withAnalyzedPartitionRows(statistics, estimate);
    }
}
