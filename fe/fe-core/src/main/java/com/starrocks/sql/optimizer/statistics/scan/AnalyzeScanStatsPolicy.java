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
import com.starrocks.connector.statistics.StatisticsUtils;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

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
    private static final Logger LOG = LogManager.getLogger(AnalyzeScanStatsPolicy.class);

    @Override
    public ScanStatsResult estimate(ScanStatsRequest request, ScanStatsSources sources) {
        List<String> decisions = new ArrayList<>();
        PartitionRanges ranges = new PartitionRanges(request, sources);
        Statistics analyzed = sources.analyzed(request);
        boolean usedAnalyze = false;
        Statistics table;
        if (analyzed == null || analyzed.getColumnStatistics().values().stream().allMatch(ColumnStatistic::isUnknown)) {
            if (sources.isMetadataStatisticsBlocked(request)) {
                decisions.add("metadata statistics blocked: ANALYZE only");
                table = analyzed;
            } else if (request.session().getSessionVariable().disableTableStatsFromMetadataForSingleTable()
                    && request.session().getSourceTablesCount() == 1) {
                decisions.add("single-table query: default statistics");
                table = StatisticsUtils.buildDefaultStatistics(request.columns().keySet());
            } else {
                Statistics metadata = ScanStatsPolicy.fileMetadata(request, sources);
                if (metadata != null) {
                    decisions.add("row count from the file-level metadata");
                } else {
                    metadata = sources.connectorMetadata(request);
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
            table = widenTo == null ? analyzed
                    : ScanStatsCombiner.widenColumnRanges(analyzed, request.columns(), widenTo);
        }
        return new ScanStatsResult(table, refineWithAnalyzedPartitionRows(request, sources, table, ranges, decisions),
                usedAnalyze, decisions);
    }

    // With ANALYZE statistics the row count and min / max are those of the whole table, so a predicate on a partition
    // column would be estimated over the table's value range whatever the sizes of the partitions it selects. The
    // per-partition ANALYZE rows answer it instead when they can; otherwise the aggregate plans the scan.
    private static Statistics refineWithAnalyzedPartitionRows(ScanStatsRequest request, ScanStatsSources sources,
                                                              Statistics statistics, PartitionRanges ranges,
                                                              List<String> decisions) {
        if (request.predicate() == null || statistics == null
                || statistics.getStatsSource() != Statistics.StatsSource.ANALYZE
                || request.isIncrementalRead()) {
            return statistics;
        }
        PartitionRowsEstimate estimate = sources.analyzedPartitionRows(request, statistics, ranges);
        if (estimate == null) {
            return statistics;
        }
        decisions.add("row count from the per-partition ANALYZE rows of " + estimate.coveredPartitionColumns()
                + (estimate.rowsEstimated() ? ", with the rows appended since ANALYZE" : ""));
        return ScanStatsCombiner.withAnalyzedPartitionRows(statistics, estimate);
    }

    // The partition source column ranges, read at most once per scan and only when a step needs them. A failed read
    // is logged once and leaves every step that needs the ranges unchanged.
    private static final class PartitionRanges implements Supplier<Map<String, Pair<Double, Double>>> {
        private final ScanStatsRequest request;
        private final ScanStatsSources sources;
        private boolean read;
        private Map<String, Pair<Double, Double>> ranges;

        PartitionRanges(ScanStatsRequest request, ScanStatsSources sources) {
            this.request = request;
            this.sources = sources;
        }

        // null when the read failed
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
}
