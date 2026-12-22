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
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;

import java.util.Map;
import java.util.function.Supplier;

/**
 * The places the statistics of an external table scan can come from (layer 2). Each method reads one source, or
 * derives one estimate from a source (the per-partition ANALYZE rows), and answers only what that source knows; it
 * decides nothing about which source to use (that is the {@link ScanStatsPolicy}) and does not combine sources
 * (that is {@link ScanStatsCombiner}).
 */
public interface ScanStatsSources {
    /**
     * Whole-table ANALYZE statistics of the requested columns ({@link Statistics.StatsSource#ANALYZE}), or null
     * when the statistics storage is not available.
     */
    Statistics analyzed(ScanStatsRequest request);

    /**
     * When the whole-table ANALYZE statistics of each requested column were collected (epoch millis), from the same
     * cached statistics {@link #analyzed} reads; a column whose time is not known is left out.
     */
    default Map<ColumnRefOperator, Long> analyzedAtMillis(ScanStatsRequest request) {
        return Map.of();
    }

    /**
     * Statistics the table format computes from its own metadata for the scan (files, manifests, partitions,
     * splits), or null when the catalog has no connector.
     */
    Statistics connectorMetadata(ScanStatsRequest request);

    /**
     * The file-level metadata statistics source of the scan, prepared but not read; null when the format has none or
     * it cannot answer this scan.
     */
    default ScanStatsPlan fileMetadata(ScanStatsRequest request) {
        return null;
    }

    /**
     * The row count of the scan from the format's table-level metadata only (a partition summary or the manifest
     * list), with the partition conjuncts it applies; null when the format has none or it cannot answer this scan.
     */
    default Statistics metadataCount(ScanStatsRequest request) {
        return null;
    }

    /**
     * The planning budget of the scan's file-level metadata source in milliseconds: 0 turns the source off, a
     * negative value sets no limit. A format with its own configuration overrides this.
     */
    default long fileSourceBudgetMs(ScanStatsRequest request) {
        return ScanStatsSwitches.configuredFileSourceBudgetMs();
    }


    /**
     * The value range each partition source column covers in the queried table version, by lower-case column name,
     * read from table metadata. Empty when the format does not report it.
     */
    Map<String, Pair<Double, Double>> partitionSourceColumnRanges(ScanStatsRequest request);

    /**
     * The scan row count estimated from the per-partition ANALYZE rows of the partition source columns, given the
     * whole-table statistics, with the conjuncts it accounts for; declined ({@link PartitionRowsEstimate#declined})
     * with the reason when those rows cannot answer for the scan predicate. The count covers the analyzed
     * partitions only, with what was written since reported for {@link CollectedFreshnessRule}. The ranges are read
     * only when the rows can be used.
     */
    PartitionRowsEstimate analyzedPartitionRows(ScanStatsRequest request, Statistics analyzed,
                                 Supplier<Map<String, Pair<Double, Double>>> partitionSourceColumnRanges);
}
