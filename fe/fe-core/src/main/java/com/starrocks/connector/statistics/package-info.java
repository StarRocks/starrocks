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

/**
 * Statistics of external tables. What a connector can do is told by its table and metadata classes; the collection jobs,
 * the background tasks and the planner ask them and never switch on the connector. A capability a connector does not
 * declare is off, and the planner estimates as it did without it.
 *
 * <h2>Counting a scan's rows over partition metadata</h2>
 * A connector with identity partitions (the partition name carries the column values) implements
 * {@link com.starrocks.connector.ConnectorMetadata#metadataCount} by handing an
 * {@link com.starrocks.connector.statistics.IdentityPartitionSource} to
 * {@link com.starrocks.connector.statistics.IdentityPartitionCount#countOrRequest}. It supplies
 * <ul>
 *   <li>a key naming the table (and what else decides the rows, e.g. the branch),</li>
 *   <li>the version the scan reads; a connector without one uses a time bucket (Hive),</li>
 *   <li>a builder listing the partitions of that version with their row counts.</li>
 * </ul>
 * {@link com.starrocks.connector.statistics.ConnectorMetadataSummaryStore} builds it in the background, one build per
 * table at a time, limits its memory and backs off after a failure. Planning never waits for a build.
 *
 * <h2>Histograms</h2>
 * The table class overrides, in {@link com.starrocks.catalog.Table}:
 * <ul>
 *   <li>{@code supportsHistogramStatistics}: ANALYZE TABLE ... UPDATE HISTOGRAM is allowed,</li>
 *   <li>{@code capsStatisticsScans}: its scans honor the {@code connector_table_analyze_scan_*} caps, which also lets a
 *       query trigger a histogram in the background ({@code ConnectorHistogramTask}),</li>
 *   <li>{@code metadataRowCountForSampling}: the row count to size the row sample on,</li>
 *   <li>{@code supportsScheduledHistogramJob}: whether a scheduled job may collect one too, on by default.</li>
 * </ul>
 *
 * <h2>Scan caps</h2>
 * The scan either passes the caps on to its file listing ({@link com.starrocks.connector.StatisticsScanCaps#apply}) and
 * wraps it in {@link com.starrocks.connector.ScanBudgetSampler#boundedIterator}, or, when its SDK lists everything in one
 * call, samples the result with {@link com.starrocks.connector.StatisticsScanCaps#sample}. Both keep the same sample for
 * the same files. Column statistics collection may use a capped scan only if the partition row counts are known to scale
 * its counts by ({@code ExternalStatsCollectTraits#canCapCollectionScans}).
 */
package com.starrocks.connector.statistics;
