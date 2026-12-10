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

package com.starrocks.server;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Table;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.statistics.ConnectorPartitionSummary;
import com.starrocks.connector.statistics.ConnectorTableColumnStats;
import com.starrocks.connector.statistics.PartitionAnalyzedRows;
import com.starrocks.connector.statistics.TableChangesSince;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
<<<<<<< HEAD
=======
import com.starrocks.sql.optimizer.statistics.scan.DeclineReason;
import com.starrocks.sql.optimizer.statistics.scan.PartitionRowsEstimate;
>>>>>>> 37e9c71 ([Refactor] Restructure the external table scan statistics code (#86468))
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsSources;
import com.starrocks.statistic.StatisticUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * The statistics sources of an external table scan, read through the metadata manager: the statistics storage for
 * ANALYZE statistics and the catalog's connector for table metadata.
 */
class MetadataScanStatsSources implements ScanStatsSources {
    private static final Logger LOG = LogManager.getLogger(MetadataScanStatsSources.class);

    private final MetadataMgr metadataMgr;

    MetadataScanStatsSources(MetadataMgr metadataMgr) {
        this.metadataMgr = metadataMgr;
    }

    @Override
    public Statistics analyzed(ScanStatsRequest request) {
        // FIXME: In testing env, `_statistics_.external_column_statistics` is not created, ignore query columns stats from it.
        return FeConstants.runningUnitTest ? null :
                metadataMgr.getTableStatisticsFromInternalStatistics(request.table(), request.columns(),
                        request.isQueryTriggerAnalyzeEnabled());
    }

    @Override
    public Statistics connectorMetadata(ScanStatsRequest request) {
        return metadataMgr.getOptionalMetadata(request.catalogName())
                .map(metadata -> metadata.getTableStatistics(request.session(), request.table(), request.columns(),
                        request.partitionKeys(), request.predicate(), request.limit(), request.versionRange()))
                .orElse(null);
    }

    @Override
    public ScanStatsPlan fileMetadata(ScanStatsRequest request) {
        return metadataMgr.getOptionalMetadata(request.catalogName())
                .map(metadata -> metadata.planFileStatistics(request)).orElse(null);
    }

    @Override
    public Map<String, Pair<Double, Double>> partitionSourceColumnRanges(ScanStatsRequest request) {
        return metadataMgr.getOptionalMetadata(request.catalogName())
                .map(metadata -> metadata.getPartitionSourceColumnRanges(request.table(), request.versionRange()))
                .orElse(Map.of());
    }

    @Override
    public boolean isMetadataStatisticsBlocked(ScanStatsRequest request) {
        return StatisticUtils.statisticTableBlackListCheck(request.table().getId());
    }

    // A table takes part by returning its partition columns from getPartitionColumnGranules.
    @Override
    public double analyzedPartitionRows(ScanStatsRequest request, Statistics analyzed,
                                        Supplier<Map<String, Pair<Double, Double>>> partitionSourceColumnRanges) {
        Table table = request.table();
        // ANALYZE statistics are those of the main branch's latest data: a Paimon read of another snapshot or branch
        // (any range other than the latest snapshot) may hold other rows in the same partitions
        if (table.isPaimonTable() && !(request.versionRange() instanceof TvrTableSnapshot)) {
<<<<<<< HEAD
            return Double.NaN;
=======
            return PartitionRowsEstimate.declined(DeclineReason.NOT_APPLICABLE);
>>>>>>> 37e9c71 ([Refactor] Restructure the external table scan statistics code (#86468))
        }
        try {
            Map<String, Double> granules = table.getPartitionColumnGranules();
            Set<String> partitionColumns = granules.keySet();
            List<ScalarOperator> conjuncts = Utils.extractConjuncts(request.predicate());
<<<<<<< HEAD
            if (partitionColumns.isEmpty()
                    || conjuncts.stream().noneMatch(c -> PartitionAnalyzedRows.isHandled(c, partitionColumns))) {
                return Double.NaN;
=======
            if (partitionColumns.isEmpty()) {
                return PartitionRowsEstimate.declined(DeclineReason.NO_PARTITION_COLUMNS);
            }
            if (conjuncts.stream().noneMatch(c -> PartitionAnalyzedRows.isHandled(c, partitionColumns))) {
                return PartitionRowsEstimate.declined(DeclineReason.NOT_APPLICABLE);
>>>>>>> 37e9c71 ([Refactor] Restructure the external table scan statistics code (#86468))
            }
            List<String> columnNames = request.columns().values().stream().map(Column::getName)
                    .filter(name -> partitionColumns.contains(name.toLowerCase(Locale.ROOT)))
                    .distinct().collect(Collectors.toList());
            List<ConnectorTableColumnStats> columnStats = GlobalStateMgr.getCurrentState().getStatisticStorage()
                    .getConnectorTableStatistics(table, columnNames, request.isQueryTriggerAnalyzeEnabled());
            Map<String, ConnectorTableColumnStats> statsByColumn = new HashMap<>();
            for (int i = 0; i < columnNames.size() && i < columnStats.size(); i++) {
                if (!columnStats.get(i).isUnknown()) {
                    statsByColumn.put(columnNames.get(i).toLowerCase(Locale.ROOT), columnStats.get(i));
                }
            }
<<<<<<< HEAD
            // without a summary for every scanned partition column there is nothing to estimate from
            if (statsByColumn.size() < columnNames.size()
                    || statsByColumn.values().stream().anyMatch(stats -> stats.getPartitionSummary() == null)) {
                return Double.NaN;
            }
            Map<String, Pair<Double, Double>> ranges = partitionSourceColumnRanges.get();
            if (ranges == null) {
                return Double.NaN;
=======
            if (statsByColumn.isEmpty()) {
                return PartitionRowsEstimate.declined(DeclineReason.NO_PARTITION_SUMMARY);
            }
            Map<String, Pair<Double, Double>> ranges = partitionSourceColumnRanges.get();
            if (ranges == null) {
                // reading them failed
                return PartitionRowsEstimate.declined(DeclineReason.ERROR);
>>>>>>> 37e9c71 ([Refactor] Restructure the external table scan statistics code (#86468))
            }
            return PartitionAnalyzedRows.estimate(conjuncts, partitionColumns, statsByColumn, ranges, granules,
                    analyzed.getOutputRowCount(), changesSinceAnalyze(request, columnNames, statsByColumn));
        } catch (Exception e) {
            LOG.warn("Failed to estimate the rows of {}.{} from its analyzed partitions", request.catalogName(),
                    table.getName(), e);
<<<<<<< HEAD
            return Double.NaN;
=======
            return PartitionRowsEstimate.declined(DeclineReason.ERROR);
>>>>>>> 37e9c71 ([Refactor] Restructure the external table scan statistics code (#86468))
        }
    }

    // What the table version holds beyond the table as ANALYZE saw it. The time comes from the cached statistics
    // themselves (the latest update_time of the rows they were loaded from), not from the statistics metadata: a newer
    // ANALYZE publishes its metadata before the cache reloads, and its time would date summaries it did not collect.
    // The earliest over the scanned partition columns is taken.
    private TableChangesSince changesSinceAnalyze(ScanStatsRequest request, List<String> columnNames,
                                                  Map<String, ConnectorTableColumnStats> statsByColumn) {
        long analyzedAtMillis = Long.MAX_VALUE;
        ZoneId zone = statisticsTimeZone();
        for (String column : columnNames) {
            LocalDateTime written = parseUpdateTime(statsByColumn.get(column.toLowerCase(Locale.ROOT)).getUpdateTime());
            if (written == null) {
                return TableChangesSince.UNKNOWN;
            }
            analyzedAtMillis = Math.min(analyzedAtMillis, written.atZone(zone).toInstant().toEpochMilli());
        }
        if (analyzedAtMillis == Long.MAX_VALUE) {
            return TableChangesSince.UNKNOWN;
        }
        long at = analyzedAtMillis;
        long[] nameHashes = analyzedPartitionNameHashes(columnNames, statsByColumn);
        return metadataMgr.getOptionalMetadata(request.catalogName())
                .map(metadata -> metadata.getChangesSinceAnalyze(request.table(), request.versionRange(), at,
                        nameHashes))
                .orElse(TableChangesSince.UNKNOWN);
    }

    // The partitions ANALYZE wrote statistics for, when every scanned partition column's summary covers the same ones
    private static long[] analyzedPartitionNameHashes(List<String> columnNames,
                                                      Map<String, ConnectorTableColumnStats> statsByColumn) {
        long[] hashes = null;
        Long fingerprint = null;
        for (String column : columnNames) {
            ConnectorPartitionSummary summary = statsByColumn.get(column.toLowerCase(Locale.ROOT)).getPartitionSummary();
            if (summary.getPartitionNameHashes() == null
                    || (fingerprint != null && fingerprint != summary.getFingerprint())) {
                return null;
            }
            fingerprint = summary.getFingerprint();
            hashes = summary.getPartitionNameHashes();
        }
        return hashes;
    }

    // update_time is written by now() in the statistics session, which takes the global time_zone
    static ZoneId statisticsTimeZone() {
        try {
            String timeZone = GlobalStateMgr.getCurrentState().getVariableMgr().getDefaultSessionVariable().getTimeZone();
            return TimeUtils.getOrSystemTimeZone(timeZone).toZoneId();
        } catch (Exception e) {
            return ZoneId.systemDefault();
        }
    }

    // update_time as the statistics table returns it ("yyyy-MM-dd HH:mm:ss[.fraction]"); null when it is not one.
    static LocalDateTime parseUpdateTime(String updateTime) {
        if (updateTime == null || updateTime.isBlank()) {
            return null;
        }
        try {
            return LocalDateTime.parse(updateTime.trim().replace(' ', 'T'));
        } catch (DateTimeParseException e) {
            return null;
        }
    }
}
