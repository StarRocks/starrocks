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
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.iceberg.IcebergFileShuffleKey;
import com.starrocks.connector.statistics.ConnectorPartitionSummary;
import com.starrocks.connector.statistics.ConnectorPartitionSummaryLoader;
import com.starrocks.connector.statistics.ConnectorTableColumnStats;
import com.starrocks.connector.statistics.PartitionAnalyzedRows;
import com.starrocks.connector.statistics.TableChangesSince;
import com.starrocks.sql.analyzer.FeNameFormat;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.tree.VariantPathRewriteRule;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.DeclineReason;
import com.starrocks.sql.optimizer.statistics.scan.PartitionRowsEstimate;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsSources;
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
    public Map<ColumnRefOperator, Long> analyzedAtMillis(ScanStatsRequest request) {
        if (FeConstants.runningUnitTest) {
            return Map.of();
        }
        try {
            List<ColumnRefOperator> refs = analyzedColumnRefs(request.table(), request.columns());
            List<String> names = refs.stream().map(ref -> request.columns().get(ref).getName()).toList();
            List<ConnectorTableColumnStats> stats = GlobalStateMgr.getCurrentState().getStatisticStorage()
                    .getConnectorTableStatistics(request.table(), names, request.isQueryTriggerAnalyzeEnabled());
            ZoneId zone = statisticsTimeZone();
            Map<ColumnRefOperator, Long> times = new HashMap<>();
            for (int i = 0; i < refs.size() && i < stats.size(); i++) {
                ConnectorTableColumnStats column = stats.get(i);
                LocalDateTime written = column == null || column.isUnknown() ? null
                        : parseUpdateTime(column.getUpdateTime());
                if (written != null) {
                    times.put(refs.get(i), written.atZone(zone).toInstant().toEpochMilli());
                }
            }
            return times;
        } catch (Exception e) {
            LOG.warn("Failed to read the ANALYZE times of {}.{}", request.catalogName(), request.table().getName(), e);
            return Map.of();
        }
    }

    // The columns that can have ANALYZE statistics: a placeholder column such as the one count(*) scans with is not
    // a table column, and asking the statistics cache for it fails a load query on every plan.
    static List<ColumnRefOperator> analyzedColumnRefs(Table table, Map<ColumnRefOperator, Column> columns) {
        return columns.keySet().stream()
                .filter(ref -> canHaveAnalyzedStatistics(table, ref))
                .toList();
    }

    // Whether the statistics cache may be asked for the column of a scan. Three kinds of scan column are not in the
    // table: the placeholder column count(*) scans with, the column the VARIANT path rewrite makes for a path (named
    // like data.id), and the file shuffle key of an Iceberg UPDATE or MERGE INTO. The cache resolves the type of every
    // name of a load before it queries, so one such name fails the whole load - the table's real columns in it get no
    // statistics and are not triggered for analyze.
    static boolean canHaveAnalyzedStatistics(Table table, ColumnRefOperator ref) {
        return !FeNameFormat.FORBIDDEN_COLUMN_NAMES.contains(ref.getName())
                && !(IcebergFileShuffleKey.isFileShuffleKeyName(ref.getName()) && table.getColumn(ref.getName()) == null)
                && !ref.getHints().contains(VariantPathRewriteRule.COLUMN_REF_HINT);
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
    public Statistics metadataCount(ScanStatsRequest request) {
        return metadataMgr.getOptionalMetadata(request.catalogName())
                .map(metadata -> metadata.metadataCount(request)).orElse(null);
    }

    @Override
    public long fileSourceBudgetMs(ScanStatsRequest request) {
        // each format keeps its own budget; 0 for one without a file-level source
        return metadataMgr.getOptionalMetadata(request.catalogName())
                .map(metadata -> metadata.fileStatisticsBudgetMs(request.table())).orElse(0L);
    }

    @Override
    public Map<String, Pair<Double, Double>> partitionSourceColumnRanges(ScanStatsRequest request) {
        return metadataMgr.getOptionalMetadata(request.catalogName())
                .map(metadata -> metadata.getPartitionSourceColumnRanges(request.table(), request.versionRange()))
                .orElse(Map.of());
    }

    // A table takes part by returning its partition columns from getPartitionColumnGranules.
    @Override
    public PartitionRowsEstimate analyzedPartitionRows(
            ScanStatsRequest request, Statistics analyzed,
            Supplier<Map<String, Pair<Double, Double>>> partitionSourceColumnRanges) {
        Table table = request.table();
        // ANALYZE statistics are those of the table's latest data: a read of another version may hold other rows in
        // the same partitions
        if (!metadataMgr.getOptionalMetadata(request.catalogName())
                .map(metadata -> metadata.analyzedStatisticsDescribe(table, request.versionRange())).orElse(true)) {
            return PartitionRowsEstimate.declined(DeclineReason.NOT_APPLICABLE);
        }
        try {
            Map<String, Double> granules = table.getPartitionColumnGranules();
            Set<String> partitionColumns = granules.keySet();
            List<ScalarOperator> conjuncts = Utils.extractConjuncts(request.predicate());
            if (partitionColumns.isEmpty()) {
                return PartitionRowsEstimate.declined(DeclineReason.NO_PARTITION_COLUMNS);
            }
            if (conjuncts.stream().noneMatch(c -> PartitionAnalyzedRows.isHandled(c, partitionColumns))) {
                return PartitionRowsEstimate.declined(DeclineReason.NOT_APPLICABLE);
            }
            List<String> columnNames = request.columns().values().stream().map(Column::getName)
                    .filter(name -> partitionColumns.contains(name.toLowerCase(Locale.ROOT)))
                    .distinct().collect(Collectors.toList());
            List<ConnectorTableColumnStats> columnStats = GlobalStateMgr.getCurrentState().getStatisticStorage()
                    .getConnectorTableStatistics(table, columnNames, request.isQueryTriggerAnalyzeEnabled());
            // the scanned partition columns with a summary; the estimate uses those that agree, and a conjunct on
            // another one is left to the optimizer
            Map<String, ConnectorTableColumnStats> statsByColumn = new HashMap<>();
            long maxPartitions = ConnectorPartitionSummaryLoader.maxPartitions(table);
            for (int i = 0; i < columnNames.size() && i < columnStats.size(); i++) {
                // a summary loaded under a higher limit is not walked past the current one
                if (!columnStats.get(i).isUnknown() && columnStats.get(i).getPartitionSummary() != null
                        && columnStats.get(i).getPartitionSummary().size() <= maxPartitions) {
                    statsByColumn.put(columnNames.get(i).toLowerCase(Locale.ROOT), columnStats.get(i));
                }
            }
            if (statsByColumn.isEmpty()) {
                return PartitionRowsEstimate.declined(DeclineReason.NO_PARTITION_SUMMARY);
            }
            Map<String, Pair<Double, Double>> ranges = partitionSourceColumnRanges.get();
            if (ranges == null) {
                // reading them failed
                return PartitionRowsEstimate.declined(DeclineReason.ERROR);
            }
            return PartitionAnalyzedRows.estimate(conjuncts, partitionColumns, statsByColumn, ranges, granules,
                    analyzed.getOutputRowCount(),
                    covered -> changesSinceAnalyze(request, List.copyOf(covered), statsByColumn));
        } catch (Exception e) {
            LOG.warn("Failed to estimate the rows of {}.{} from its analyzed partitions", request.catalogName(),
                    table.getName(), e);
            return PartitionRowsEstimate.declined(DeclineReason.ERROR);
        }
    }

    // What the table version holds beyond the table as ANALYZE saw it. The time comes from the cached statistics
    // themselves (the latest update_time of the rows they were loaded from), not from the statistics metadata: a newer
    // ANALYZE publishes its metadata before the cache reloads, and its time would date summaries it did not collect.
    // The earliest over the partition columns the estimate uses is taken.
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

    // The partitions ANALYZE wrote statistics for, when the summaries of the columns used cover the same ones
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
