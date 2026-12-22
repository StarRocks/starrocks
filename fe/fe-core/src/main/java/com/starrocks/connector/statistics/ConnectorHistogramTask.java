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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.Config;
import com.starrocks.epack.connector.lakeformation.LakeFormationCatalogs;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.AnalyzeStmtAnalyzer;
import com.starrocks.statistic.AnalyzeMgr;
import com.starrocks.statistic.AnalyzeStatus;
import com.starrocks.statistic.ExternalAnalyzeStatus;
import com.starrocks.statistic.ExternalBasicStatsMeta;
import com.starrocks.statistic.ExternalHistogramStatisticsCollectJob;
import com.starrocks.statistic.ExternalHistogramStatsMeta;
import com.starrocks.statistic.StatisticExecutor;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.statistic.columns.ColumnUsage;
import com.starrocks.statistic.columns.ExternalColumnUsage;
import com.starrocks.statistic.columns.PredicateColumnsMgr;
import com.starrocks.type.Type;
import io.trino.hive.$internal.org.apache.commons.lang3.tuple.Triple;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * A query-triggered histogram (MCV + buckets) collection of some columns of one Iceberg or Delta Lake table: the
 * same job as ANALYZE TABLE ... UPDATE HISTOGRAM, run in the background on the leader when a query uses a column that
 * has none or whose histogram has expired (see {@link ConnectorTableTriggerAnalyzeMgr#checkAndUpdateTableStats}).
 *
 * <p>Only columns worth a histogram are collected: filtered or joined columns (the predicate columns the queries
 * recorded), not identity partition columns (their conjuncts are answered by partition metadata and the histogram is
 * dropped, see ScanPredicateStatistics), and not nearly unique ones (connector_query_trigger_histogram_max_ndv_ratio).
 */
public class ConnectorHistogramTask {
    private static final Logger LOG = LogManager.getLogger(ConnectorHistogramTask.class);

    // Uses whose estimate a histogram changes: an equality, IN or range filter, or an equi-join. A GROUP BY or a
    // DISTINCT column is estimated from its NDV, which a histogram does not change.
    private static final EnumSet<ColumnUsage.UseCase> HISTOGRAM_USE_CASES =
            EnumSet.of(ColumnUsage.UseCase.PREDICATE, ColumnUsage.UseCase.JOIN);

    private final String catalogName;
    private final Database db;
    private final Table table;
    private final Set<String> columns;

    public ConnectorHistogramTask(Triple<String, Database, Table> tableTriple, Collection<String> columns) {
        this.catalogName = Preconditions.checkNotNull(tableTriple.getLeft());
        this.db = Preconditions.checkNotNull(tableTriple.getMiddle());
        this.table = Preconditions.checkNotNull(tableTriple.getRight());
        this.columns = new LinkedHashSet<>(columns);
    }

    public Set<String> getColumns() {
        return columns;
    }

    public void mergeTask(ConnectorHistogramTask other) {
        columns.addAll(other.columns);
    }

    public void removeColumns(Collection<String> other) {
        columns.removeAll(other);
    }

    // ============================ Choosing the columns, in memory ============================ //

    /**
     * The columns of {@code candidates} due for a query-triggered histogram, decided from in-memory metadata only:
     * this runs on the query side, in the statistics cache callback, and on the leader for the columns a follower
     * sent. Nothing here reads the connector or the statistics tables.
     */
    public static Set<String> dueColumns(String catalogName, Database db, Table table, Collection<String> candidates) {
        Set<String> due = new LinkedHashSet<>();
        if (!Config.enable_connector_query_trigger_histogram || !isSupportedTable(table)
                || LakeFormationCatalogs.isLakeFormationCatalog(catalogName)) {
            return due;
        }
        // Only identity partition columns: a predicate on one is answered by partition pruning and its histogram is
        // dropped. A transformed one (bucket(16, c1), day(dt)) still has rows filtered inside each partition.
        Set<String> partitionColumns = table.getIdentityPartitionColumnNames();
        AnalyzeMgr analyzeMgr = GlobalStateMgr.getCurrentState().getAnalyzeMgr();
        LocalDateTime now = LocalDateTime.now();
        for (String columnName : candidates) {
            Column column = table.getColumn(columnName);
            if (column == null || partitionColumns.contains(columnName.toLowerCase(Locale.ROOT))
                    || StatisticUtils.isUnsupportedHistogramColumnType(column.getType())) {
                continue;
            }
            ExternalHistogramStatsMeta meta = analyzeMgr.getExternalHistogramStatsMetaMap().get(
                    new AnalyzeMgr.StatsMetaColumnKey(catalogName, db.getFullName(), table.getName(), columnName));
            if (meta == null || isExpired(meta, now)) {
                due.add(columnName);
            }
        }
        return due;
    }

    // A column's statistics say its values are nearly unique when NDV is above this share of the rows: their most
    // common values each hold about one row, and say nothing the NDV does not.
    public static boolean isLowNdv(ConnectorTableColumnStats stats) {
        if (stats == null || stats.isUnknown()) {
            return false;
        }
        return ndvRatio(stats) <= Config.connector_query_trigger_histogram_max_ndv_ratio;
    }

    private static double ndvRatio(ConnectorTableColumnStats stats) {
        long rowCount = stats.getRowCount();
        if (rowCount <= 0) {
            return Double.MAX_VALUE;
        }
        return stats.getColumnStatistic().getDistinctValuesCount() / rowCount;
    }

    /**
     * A column's statistics scaled to the whole table, as the optimizer sees them
     * ({@link StatisticsUtils#estimateColumnStatistics}): a SAMPLE row set covers only some partitions. Unknown when
     * there is no analyze metadata to scale by.
     */
    public static ConnectorTableColumnStats estimate(Table table, String column, ConnectorTableColumnStats stats,
                                                     ExternalBasicStatsMeta statsMeta) {
        if (stats == null || stats.isUnknown() || statsMeta == null
                || !statsMeta.getColumnStatsMetaMap().containsKey(column)) {
            return ConnectorTableColumnStats.unknown();
        }
        return StatisticsUtils.estimateColumnStatistics(table, column, stats, statsMeta);
    }

    // Iceberg and Delta Lake only: their statistics scans honor the connector_table_analyze_scan_* caps. A Hive scan
    // does not yet, so a query on a large Hive table would trigger an uncapped scan per column; Hive joins once it does.
    @VisibleForTesting
    static boolean isSupportedTable(Table table) {
        return (table.isIcebergTable() || table.isDeltalakeTable()) && table.isAnalyzableExternalTable()
                && AnalyzeStmtAnalyzer.isSupportedHistogramAnalyzeTableType(table);
    }

    private static boolean isExpired(ExternalHistogramStatsMeta meta, LocalDateTime now) {
        LocalDateTime updateTime = meta.getUpdateTime();
        return updateTime == null
                || !updateTime.plusSeconds(Config.connector_query_trigger_histogram_interval).isAfter(now);
    }

    // ============================ Running, in the background ============================ //

    public Optional<AnalyzeStatus> run() {
        if (!GlobalStateMgr.getCurrentState().isLeader()) {
            return Optional.empty();
        }
        if (isAnalyzing()) {
            log("skip", "analyzing", columns);
            return Optional.empty();
        }

        // Re-decided at run time: the configs are mutable, and a histogram may have been collected meanwhile.
        Set<String> due = dueColumns(catalogName, db, table, columns);
        if (due.isEmpty()) {
            log("skip", "fresh", columns);
            return Optional.empty();
        }

        List<String> chosen = chooseColumns(due, predicateColumns());
        if (chosen.isEmpty()) {
            log("skip", "not_predicate_or_high_ndv", due);
            return Optional.empty();
        }

        ConnectContext statsConnectCtx = StatisticUtils.buildConnectContext();
        statsConnectCtx.setThreadLocalInfo();
        try {
            return Optional.of(collect(statsConnectCtx, chosen));
        } finally {
            ConnectContext.remove();
        }
    }

    // Another collection of this table, column statistics or histogram, manual or triggered, is pending or running:
    // two scans of one table at once only compete. The next query raises this one again. Only a status started under
    // this leader counts: one replayed from an earlier leader that died mid-collection stays PENDING or RUNNING with
    // nobody running it, and would hold the table back until the status expires.
    private boolean isAnalyzing() {
        long leaderSinceMs = GlobalStateMgr.getCurrentState().getDominationStartTimeMs();
        return GlobalStateMgr.getCurrentState().getAnalyzeMgr().getAnalyzeStatusMap().values().stream()
                .filter(status -> status instanceof ExternalAnalyzeStatus)
                .map(status -> (ExternalAnalyzeStatus) status)
                .filter(status -> table.getUUID().equals(status.getTableUUID()))
                .filter(status -> status.getStartTime() != null && status.getStartTime()
                        .atZone(ZoneId.systemDefault()).toInstant().toEpochMilli() >= leaderSinceMs)
                .anyMatch(status -> status.getStatus() == StatsConstants.ScheduleStatus.PENDING
                        || status.getStatus() == StatsConstants.ScheduleStatus.RUNNING);
    }

    // The columns the queries filter or join on, across all FEs (the predicate columns storage, cached).
    @VisibleForTesting
    Set<String> predicateColumns() {
        List<ExternalColumnUsage> usages = PredicateColumnsMgr.getInstance().queryExternalPredicateColumns(table);
        return usages.stream()
                .filter(usage -> usage.getUseCases().stream().anyMatch(HISTOGRAM_USE_CASES::contains))
                .map(ExternalColumnUsage::getColumnName)
                .collect(Collectors.toSet());
    }

    // The due predicate columns whose values are not nearly unique, lowest NDV/rows first, at most
    // connector_query_trigger_histogram_max_columns of them.
    @VisibleForTesting
    List<String> chooseColumns(Set<String> due, Set<String> predicateColumns) {
        List<String> candidates = due.stream().filter(predicateColumns::contains).collect(Collectors.toList());
        if (candidates.isEmpty()) {
            return candidates;
        }
        List<ConnectorTableColumnStats> stats = GlobalStateMgr.getCurrentState().getStatisticStorage()
                .getConnectorTableStatisticsSync(table, candidates);
        ExternalBasicStatsMeta statsMeta = GlobalStateMgr.getCurrentState().getAnalyzeMgr()
                .getExternalTableBasicStatsMeta(catalogName, db.getFullName(), table.getName());
        Map<String, Double> ratios = new HashMap<>();
        for (int i = 0; i < candidates.size(); i++) {
            ConnectorTableColumnStats columnStats = estimate(table, candidates.get(i), stats.get(i), statsMeta);
            if (isLowNdv(columnStats)) {
                ratios.put(candidates.get(i), ndvRatio(columnStats));
            }
        }
        return ratios.keySet().stream()
                .sorted(Comparator.comparing((String column) -> ratios.get(column)).thenComparing(column -> column))
                .limit(Math.max(Config.connector_query_trigger_histogram_max_columns, 0))
                .collect(Collectors.toList());
    }

    private AnalyzeStatus collect(ConnectContext statsConnectCtx, List<String> columnNames) {
        List<Type> columnTypes = columnNames.stream().map(column -> table.getColumn(column).getType())
                .collect(Collectors.toList());
        Map<String, String> properties = histogramProperties(statsConnectCtx);

        AnalyzeStatus analyzeStatus = new ExternalAnalyzeStatus(GlobalStateMgr.getCurrentState().getNextId(),
                catalogName, db.getOriginName(), table.getName(), table.getUUID(), new ArrayList<>(columnNames),
                StatsConstants.AnalyzeType.HISTOGRAM, StatsConstants.ScheduleType.ONCE, properties,
                LocalDateTime.now());
        analyzeStatus.setStatus(StatsConstants.ScheduleStatus.PENDING);
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().addAnalyzeStatus(analyzeStatus);
        log("run", "collect", columnNames);

        AnalyzeStatus result = new StatisticExecutor().collectStatistics(statsConnectCtx,
                new ExternalHistogramStatisticsCollectJob(catalogName, db, table, columnNames, columnTypes,
                        StatsConstants.AnalyzeType.HISTOGRAM, StatsConstants.ScheduleType.ONCE, properties),
                analyzeStatus, false, true /* resetWarehouse */);
        log(result.getStatus() == StatsConstants.ScheduleStatus.FAILED ? "fail" : "done",
                String.valueOf(result.getStatus()), columnNames);
        return result;
    }

    // The properties ANALYZE TABLE ... UPDATE HISTOGRAM fills in, from the same defaults; the scan caps are left to
    // the global connector_table_analyze_scan_* configs.
    @VisibleForTesting
    Map<String, String> histogramProperties(ConnectContext context) {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(StatsConstants.HISTOGRAM_BUCKET_NUM, String.valueOf(Config.histogram_buckets_size));
        properties.put(StatsConstants.HISTOGRAM_MCV_SIZE, String.valueOf(Config.histogram_mcv_size));
        properties.put(StatsConstants.HISTOGRAM_SAMPLE_RATIO, String.valueOf(Config.histogram_sample_ratio));
        properties.put(StatsConstants.HISTOGRAM_COLLECT_BUCKET_NDV_MODE,
                String.valueOf(Config.histogram_collect_bucket_ndv_mode));
        AnalyzeStmtAnalyzer.resolveHistogramSampleRatio(context,
                new TableName(catalogName, db.getOriginName(), table.getName()), table, properties);
        return properties;
    }

    private void log(String action, String reason, Collection<String> columnNames) {
        LOG.info("[ExternalStats] trigger histogram {} | catalog={} db={} table={} columns={} reason={}", action,
                catalogName, db.getOriginName(), table.getName(), columnNames, reason);
    }
}
