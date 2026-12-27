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
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.connector.ConnectorPartitionTraits;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.statistic.AnalyzeStatus;
import com.starrocks.statistic.ColumnStatsMeta;
import com.starrocks.statistic.ExternalAnalyzeStatus;
import com.starrocks.statistic.ExternalBasicStatsMeta;
import com.starrocks.statistic.ExternalSampleBatch;
import com.starrocks.statistic.ExternalSampleBatchPlanner;
import com.starrocks.statistic.ExternalSampleStatisticsCollectJob;
import com.starrocks.statistic.StatisticExecutor;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.statistic.StatisticsCollectJob;
import com.starrocks.statistic.StatisticsCollectJobFactory;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.type.Type;
import io.trino.hive.$internal.org.apache.commons.lang3.tuple.Triple;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

public class ConnectorAnalyzeTask {
    private static final Logger LOG = LogManager.getLogger(ConnectorAnalyzeTask.class);

    private final String catalogName;
    private final Database db;
    private final Table table;
    private Set<String> columns;
    // The result of this run's freshness check, for the queue to hold later triggers of the table off (see
    // ConnectorAnalyzeTaskQueue#holdOffUpToDateColumns): the table's last update time as read, and when it
    // was read. The hold starts at the read, not when the run ends: a run that also collects some columns can
    // take long, and the table may change meanwhile. Unset (0 / null) when no check ran or the connector gave
    // no update time.
    private long checkedAtMs;
    private LocalDateTime checkedTableUpdateTime;

    public ConnectorAnalyzeTask(Triple<String, Database, Table> tableTriple, Set<String> columns) {
        this.catalogName = Preconditions.checkNotNull(tableTriple.getLeft());
        this.db = Preconditions.checkNotNull(tableTriple.getMiddle());
        this.table = Preconditions.checkNotNull(tableTriple.getRight());
        this.columns = columns;
    }

    public Set<String> getColumns() {
        return columns;
    }

    public long getCheckedAtMs() {
        return checkedAtMs;
    }

    public LocalDateTime getCheckedTableUpdateTime() {
        return checkedTableUpdateTime;
    }

    @VisibleForTesting
    void setCheckResult(long checkedAtMs, LocalDateTime checkedTableUpdateTime) {
        this.checkedAtMs = checkedAtMs;
        this.checkedTableUpdateTime = checkedTableUpdateTime;
    }

    // Whether the column's current statistics need no collection given the table's last update time, as
    // #needAnalyze would decide. In-memory only: reads the stats meta, never the connector.
    public boolean isColumnUpToDate(String column, LocalDateTime tableUpdateTime) {
        ExternalBasicStatsMeta statsMeta = GlobalStateMgr.getCurrentState().getAnalyzeMgr()
                .getExternalTableBasicStatsMeta(catalogName, db.getFullName(), table.getName());
        ColumnStatsMeta columnStatsMeta = statsMeta == null ? null : statsMeta.getColumnStatsMeta(column);
        return columnStatsMeta != null && !isAccumulating(columnStatsMeta) && isUpToDate(columnStatsMeta, tableUpdateTime);
    }

    // A sampled column whose partitions are collected over several runs: whether it needs one is told from its
    // statistics rows (see ExternalSampleBatchPlanner), not from the table's last update time.
    private static boolean isAccumulating(ColumnStatsMeta columnStatsMeta) {
        return Config.enable_connector_query_trigger_extend_sample
                && (columnStatsMeta.getRemainingPartitionCount() != null || columnStatsMeta.isSampleExtendable(
                        Config.connector_table_query_trigger_max_sample_partitions));
    }

    // Complete statistics collected after the table's last change: nothing to collect. A previous collection
    // that left partitions of its own request uncollected is never up to date - nothing about the table
    // changing will ever finish it, so on a table that is never written again "up to date" would mean
    // "permanently incomplete".
    private static boolean isUpToDate(ColumnStatsMeta columnStatsMeta, LocalDateTime tableUpdateTime) {
        LocalDateTime lastAnalyzedTime = columnStatsMeta.getUpdateTime();
        return !columnStatsMeta.isCoverageIncomplete() && tableUpdateTime != null && lastAnalyzedTime != null
                && lastAnalyzedTime.isAfter(tableUpdateTime);
    }

    public void mergeTask(ConnectorAnalyzeTask other) {
        this.columns.addAll(other.columns);
    }

    public void removeColumns(Set<String> columns) {
        this.columns.removeAll(columns);
    }

    // `tableUpdateTime` is resolved once by the caller: it comes from the connector, and asking for it
    // again for every column of a wide table is the same answer fetched thirty times.
    private boolean needAnalyze(ColumnStatsMeta columnStatsMeta, LocalDateTime tableUpdateTime) {
        String column = columnStatsMeta.getColumnName();
        if (columnStatsMeta.isCoverageIncomplete()) {
            LOG.info("[ExternalStats] trigger resume | catalog={} db={} table={} column={} collected={} requested={}",
                    catalogName, db.getFullName(), table.getName(), column,
                    columnStatsMeta.getSampledPartitionsHashValue().size(),
                    columnStatsMeta.getRequestedPartitionCount());
            return true;
        }
        if (isUpToDate(columnStatsMeta, tableUpdateTime)) {
            LOG.info("[ExternalStats] trigger skip | catalog={} db={} table={} column={} reason=col_uptodate " +
                            "table_update={} last_analyze={}",
                    catalogName, db.getFullName(), table.getName(), column, tableUpdateTime,
                    columnStatsMeta.getUpdateTime());
            return false;
        }
        return true;
    }

    public Optional<AnalyzeStatus> run() {
        // check analyze status first, if the table is analyzing, skip it. Only a status started under this leader
        // counts: one replayed from an earlier leader that died mid-collection stays PENDING or RUNNING with nobody
        // running it, and would hold the table back until the status expires.
        long leaderSinceMs = GlobalStateMgr.getCurrentState().getDominationStartTimeMs();
        Optional<ExternalAnalyzeStatus> lastAnalyzedStatus = GlobalStateMgr.getCurrentState().getAnalyzeMgr()
                .getAnalyzeStatusMap().values().stream()
                .filter(status -> status instanceof ExternalAnalyzeStatus)
                .map(status -> (ExternalAnalyzeStatus) status)
                .filter(status -> status.getTableUUID().equals(table.getUUID()))
                .filter(status -> status.getStartTime() != null && status.getStartTime()
                        .atZone(ZoneId.systemDefault()).toInstant().toEpochMilli() >= leaderSinceMs)
                .filter(status -> !status.getStatus().equals(StatsConstants.ScheduleStatus.FAILED))
                .max(Comparator.comparing(ExternalAnalyzeStatus::getStartTime));
        if (lastAnalyzedStatus.isPresent()) {
            // Do not analyze the table if the last analyze status is PENDING or RUNNING
            StatsConstants.ScheduleStatus lastScheduleStatus = lastAnalyzedStatus.get().getStatus();
            if (lastScheduleStatus == StatsConstants.ScheduleStatus.PENDING ||
                    lastScheduleStatus == StatsConstants.ScheduleStatus.RUNNING) {
                LOG.info("[ExternalStats] trigger skip | catalog={} db={} table={} reason=analyzing status={}",
                        catalogName, db.getFullName(), table.getName(), lastScheduleStatus);
                return Optional.empty();
            }
        }

        ExternalBasicStatsMeta externalBasicStatsMeta = GlobalStateMgr.getCurrentState().getAnalyzeMgr().
                getExternalTableBasicStatsMeta(catalogName, db.getFullName(), table.getName());
        Optional<LocalDateTime> lastEarliestAnalyzedTime = Optional.empty();
        if (externalBasicStatsMeta != null) {
            Map<String, ColumnStatsMeta> columnStatsMetas = externalBasicStatsMeta.getColumnStatsMetaMap();
            Set<String> needAnalyzeColumns = new HashSet<>(columns);
            // Resolved once for the whole table rather than once per column: it is a connector metadata
            // lookup, and every column of the table gets the same answer.
            long readAtMs = System.currentTimeMillis();
            LocalDateTime tableUpdateTime = StatisticUtils.getTableLastUpdateTime(table);
            if (tableUpdateTime != null) {
                checkedAtMs = readAtMs;
                checkedTableUpdateTime = tableUpdateTime;
            }

            for (String column : columns) {
                ColumnStatsMeta columnStatsMeta = columnStatsMetas.get(column);
                if (columnStatsMeta != null) {
                    LocalDateTime lastAnalyzedTime = columnStatsMeta.getUpdateTime();
                    Preconditions.checkNotNull(lastAnalyzedTime, "Last analyzed time is null");
                    if (isAccumulating(columnStatsMeta) || needAnalyze(columnStatsMeta, tableUpdateTime)) {
                        // need analyze columns, compare the last analyzed time, get the earliest time
                        lastEarliestAnalyzedTime = lastEarliestAnalyzedTime.
                                map(localDateTime -> localDateTime.isAfter(lastAnalyzedTime) ? lastAnalyzedTime : localDateTime).
                                or(() -> Optional.of(lastAnalyzedTime));
                    } else {
                        needAnalyzeColumns.remove(column);
                    }
                } else {
                    lastEarliestAnalyzedTime = Optional.of(LocalDateTime.MIN);
                }
            }
            columns = needAnalyzeColumns;
        }

        if (columns.isEmpty()) {
            LOG.info("[ExternalStats] trigger skip | catalog={} db={} table={} reason=all_uptodate",
                    catalogName, db.getFullName(), table.getName());
            return Optional.empty();
        }

        try {
            if (Config.enable_connector_query_trigger_extend_sample) {
                List<String> sampledColumns = columns.stream()
                        .filter(c -> !StatisticUtils.isDirectValuePartitionColumn(table, c))
                        .collect(Collectors.toList());
                if (!sampledColumns.isEmpty() && ConnectorPartitionTraits.build(table).getPartitionNames().size()
                        > Config.statistic_sample_collect_partition_size) {
                    Optional<AnalyzeStatus> status = executeSampleBatch(sampledColumns, externalBasicStatsMeta);
                    columns = new HashSet<>(columns);
                    columns.removeAll(sampledColumns);
                    // direct-value partition columns went along with the batch, unless it had nothing to read
                    if (status.isPresent() || columns.isEmpty()) {
                        return status;
                    }
                } else if (externalBasicStatsMeta != null && sampledColumns.stream()
                        .map(externalBasicStatsMeta::getColumnStatsMeta)
                        .anyMatch(meta -> meta != null && meta.getRemainingPartitionCount() != null)) {
                    // The table no longer has more partitions than a sample: collect all of them once, since the
                    // update time says nothing about which of them have rows.
                    lastEarliestAnalyzedTime = Optional.of(LocalDateTime.MIN);
                }
            }
            return Optional.of(executeAnalyze(lastEarliestAnalyzedTime.orElse(LocalDateTime.MIN)));
        } finally {
            ConnectContext.remove();
        }
    }

    // Collects the next partitions of a table with too many of them to read at once. Empty when there was nothing to
    // read; the recorded metadata may have been brought up to date all the same.
    private Optional<AnalyzeStatus> executeSampleBatch(List<String> sampledColumns, ExternalBasicStatsMeta statsMeta) {
        ConnectContext context = StatisticUtils.buildConnectContext();
        context.setThreadLocalInfo();
        ExternalSampleBatchPlanner planner = new ExternalSampleBatchPlanner(catalogName, db, table);
        ExternalSampleBatch batch = planner.plan(sampledColumns,
                statsMeta == null ? Map.of() : statsMeta.getColumnStatsMetaMap(), context);
        if (batch == null) {
            LOG.info("[ExternalStats] trigger skip | catalog={} db={} table={} reason=no_sample_batch",
                    catalogName, db.getFullName(), table.getName());
            return Optional.empty();
        }
        if (batch.isMetaOnly()) {
            batch.commit(db, Map.of(), false);
            planner.recordOutcome(batch);
            return Optional.empty();
        }

        List<String> columnNames = new ArrayList<>(batch.getColumns());
        columns.stream().filter(c -> !sampledColumns.contains(c)).forEach(columnNames::add);
        List<Type> columnTypes = columnNames.stream().map(col ->
                StatisticUtils.getQueryStatisticsColumnType(batch.getTable(), col)).collect(Collectors.toList());
        ExternalSampleStatisticsCollectJob job = new ExternalSampleStatisticsCollectJob(catalogName, db,
                batch.getTable(), batch.getPartitions(), columnNames, columnTypes, StatsConstants.AnalyzeType.SAMPLE,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(),
                ConnectorPartitionTraits.build(batch.getTable()).getPartitionNames());
        job.setBatch(batch);
        AnalyzeStatus status = new StatisticExecutor().collectStatistics(context, job,
                registerPending(columnNames, StatsConstants.AnalyzeType.SAMPLE, Maps.newHashMap(batch.describe())),
                false, true /* resetWarehouse */);
        planner.recordOutcome(batch);
        if (!batch.hasProgressed() && status.getStatus() != StatsConstants.ScheduleStatus.FAILED) {
            // Not a collection anyone can use, and the next trigger would do the same again: back off.
            throw new IllegalStateException(String.format("sample batch %s of %s.%s.%s wrote no statistics",
                    batch.getType(), catalogName, db.getFullName(), table.getName()));
        }
        return Optional.of(status);
    }

    private AnalyzeStatus registerPending(List<String> columnNames, StatsConstants.AnalyzeType analyzeType,
                                          Map<String, String> properties) {
        AnalyzeStatus analyzeStatus = new ExternalAnalyzeStatus(GlobalStateMgr.getCurrentState().getNextId(),
                catalogName, db.getOriginName(), table.getName(),
                table.getUUID(),
                Lists.newArrayList(columnNames), analyzeType, StatsConstants.ScheduleType.ONCE,
                properties, LocalDateTime.now());
        analyzeStatus.setStatus(StatsConstants.ScheduleStatus.PENDING);
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().addAnalyzeStatus(analyzeStatus);
        return analyzeStatus;
    }

    public AnalyzeStatus executeAnalyze(LocalDateTime lastAnalyzedTime) {
        // init connect context
        ConnectContext statsConnectCtx = StatisticUtils.buildConnectContext();
        statsConnectCtx.setThreadLocalInfo();
        // init column names and types
        List<String> columnNames = Lists.newArrayList(columns);
        List<Type> columnTypes = columnNames.stream().map(col ->
                StatisticUtils.getQueryStatisticsColumnType(table, col)).collect(Collectors.toList());
        // init partition names
        List<String> partitionNames = ConnectorPartitionTraits.build(table).getPartitionNames();
        // kept so the job can tell whether the updated partitions are the whole table (see
        // ExternalFullStatisticsCollectJob#scansWholeTable) without listing them again
        List<String> tablePartitionNames = partitionNames;
        Set<String> updatedPartitions = StatisticUtils.getUpdatedPartitionNames(table, lastAnalyzedTime);
        if (updatedPartitions == null) {
            // assume all partitions is updated if updatedPartitions is null
            updatedPartitions = new HashSet<>(partitionNames);
        }

        StatsConstants.AnalyzeType analyzeType = StatsConstants.AnalyzeType.FULL;
        if (partitionNames.size() > Config.statistic_sample_collect_partition_size) {
            analyzeType = StatsConstants.AnalyzeType.SAMPLE;
        }
        // only collect updated partitions; a sample cannot be drawn from none (a run that only resumes an incomplete
        // collection finds no updated partition), and the job skips what it already collected
        if (!updatedPartitions.isEmpty() || (analyzeType == StatsConstants.AnalyzeType.FULL && !hasIncompleteColumn())) {
            partitionNames = new ArrayList<>(updatedPartitions);
        }

        // Built first: a job that cannot be built must not leave a PENDING status, which would hold the table back.
        StatisticsCollectJob job = StatisticsCollectJobFactory.buildExternalStatisticsCollectJob(
                catalogName, db, table, partitionNames, columnNames, columnTypes,
                analyzeType, StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), tablePartitionNames);

        StatisticExecutor statisticExecutor = new StatisticExecutor();
        return statisticExecutor.collectStatistics(statsConnectCtx, job,
                registerPending(columnNames, analyzeType, Maps.newHashMap()),
                false, true /* resetWarehouse */);
    }

    private boolean hasIncompleteColumn() {
        ExternalBasicStatsMeta statsMeta = GlobalStateMgr.getCurrentState().getAnalyzeMgr()
                .getExternalTableBasicStatsMeta(catalogName, db.getFullName(), table.getName());
        return statsMeta != null && columns.stream().map(statsMeta::getColumnStatsMeta)
                .anyMatch(meta -> meta != null && meta.isCoverageIncomplete());
    }
}
