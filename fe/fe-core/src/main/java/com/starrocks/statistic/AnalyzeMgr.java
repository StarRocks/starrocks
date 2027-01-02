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

package com.starrocks.statistic;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Objects;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.Config;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.Pair;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.common.io.Writable;
import com.starrocks.load.loadv2.LoadJobFinalOperation;
import com.starrocks.load.loadv2.ManualLoadTxnCommitAttachment;
import com.starrocks.load.routineload.RLTaskTxnCommitAttachment;
import com.starrocks.metric.TableMetricsEntity;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.image.ImageFormatException;
import com.starrocks.persist.image.ImageWriterV3;
import com.starrocks.persist.image.SectionId;
import com.starrocks.persist.image.SectionLoader;
import com.starrocks.persist.image.SectionReader;
import com.starrocks.persist.image.SectionWriter;
import com.starrocks.persist.metablock.SRMetaBlockEOFException;
import com.starrocks.persist.metablock.SRMetaBlockException;
import com.starrocks.persist.metablock.SRMetaBlockID;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockWriter;
import com.starrocks.persist.proto.AnalyzeJobPB;
import com.starrocks.persist.proto.AnalyzeMgrPB;
import com.starrocks.persist.proto.AnalyzeStatusPB;
import com.starrocks.persist.proto.BasicStatsMetaPB;
import com.starrocks.persist.proto.ExternalBasicStatsMetaPB;
import com.starrocks.persist.proto.ExternalHistogramStatsMetaPB;
import com.starrocks.persist.proto.HistogramStatsMetaPB;
import com.starrocks.persist.proto.MultiColumnStatsMetaPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.StatisticsType;
import com.starrocks.transaction.InsertTxnCommitAttachment;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TxnCommitAttachment;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

public class AnalyzeMgr implements Writable {
    private static final Logger LOG = LogManager.getLogger(AnalyzeMgr.class);
    public static final String USER_CANCEL_MESSAGE = "kill analyze";
    private static final Pair<Long, Long> CHECK_ALL_TABLES =
            new Pair<>(StatsConstants.DEFAULT_ALL_ID, StatsConstants.DEFAULT_ALL_ID);
    public static final String IS_MULTI_COLUMN_STATS = "is_multi_column_stats";

    private final Map<Long, AnalyzeJob> analyzeJobMap;
    private final Map<Long, AnalyzeStatus> analyzeStatusMap;
    private final Map<Long, BasicStatsMeta> basicStatsMetaMap;
    private final Map<StatsMetaKey, ExternalBasicStatsMeta> externalBasicStatsMetaMap;
    private final Map<Pair<Long, String>, HistogramStatsMeta> histogramStatsMetaMap;
    private final Map<StatsMetaColumnKey, ExternalHistogramStatsMeta> externalHistogramStatsMetaMap;
    private final Map<MultiColumnStatsKey, MultiColumnStatsMeta> multiColumnStatsMetaMap;

    // ConnectContext of all currently running analyze tasks
    private final Map<Long, ConnectContext> connectionMap = Maps.newConcurrentMap();
    // Cancellation markers for analyze tasks. Used to make KILL ANALYZE deterministic even if it misses the SQL window.
    private final Set<Long> cancelledAnalyzeIds = java.util.concurrent.ConcurrentHashMap.newKeySet();
    // only first load of table will trigger analyze, so we don't need limit thread pool queue size
    private static final ExecutorService ANALYZE_TASK_THREAD_POOL = ThreadPoolManager.newDaemonFixedThreadPool(
            Config.statistic_analyze_task_pool_size, Integer.MAX_VALUE,
            "analyze-task-concurrency-pool", true);

    private final Set<Long> dropPartitionIds = new ConcurrentSkipListSet<>();
    private final List<Pair<Long, Long>> checkTableIds = Lists.newArrayList(CHECK_ALL_TABLES);

    private LocalDateTime lastCleanTime;

    // Serializes the read-modify-write behind updateExternalBasicStatsMeta; see its javadoc.
    private final Object externalBasicStatsMetaCommitLock = new Object();

    public AnalyzeMgr() {
        analyzeJobMap = Maps.newConcurrentMap();
        analyzeStatusMap = Maps.newConcurrentMap();
        basicStatsMetaMap = Maps.newConcurrentMap();
        externalBasicStatsMetaMap = Maps.newConcurrentMap();
        histogramStatsMetaMap = Maps.newConcurrentMap();
        externalHistogramStatsMetaMap = Maps.newConcurrentMap();
        multiColumnStatsMetaMap = Maps.newConcurrentMap();
    }

    public AnalyzeJob getAnalyzeJob(long id) {
        return analyzeJobMap.get(id);
    }

    public AnalyzeStatus getAnalyzeStatus(long id) {
        return analyzeStatusMap.get(id);
    }

    public void addAnalyzeJob(AnalyzeJob job) throws AlreadyExistsException {
        for (AnalyzeJob analyzeJob : analyzeJobMap.values()) {
            try {
                if (analyzeJob.getCatalogName().equals(job.getCatalogName()) &&
                        analyzeJob.getDbName().equals(job.getDbName()) &&
                        analyzeJob.getColumns().stream().sorted().collect(Collectors.toList())
                        .equals(job.getColumns().stream().sorted().collect(Collectors.toList())) &&
                        analyzeJob.getTableName().equals(job.getTableName()) &&
                        analyzeJob.getAnalyzeType().equals(job.getAnalyzeType()) &&
                        analyzeJob.getScheduleType().equals(job.getScheduleType()) &&
                        analyzeJob.getProperties().equals(job.getProperties())) {
                    throw new AlreadyExistsException("AnalyzeJob Already Exists");
                }
            } catch (MetaNotFoundException e) {
                LOG.warn("add analyze job failed", e);
            }
        }

        long id = GlobalStateMgr.getCurrentState().getNextId();
        job.setId(id);
        GlobalStateMgr.getCurrentState().getEditLog().logAddAnalyzeJob(job,
                wal -> analyzeJobMap.put(id, job));
    }

    public void updateAnalyzeJobWithoutLog(AnalyzeJob job) {
        analyzeJobMap.put(job.getId(), job);
    }

    public void updateAnalyzeJobWithLog(AnalyzeJob job) {
        GlobalStateMgr.getCurrentState().getEditLog().logAddAnalyzeJob(job,
                wal -> analyzeJobMap.put(job.getId(), job));
    }

    public void removeAnalyzeJob(long id) {
        if (id == -1) {
            List<Long> keysToRemove = new ArrayList<>(analyzeJobMap.keySet());
            for (Long key : keysToRemove) {
                AnalyzeJob job = analyzeJobMap.get(key);
                GlobalStateMgr.getCurrentState().getEditLog()
                        .logRemoveAnalyzeJob(job, wal -> analyzeJobMap.remove(key));
            }
        }
        if (analyzeJobMap.containsKey(id)) {
            AnalyzeJob job = analyzeJobMap.get(id);
            GlobalStateMgr.getCurrentState().getEditLog()
                    .logRemoveAnalyzeJob(job, wal -> analyzeJobMap.remove(id));
        }
    }

    public List<AnalyzeJob> getAllAnalyzeJobList() {
        return Lists.newLinkedList(analyzeJobMap.values());
    }

    public List<NativeAnalyzeJob> getAllNativeAnalyzeJobList() {
        return analyzeJobMap.values().stream().filter(AnalyzeJob::isNative).map(job -> (NativeAnalyzeJob) job).
                collect(Collectors.toList());
    }

    public List<ExternalAnalyzeJob> getAllExternalAnalyzeJobList() {
        return analyzeJobMap.values().stream().filter(job -> !job.isNative()).map(job -> (ExternalAnalyzeJob) job).
                collect(Collectors.toList());
    }

    public void replayAddAnalyzeJob(AnalyzeJob job) {
        analyzeJobMap.put(job.getId(), job);
    }

    public void replayRemoveAnalyzeJob(AnalyzeJob job) {
        analyzeJobMap.remove(job.getId());
    }

    public void addAnalyzeStatus(AnalyzeStatus status) {
        GlobalStateMgr.getCurrentState().getEditLog()
                .logAddAnalyzeStatus(status, wal -> analyzeStatusMap.put(status.getId(), status));
    }

    public void replayAddAnalyzeStatus(AnalyzeStatus status) {
        analyzeStatusMap.put(status.getId(), status);
    }

    public void replayRemoveAnalyzeStatus(AnalyzeStatus status) {
        analyzeStatusMap.remove(status.getId());
    }

    public Map<Long, AnalyzeStatus> getAnalyzeStatusMap() {
        return analyzeStatusMap;
    }

    public void clearExpiredAnalyzeStatus() {
        List<AnalyzeStatus> expireList = Lists.newArrayList();
        for (AnalyzeStatus analyzeStatus : analyzeStatusMap.values()) {
            LocalDateTime now = LocalDateTime.now();
            if (analyzeStatus.getStartTime().plusSeconds(Config.statistic_analyze_status_keep_second).isBefore(now)) {
                expireList.add(analyzeStatus);
            }
        }
        for (AnalyzeStatus status : expireList) {
            GlobalStateMgr.getCurrentState().getEditLog()
                    .logRemoveAnalyzeStatus(status, wal -> analyzeStatusMap.remove(status.getId()));
        }
    }

    public void dropAnalyzeStatus(Long tableId) {
        List<AnalyzeStatus> expireList = Lists.newArrayList();
        for (AnalyzeStatus analyzeStatus : analyzeStatusMap.values()) {
            if (analyzeStatus.isNative() &&
                    ((NativeAnalyzeStatus) analyzeStatus).getTableId() == tableId) {
                expireList.add(analyzeStatus);
            }
        }
        for (AnalyzeStatus status : expireList) {
            GlobalStateMgr.getCurrentState().getEditLog()
                    .logRemoveAnalyzeStatus(status, wal -> analyzeStatusMap.remove(status.getId()));
        }
    }

    public void dropExternalAnalyzeStatus(String tableUUID) {
        List<AnalyzeStatus> expireList = analyzeStatusMap.values().stream().
                filter(status -> status instanceof ExternalAnalyzeStatus).
                filter(status -> ((ExternalAnalyzeStatus) status).getTableUUID().equals(tableUUID)).
                toList();

        for (AnalyzeStatus status : expireList) {
            GlobalStateMgr.getCurrentState().getEditLog()
                    .logRemoveAnalyzeStatus(status, wal -> analyzeStatusMap.remove(status.getId()));
        }
    }

    public void dropExternalBasicStatsData(String tableUUID) {
        StatisticExecutor statisticExecutor = new StatisticExecutor();
        statisticExecutor.dropExternalTableStatistics(StatisticUtils.buildConnectContext(), tableUUID);
    }

    public void dropExternalBasicStatsData(String catalogName, String dbName, String tableName) {
        StatisticExecutor statisticExecutor = new StatisticExecutor();
        statisticExecutor.dropExternalTableStatistics(StatisticUtils.buildConnectContext(), catalogName, dbName, tableName);
    }

    public void dropAnalyzeJob(String catalogName, String dbName, String tblName) {
        List<AnalyzeJob> expireList = Lists.newArrayList();
        try {
            for (AnalyzeJob analyzeJob : analyzeJobMap.values()) {
                if (analyzeJob.getCatalogName().equals(catalogName) &&
                        analyzeJob.getDbName().equals(dbName) &&
                        analyzeJob.getTableName().equals(tblName)) {
                    expireList.add(analyzeJob);
                }
            }
        } catch (MetaNotFoundException e) {
            LOG.warn("drop analyze job failed", e);
        }
        for (AnalyzeJob job : expireList) {
            GlobalStateMgr.getCurrentState().getEditLog()
                    .logRemoveAnalyzeJob(job, wal -> analyzeJobMap.remove(job.getId()));
        }
    }

    public void addBasicStatsMeta(BasicStatsMeta basicStatsMeta) {
        GlobalStateMgr.getCurrentState().getEditLog().logAddBasicStatsMeta(
                basicStatsMeta, wal -> basicStatsMetaMap.put(basicStatsMeta.getTableId(), basicStatsMeta));
    }

    void addBasicStatsMeta(BasicStatsMeta meta, List<Long> partitions) {
        if (partitions == null) {
            addBasicStatsMeta(meta);
            return;
        }
        GlobalStateMgr.getCurrentState().getEditLog().logAddBasicStatsMeta(
                meta, partitions, wal -> basicStatsMetaMap.put(meta.getTableId(), meta));
    }

    public void replayAddBasicStatsMeta(BasicStatsMeta basicStatsMeta) {
        basicStatsMetaMap.put(basicStatsMeta.getTableId(), basicStatsMeta);
    }

    public void addExternalBasicStatsMeta(ExternalBasicStatsMeta basicStatsMeta) {
        GlobalStateMgr.getCurrentState().getEditLog().logAddExternalBasicStatsMeta(basicStatsMeta,
                wal -> externalBasicStatsMetaMap.put(new StatsMetaKey(basicStatsMeta.getCatalogName(),
                        basicStatsMeta.getDbName(),
                        basicStatsMeta.getTableName()),
                        basicStatsMeta));
    }

    /**
     * Applies {@code updater} to a table's {@link ExternalBasicStatsMeta} - the current one, or null when
     * the table has none yet - and durably records what it returns. Returning null records nothing.
     *
     * <p>Serialized across callers, because committing one is a read-modify-write: the caller clones the
     * current metadata, adds its own columns to it and writes the result back. Two analyze jobs on the same
     * table can easily overlap - the query trigger only keeps its own tasks off each other, and says nothing
     * about the auto collector or a manual ANALYZE - and interleaving their read-modify-writes drops one of
     * them entirely. That used to be harmless, when every job recorded the same complete partition set for
     * every column; now a job records the coverage it actually achieved, per column, so a lost write loses
     * columns and partition sets that nothing will restore until the next full collection. The lock is only
     * ever held for one metadata commit per analyze job, so contention is not a concern.
     */
    public void updateExternalBasicStatsMeta(String catalogName, String dbName, String tableName,
                                             UnaryOperator<ExternalBasicStatsMeta> updater) {
        synchronized (externalBasicStatsMetaCommitLock) {
            ExternalBasicStatsMeta updated =
                    updater.apply(externalBasicStatsMetaMap.get(new StatsMetaKey(catalogName, dbName, tableName)));
            if (updated != null) {
                addExternalBasicStatsMeta(updated);
            }
        }
    }

    public void replayAddExternalBasicStatsMeta(ExternalBasicStatsMeta basicStatsMeta) {
        externalBasicStatsMetaMap.put(new StatsMetaKey(basicStatsMeta.getCatalogName(),
                basicStatsMeta.getDbName(), basicStatsMeta.getTableName()), basicStatsMeta);
    }

    public void removeExternalBasicStatsMeta(String catalogName, String dbName, String tableName) {
        StatsMetaKey key = new StatsMetaKey(catalogName, dbName, tableName);
        // Serialized with updateExternalBasicStatsMeta: a commit that read the entry before this removal would
        // otherwise journal it back afterwards.
        synchronized (externalBasicStatsMetaCommitLock) {
            if (externalBasicStatsMetaMap.containsKey(key)) {
                ExternalBasicStatsMeta basicStatsMeta = externalBasicStatsMetaMap.get(key);
                GlobalStateMgr.getCurrentState().getEditLog().logRemoveExternalBasicStatsMeta(
                        basicStatsMeta, wal -> externalBasicStatsMetaMap.remove(key));
            }
        }
    }

    public void removeExternalHistogramStatsMeta(String catalogName, String dbName, String tableName, List<String> columns) {
        for (String column : columns) {
            StatsMetaColumnKey histogramKey = new StatsMetaColumnKey(catalogName, dbName, tableName, column);
            if (externalHistogramStatsMetaMap.containsKey(histogramKey)) {
                GlobalStateMgr.getCurrentState().getEditLog().logRemoveExternalHistogramStatsMeta(
                        externalHistogramStatsMetaMap.get(histogramKey),
                        wal -> externalHistogramStatsMetaMap.remove(histogramKey));
            }
        }
    }

    public void replayRemoveExternalBasicStatsMeta(ExternalBasicStatsMeta basicStatsMeta) {
        externalBasicStatsMetaMap.remove(new StatsMetaKey(basicStatsMeta.getCatalogName(),
                basicStatsMeta.getDbName(), basicStatsMeta.getTableName()));
    }

    public void addMultiColumnStatsMeta(MultiColumnStatsMeta meta) {
        GlobalStateMgr.getCurrentState().getEditLog().logAddMultiColumnStatsMeta(meta, wal -> {
            multiColumnStatsMetaMap.put(
                    new MultiColumnStatsKey(meta.getTableId(), meta.getColumnIds(), meta.getStatsTypes()), meta);
        });
    }

    public void replayAddMultiColumnStatsMeta(MultiColumnStatsMeta meta) {
        multiColumnStatsMetaMap.put(new MultiColumnStatsKey(meta.getTableId(), meta.getColumnIds(), meta.getStatsTypes()), meta);
    }

    public void replayRemoveMultiColumnStatsMeta(MultiColumnStatsMeta meta) {
        multiColumnStatsMetaMap.remove(new MultiColumnStatsKey(meta.getTableId(), meta.getColumnIds(), meta.getStatsTypes()));
    }

    public Map<MultiColumnStatsKey, MultiColumnStatsMeta> getMultiColumnStatsMetaMap() {
        return multiColumnStatsMetaMap;
    }

    public void refreshBasicStatisticsCache(Long dbId, Long tableId, List<String> columns, boolean async) {
        refreshBasicStatisticsCache(dbId, tableId, columns, async, null);
    }

    public void refreshBasicStatisticsCache(Long dbId, Long tableId, List<String> columns, boolean async,
                                            List<Long> partitions) {
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, tableId);
        if (table == null) {
            return;
        }

        var storage = GlobalStateMgr.getCurrentState().getStatisticStorage();
        if (partitions == null) {
            storage.refreshTableStatistic(table, !async);
        } else {
            storage.refreshTableStatistic(table, partitions, !async);
        }
        storage.refreshColumnStatistics(table, columns, !async);
    }

    public void expireTableAndColumnStatistics(Long dbId, Long tableId, List<String> columns) {
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, tableId);
        if (table == null) {
            return;
        }
        GlobalStateMgr.getCurrentState().getStatisticStorage().expireTableAndColumnStatistics(table, columns);
    }

    public void expireConnectorTableAndColumnStatistics(String catalogName, String dbName,
                                                        String tableName, List<String> columns) {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getTable(new ConnectContext(), catalogName, dbName, tableName);
        if (table == null) {
            return;
        }

        GlobalStateMgr.getCurrentState().getStatisticStorage().expireConnectorTableColumnStatistics(table, columns);
    }

    public void refreshConnectorTableBasicStatisticsCache(String catalogName, String dbName, String tableName,
                                                          List<String> columns, boolean async) {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getTable(new ConnectContext(), catalogName, dbName, tableName);
        if (table == null) {
            return;
        }
        GlobalStateMgr.getCurrentState().getStatisticStorage()
                .refreshConnectorTableColumnStatistics(table, columns, !async);
    }

    public void refreshMultiColumnStatisticsCache(long tableId, boolean isSync) {
        GlobalStateMgr.getCurrentState().getStatisticStorage().refreshMultiColumnStatistics(tableId, isSync);
    }

    public void replayRemoveBasicStatsMeta(BasicStatsMeta basicStatsMeta) {
        basicStatsMetaMap.remove(basicStatsMeta.getTableId());
    }

    public BasicStatsMeta getTableBasicStatsMeta(long tableId) {
        return basicStatsMetaMap.get(tableId);
    }

    public Map<Long, BasicStatsMeta> getBasicStatsMetaMap() {
        return basicStatsMetaMap;
    }

    public long getExistUpdateRows(Long tableId) {
        BasicStatsMeta existInfo =  basicStatsMetaMap.get(tableId);
        return existInfo == null ? 0 : existInfo.getTotalRows();
    }

    public Map<StatsMetaKey, ExternalBasicStatsMeta> getExternalBasicStatsMetaMap() {
        return externalBasicStatsMetaMap;
    }

    public ExternalBasicStatsMeta getExternalTableBasicStatsMeta(String catalogName, String dbName, String tableName) {
        return externalBasicStatsMetaMap.get(new StatsMetaKey(catalogName, dbName, tableName));
    }

    public List<HistogramStatsMeta> getHistogramMetaByTable(long tableId) {
        return histogramStatsMetaMap.entrySet().stream()
                .filter(x -> x.getKey().first == tableId)
                .map(Map.Entry::getValue)
                .collect(Collectors.toList());
    }

    public void addHistogramStatsMeta(HistogramStatsMeta histogramStatsMeta) {
        GlobalStateMgr.getCurrentState().getEditLog().logAddHistogramStatsMeta(histogramStatsMeta, wal -> {
            histogramStatsMetaMap.put(
                    new Pair<>(histogramStatsMeta.getTableId(), histogramStatsMeta.getColumn()), histogramStatsMeta);

        });
    }

    public void replayAddHistogramStatsMeta(HistogramStatsMeta histogramStatsMeta) {
        histogramStatsMetaMap.put(
                new Pair<>(histogramStatsMeta.getTableId(), histogramStatsMeta.getColumn()), histogramStatsMeta);
    }

    public void refreshHistogramStatisticsCache(Long dbId, Long tableId, List<String> columns, boolean async) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (null == db) {
            return;
        }
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (null == table) {
            return;
        }

        GlobalStateMgr.getCurrentState().getStatisticStorage().refreshHistogramStatistics(table, columns, !async);
    }

    public void replayRemoveHistogramStatsMeta(HistogramStatsMeta histogramStatsMeta) {
        histogramStatsMetaMap.remove(new Pair<>(histogramStatsMeta.getTableId(), histogramStatsMeta.getColumn()));
    }

    public Map<Pair<Long, String>, HistogramStatsMeta> getHistogramStatsMetaMap() {
        return histogramStatsMetaMap;
    }

    public Map<StatsMetaColumnKey, ExternalHistogramStatsMeta> getExternalHistogramStatsMetaMap() {
        return externalHistogramStatsMetaMap;
    }

    public void addExternalHistogramStatsMeta(ExternalHistogramStatsMeta histogramStatsMeta) {
        GlobalStateMgr.getCurrentState().getEditLog().logAddExternalHistogramStatsMeta(histogramStatsMeta, wal -> {
            externalHistogramStatsMetaMap.put(new StatsMetaColumnKey(histogramStatsMeta.getCatalogName(),
                            histogramStatsMeta.getDbName(),
                            histogramStatsMeta.getTableName(),
                            histogramStatsMeta.getColumn()), histogramStatsMeta);
        });
    }

    public void replayAddExternalHistogramStatsMeta(ExternalHistogramStatsMeta histogramStatsMeta) {
        externalHistogramStatsMetaMap.put(new StatsMetaColumnKey(histogramStatsMeta.getCatalogName(),
                histogramStatsMeta.getDbName(), histogramStatsMeta.getTableName(), histogramStatsMeta.getColumn()),
                histogramStatsMeta);
    }

    public void replayRemoveExternalHistogramStatsMeta(ExternalHistogramStatsMeta histogramStatsMeta) {
        externalHistogramStatsMetaMap.remove(new StatsMetaColumnKey(histogramStatsMeta.getCatalogName(),
                histogramStatsMeta.getDbName(), histogramStatsMeta.getTableName(), histogramStatsMeta.getColumn()));
    }

    public void refreshConnectorTableHistogramStatisticsCache(String catalogName, String dbName, String tableName,
                                                              List<String> columns, boolean async) {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getTable(new ConnectContext(), catalogName, dbName, tableName);
        if (table == null) {
            return;
        }

        GlobalStateMgr.getCurrentState().getStatisticStorage().expireConnectorHistogramStatistics(table, columns);
        if (async) {
            GlobalStateMgr.getCurrentState().getStatisticStorage().getConnectorHistogramStatistics(table, columns);
        } else {
            GlobalStateMgr.getCurrentState().getStatisticStorage().getConnectorHistogramStatisticsSync(table, columns);
        }
    }

    public void expireConnectorTableHistogramStatisticsCache(String catalogName, String dbName, String tableName,
                                                              List<String> columns) {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getTable(new ConnectContext(), catalogName, dbName, tableName);
        if (table == null) {
            return;
        }
        GlobalStateMgr.getCurrentState().getStatisticStorage().expireConnectorHistogramStatistics(table, columns);
    }

    /**
     * Replay handler for OP_ADD_EXTERNAL_BASIC_STATS_META on followers.
     * <p>
     * Prefer invalidating the connector cache by the table UUID persisted in the journal, so that replay
     * never resolves external table metadata (which may block on HMS/object storage and stall the replayer).
     * The fresh statistics are reloaded lazily on the next query. Fall back to the legacy metadata-based
     * refresh only for journals written before the UUID was persisted.
     */
    public void replayRefreshExternalBasicStatsCache(ExternalBasicStatsMeta basicStatsMeta) {
        if (invalidateConnectorColumnStatsByUUID(basicStatsMeta.getTableUUID(), basicStatsMeta.getColumns())) {
            return;
        }
        refreshConnectorTableBasicStatisticsCache(basicStatsMeta.getCatalogName(), basicStatsMeta.getDbName(),
                basicStatsMeta.getTableName(), basicStatsMeta.getColumns(), true);
    }

    /**
     * Replay handler for OP_REMOVE_EXTERNAL_BASIC_STATS_META on followers.
     * See {@link #replayRefreshExternalBasicStatsCache} for the UUID-first / legacy-fallback rationale.
     */
    public void replayExpireExternalBasicStatsCache(ExternalBasicStatsMeta basicStatsMeta) {
        if (invalidateConnectorColumnStatsByUUID(basicStatsMeta.getTableUUID(), basicStatsMeta.getColumns())) {
            return;
        }
        expireConnectorTableAndColumnStatistics(basicStatsMeta.getCatalogName(), basicStatsMeta.getDbName(),
                basicStatsMeta.getTableName(), basicStatsMeta.getColumns());
    }

    /**
     * Replay handler for OP_ADD_EXTERNAL_HISTOGRAM_STATS_META on followers.
     * See {@link #replayRefreshExternalBasicStatsCache} for the UUID-first / legacy-fallback rationale.
     */
    public void replayRefreshExternalHistogramStatsCache(ExternalHistogramStatsMeta histogramStatsMeta) {
        List<String> columns = Lists.newArrayList(histogramStatsMeta.getColumn());
        if (invalidateConnectorHistogramStatsByUUID(histogramStatsMeta.getTableUUID(), columns)) {
            return;
        }
        refreshConnectorTableHistogramStatisticsCache(histogramStatsMeta.getCatalogName(),
                histogramStatsMeta.getDbName(), histogramStatsMeta.getTableName(), columns, true);
    }

    /**
     * Replay handler for OP_REMOVE_EXTERNAL_HISTOGRAM_STATS_META on followers.
     * See {@link #replayRefreshExternalBasicStatsCache} for the UUID-first / legacy-fallback rationale.
     */
    public void replayExpireExternalHistogramStatsCache(ExternalHistogramStatsMeta histogramStatsMeta) {
        List<String> columns = Lists.newArrayList(histogramStatsMeta.getColumn());
        if (invalidateConnectorHistogramStatsByUUID(histogramStatsMeta.getTableUUID(), columns)) {
            return;
        }
        expireConnectorTableHistogramStatisticsCache(histogramStatsMeta.getCatalogName(),
                histogramStatsMeta.getDbName(), histogramStatsMeta.getTableName(), columns);
    }

    private boolean invalidateConnectorColumnStatsByUUID(String tableUUID, List<String> columns) {
        // Feature off (default) or legacy journal without a UUID: fall back to the legacy eager refresh.
        if (!Config.enable_external_stats_lazy_refresh_on_replay || tableUUID == null || tableUUID.isEmpty()) {
            return false;
        }
        GlobalStateMgr.getCurrentState().getStatisticStorage()
                .invalidateConnectorTableColumnStatistics(tableUUID, columns);
        return true;
    }

    private boolean invalidateConnectorHistogramStatsByUUID(String tableUUID, List<String> columns) {
        // Feature off (default) or legacy journal without a UUID: fall back to the legacy eager refresh.
        if (!Config.enable_external_stats_lazy_refresh_on_replay || tableUUID == null || tableUUID.isEmpty()) {
            return false;
        }
        GlobalStateMgr.getCurrentState().getStatisticStorage()
                .invalidateConnectorHistogramStatistics(tableUUID, columns);
        return true;
    }

    public void clearStatisticFromDroppedTable() {
        clearStatisticFromNativeDroppedTable();
        clearStatisticFromExternalDroppedTable();
    }

    public void clearStatisticFromNativeDroppedTable() {
        List<Long> dbIds = GlobalStateMgr.getCurrentState().getLocalMetastore().getDbIds();
        Set<Long> tables = new HashSet<>();
        for (Long dbId : dbIds) {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (null == db || StatisticUtils.statisticDatabaseBlackListCheck(db.getFullName())) {
                continue;
            }

            for (Table table : GlobalStateMgr.getCurrentState().getLocalMetastore().getTables(db.getId())) {
                /*
                 * If the meta contains statistical information, but the data is empty,
                 * it means that the table has been truncate or insert overwrite, and it is set to empty,
                 * so it is treated as a table that has been deleted here.
                 */
                if (!StatisticUtils.isEmptyTable(table)) {
                    tables.add(table.getId());
                }
            }
        }

        Set<Long> tableIdHasDeleted = new HashSet<>(basicStatsMetaMap.keySet());
        tableIdHasDeleted.removeAll(tables);
        if (tableIdHasDeleted.isEmpty()) {
            return;
        }

        int exprLimit = Config.expr_children_limit / 2;
        List<Long> batchTableIds = tableIdHasDeleted.stream()
                .distinct()
                .limit(exprLimit)
                .collect(Collectors.toList());

        ConnectContext statsConnectCtx = StatisticUtils.buildConnectContext();
        try (var guard = statsConnectCtx.bindScope()) {
            statsConnectCtx.setStatisticsConnection(true);
            statsConnectCtx.getSessionVariable().setExprChildrenLimit(batchTableIds.size() * 3);

            dropBasicStatsMetaAndData(statsConnectCtx, batchTableIds);
            dropHistogramStatsMetaAndData(statsConnectCtx, batchTableIds);
            dropMultiColumnStatsMetaAndData(statsConnectCtx, batchTableIds);
        }
    }

    public void clearStatisticFromExternalDroppedTable() {
        List<StatsMetaKey> droppedTables = new ArrayList<>();
        for (Map.Entry<StatsMetaKey, ExternalBasicStatsMeta> entry : externalBasicStatsMetaMap.entrySet()) {
            StatsMetaKey tableKey = entry.getKey();
            try {
                boolean exists = GlobalStateMgr.getCurrentState().getMetadataMgr()
                        .tableExists(new ConnectContext(), tableKey.getCatalogName(), tableKey.getDbName(),
                                tableKey.getTableName());
                if (!exists) {
                    LOG.warn("Table {}.{}.{} not exists, clear it's statistics", tableKey.getCatalogName(),
                            tableKey.getDbName(), tableKey.getTableName());
                    droppedTables.add(tableKey);
                }
            } catch (Exception e) {
                LOG.warn("Table {}.{}.{} throw exception, clear it's statistics", tableKey.getCatalogName(),
                        tableKey.getDbName(), tableKey.getTableName(), e);
                droppedTables.add(tableKey);
            }
        }

        for (StatsMetaKey droppedTable : droppedTables) {
            dropExternalBasicStatsMetaAndData(droppedTable.getCatalogName(), droppedTable.getDbName(),
                    droppedTable.getTableName());
            dropExternalHistogramStatsMetaAndData(droppedTable.getCatalogName(), droppedTable.getDbName(),
                    droppedTable.getTableName());
        }
    }

    // At most this many external tables are checked per periodic round; the next round resumes after the last
    // one checked. Each check lists the table's partitions from the connector and queries the statistics table.
    @VisibleForTesting
    static final int EXTERNAL_DROPPED_PARTITION_CLEANUP_TABLES_PER_ROUND = 100;
    // Wall-clock time of the last periodic round, and the table it stopped after. Leader-only, in memory: a new
    // leader simply starts a round right away from the first table.
    private long lastExternalDroppedPartitionCleanupMs = 0;
    private String externalDroppedPartitionCleanupCursor = null;

    // Deletes the column statistics of dropped partitions of external tables, independent of collections. The
    // cleanup at the end of a collection (ExternalFullStatisticsCollectJob#cleanupDroppedPartitionStats) misses a
    // partition dropped after the table's last collection, or still inside the grace at it; the read path
    // aggregates every row of the table, so those rows would keep inflating row count and NDV and pin min/max.
    //
    // Same rule as the in-job cleanup (see ExternalDroppedPartitionStats), over every column the table has
    // statistics for. Errs on the side of keeping rows: a table is skipped when it cannot be resolved, is not
    // partitioned, has a pending or running analyze (which does its own cleanup), or its partition list cannot be
    // obtained or is empty. Never throws.
    //
    // The leader refreshes its own statistics cache, and re-journals the table's statistics metadata so followers
    // drop theirs on replay (see #journalCleanedColumns), as after a collection.
    public void clearStatisticFromExternalDroppedPartition() {
        long graceSeconds = Config.connector_table_analyze_dropped_partition_stats_grace_second;
        long intervalSeconds = Config.connector_table_analyze_dropped_partition_stats_cleanup_interval_second;
        if (graceSeconds <= 0 || intervalSeconds <= 0) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastExternalDroppedPartitionCleanupMs < intervalSeconds * 1000L) {
            return;
        }
        lastExternalDroppedPartitionCleanupMs = now;

        List<StatsMetaKey> round = nextExternalDroppedPartitionCleanupRound();
        if (round.isEmpty()) {
            return;
        }
        Set<StatsMetaKey> analyzing = externalTablesUnderAnalyze();
        int scanned = 0;
        int cleaned = 0;
        int skipped = 0;
        int failed = 0;
        long deletedPartitions = 0;
        ConnectContext context = StatisticUtils.buildConnectContext();
        try (var guard = context.bindScope()) {
            context.setStatisticsConnection(true);
            StatisticExecutor executor = new StatisticExecutor();
            for (StatsMetaKey key : round) {
                scanned++;
                if (analyzing.contains(key)) {
                    skipped++;
                    continue;
                }
                try {
                    int deleted = clearExternalDroppedPartitionStats(context, executor, key, graceSeconds);
                    if (deleted == SKIPPED) {
                        skipped++;
                    } else if (deleted == FAILED) {
                        failed++;
                    } else if (deleted > 0) {
                        cleaned++;
                        deletedPartitions += deleted;
                    }
                } catch (Exception e) {
                    failed++;
                    LOG.warn("[ExternalStats] periodic dropped partition stats cleanup failed | catalog={} db={} " +
                            "table={}", key.getCatalogName(), key.getDbName(), key.getTableName(), e);
                }
            }
        }
        LOG.info("[ExternalStats] periodic dropped partition stats cleanup | tablesScanned={} tablesCleaned={} " +
                        "partitionsDeleted={} tablesSkipped={} tablesFailed={} elapsedMs={}",
                scanned, cleaned, deletedPartitions, skipped, failed, System.currentTimeMillis() - now);
    }

    // The tables to check this round: up to EXTERNAL_DROPPED_PARTITION_CLEANUP_TABLES_PER_ROUND, in a stable
    // order, starting after the table the previous round stopped at and wrapping around.
    private List<StatsMetaKey> nextExternalDroppedPartitionCleanupRound() {
        List<StatsMetaKey> keys = externalBasicStatsMetaMap.keySet().stream()
                .sorted(Comparator.comparing(AnalyzeMgr::cleanupOrderKey))
                .collect(Collectors.toList());
        if (keys.isEmpty()) {
            externalDroppedPartitionCleanupCursor = null;
            return keys;
        }
        int start = 0;
        if (externalDroppedPartitionCleanupCursor != null) {
            while (start < keys.size()
                    && cleanupOrderKey(keys.get(start)).compareTo(externalDroppedPartitionCleanupCursor) <= 0) {
                start++;
            }
            if (start == keys.size()) {
                start = 0;
            }
        }
        int count = Math.min(EXTERNAL_DROPPED_PARTITION_CLEANUP_TABLES_PER_ROUND, keys.size());
        List<StatsMetaKey> round = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            round.add(keys.get((start + i) % keys.size()));
        }
        externalDroppedPartitionCleanupCursor = cleanupOrderKey(round.get(round.size() - 1));
        return round;
    }

    @VisibleForTesting
    void resetExternalDroppedPartitionCleanupRound() {
        lastExternalDroppedPartitionCleanupMs = 0;
        externalDroppedPartitionCleanupCursor = null;
    }

    private static String cleanupOrderKey(StatsMetaKey key) {
        return key.getCatalogName() + '\0' + key.getDbName() + '\0' + key.getTableName();
    }

    private Set<StatsMetaKey> externalTablesUnderAnalyze() {
        Set<StatsMetaKey> keys = new HashSet<>();
        for (AnalyzeStatus status : analyzeStatusMap.values()) {
            if (!(status instanceof ExternalAnalyzeStatus)) {
                continue;
            }
            if (status.getStatus() != StatsConstants.ScheduleStatus.PENDING
                    && status.getStatus() != StatsConstants.ScheduleStatus.RUNNING) {
                continue;
            }
            try {
                keys.add(new StatsMetaKey(status.getCatalogName(), status.getDbName(), status.getTableName()));
            } catch (MetaNotFoundException e) {
                // ExternalAnalyzeStatus never throws: it holds the names.
            }
        }
        return keys;
    }

    private static final int SKIPPED = -1;
    private static final int FAILED = -2;

    // Returns the number of partitions whose statistics were deleted, SKIPPED when the table was left alone, or
    // FAILED when any DELETE batch failed (the per-table WARN has the details).
    private int clearExternalDroppedPartitionStats(ConnectContext context, StatisticExecutor executor,
                                                   StatsMetaKey key, long graceSeconds) {
        ExternalBasicStatsMeta meta = externalBasicStatsMetaMap.get(key);
        if (meta == null) {
            return SKIPPED;
        }
        // Only FULL columns, and the SAMPLE columns of an incremental FULL collection whose rows cover the table
        // the same way (ColumnStatsMeta#isFullCoverageByRows): those are scaled by the partitions their rows come
        // from, so deleting a dropped partition's rows brings the estimate back to the live table. Any other
        // SAMPLE column's rows are scaled up by the partition count its metadata recorded
        // (StatisticsUtils#estimateColumnStatistics), and only a collection rewrites that metadata: deleting rows
        // here would skew the estimate rather than fix it. Its own collection cleans up dropped partitions. FULL
        // also means the collection covered every partition it asked for, so no resume record can skip a
        // partition deleted here. Columns without metadata are left alone too: the optimizer ignores their rows.
        Set<String> columnSet = new TreeSet<>();
        meta.getColumnStatsMetaMap().forEach((column, columnMeta) -> {
            if (columnMeta.isFullCoverageByRows()) {
                columnSet.add(column);
            }
        });
        if (columnSet.isEmpty()) {
            return SKIPPED;
        }
        List<String> columns = new ArrayList<>(columnSet);
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getTable(context, key.getCatalogName(), key.getDbName(), key.getTableName());
        if (table == null || table.isUnPartitioned()) {
            return SKIPPED;
        }
        List<String> livePartitionNames = ExternalDroppedPartitionStats.listLivePartitionNames(table);
        if (livePartitionNames == null || livePartitionNames.isEmpty()) {
            return SKIPPED;
        }
        List<String> dropped = ExternalDroppedPartitionStats.findDroppedPartitions(context, executor, table,
                livePartitionNames, columns, graceSeconds);
        if (dropped.isEmpty()) {
            return 0;
        }
        ExternalDroppedPartitionStats.DeleteResult result =
                ExternalDroppedPartitionStats.deleteInBatches(context, executor, table, dropped, columns);
        // Refresh rather than invalidate: the old values stay served until the reload lands, as after a
        // collection. Invalidating would make the next query plan with unknown statistics until it reloads.
        GlobalStateMgr.getCurrentState().getStatisticStorage()
                .refreshConnectorTableColumnStatistics(table, columns, false);
        if (result.failedBatches < result.batches) {
            journalCleanedColumns(key, columns);
        }
        if (result.failedBatches > 0) {
            LOG.warn("[ExternalStats] periodic dropped partition stats cleanup partially failed | catalog={} db={} " +
                            "table={} droppedPartitions={} batches={} failedBatches={}",
                    key.getCatalogName(), key.getDbName(), key.getTableName(), dropped.size(), result.batches,
                    result.failedBatches);
            return FAILED;
        } else {
            LOG.info("[ExternalStats] periodic dropped partition stats cleaned up | catalog={} db={} table={} " +
                            "droppedPartitions={} batches={}",
                    key.getCatalogName(), key.getDbName(), key.getTableName(), dropped.size(), result.batches);
        }
        return dropped.size();
    }

    // Nothing journals the deletes themselves, so re-log the table's current metadata: replaying it drops the
    // followers' cached statistics of its column list (#replayRefreshExternalBasicStatsCache). That list is only the
    // last collection's columns, so the cleaned ones are added to it when missing; nothing else changes, the update
    // times included, since they drive re-analyze. Under the commit lock, so a collection committed meanwhile is not
    // overwritten, and metadata removed meanwhile (#removeExternalBasicStatsMeta) is not brought back.
    private void journalCleanedColumns(StatsMetaKey key, List<String> cleanedColumns) {
        updateExternalBasicStatsMeta(key.getCatalogName(), key.getDbName(), key.getTableName(), current -> {
            if (current == null || current.getColumns().containsAll(cleanedColumns)) {
                return current;
            }
            ExternalBasicStatsMeta updated = current.clone();
            Set<String> columns = new LinkedHashSet<>(current.getColumns());
            columns.addAll(cleanedColumns);
            updated.setColumns(new ArrayList<>(columns));
            return updated;
        });
    }

    public void recordDropPartition(long partitionId) {
        dropPartitionIds.add(partitionId);
    }

    public void clearStatisticFromDroppedPartition() {
        clearStaleStatsWhenStarted();
        clearStalePartitionStats();
        dropPartitionStatistics();
    }

    private void dropPartitionStatistics() {
        if (dropPartitionIds.isEmpty()) {
            return;
        }

        ConnectContext statsConnectCtx = StatisticUtils.buildConnectContext();
        try (var scope = statsConnectCtx.bindScope()) {
            statsConnectCtx.setStatisticsConnection(true);
            List<Long> pids =
                    dropPartitionIds.stream().limit(Config.expr_children_limit / 2).collect(Collectors.toList());

            StatisticExecutor executor = new StatisticExecutor();
            if (executor.dropPartitionStatistics(statsConnectCtx, pids)) {
                pids.forEach(dropPartitionIds::remove);
            }
        }
    }

    private void clearStalePartitionStats() {
        // It means FE is restarted, the previous step had cleared the stats.
        if (lastCleanTime == null) {
            lastCleanTime = LocalDateTime.now();
            return;
        }

        //  do the clear task once every 12 hours.
        if (Duration.between(lastCleanTime, LocalDateTime.now()).toSeconds() < Config.clear_stale_stats_interval_sec) {
            return;
        }

        List<Table> tables = Lists.newArrayList();
        LocalDateTime workTime = LocalDateTime.now();
        for (Map.Entry<Long, AnalyzeStatus> entry : analyzeStatusMap.entrySet()) {
            AnalyzeStatus analyzeStatus = entry.getValue();
            LocalDateTime endTime = analyzeStatus.getEndTime();
            // After the last cleanup, if a table has successfully undergone a statistics collection,
            // and the collection completion time is after the last cleanup time,
            // then during the next cleanup process, the stale column statistics would be cleared.
            if (analyzeStatus instanceof NativeAnalyzeStatus
                    && analyzeStatus.getStatus() == StatsConstants.ScheduleStatus.FINISH
                    && Duration.between(endTime, lastCleanTime).toMinutes() < 30) {
                NativeAnalyzeStatus nativeAnalyzeStatus = (NativeAnalyzeStatus) analyzeStatus;
                Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(nativeAnalyzeStatus.getDbId());
                if (db != null && GlobalStateMgr.getCurrentState().getLocalMetastore()
                            .getTable(db.getId(), nativeAnalyzeStatus.getTableId()) != null) {
                    tables.add(GlobalStateMgr.getCurrentState().getLocalMetastore()
                                .getTable(db.getId(), nativeAnalyzeStatus.getTableId()));
                }
            }
        }

        if (tables.isEmpty()) {
            lastCleanTime = workTime;
            return;
        }

        List<Long> tableIds = Lists.newArrayList();
        List<Long> partitionIds = Lists.newArrayList();
        int exprLimit = Config.expr_children_limit / 2;
        for (Table table : tables) {
            List<Long> pids = table.getPartitions().stream().map(Partition::getId).collect(Collectors.toList());
            if (pids.size() > exprLimit) {
                tableIds.clear();
                partitionIds.clear();
                tableIds.add(table.getId());
                partitionIds.addAll(pids);
                break;
            } else if ((tableIds.size() + partitionIds.size() + pids.size()) > exprLimit) {
                break;
            }
            tableIds.add(table.getId());
            partitionIds.addAll(pids);
        }

        // e.g. the tables have no partition (a range partitioned table created without any partition)
        if (tableIds.isEmpty() || partitionIds.isEmpty()) {
            lastCleanTime = workTime;
            return;
        }

        ConnectContext statsConnectCtx = StatisticUtils.buildConnectContext();
        try (var scope = statsConnectCtx.bindScope()) {
            statsConnectCtx.setStatisticsConnection(true);
            StatisticExecutor executor = new StatisticExecutor();
            statsConnectCtx.getSessionVariable().setExprChildrenLimit(partitionIds.size() * 3);
            boolean res = executor.dropTableInvalidPartitionStatistics(statsConnectCtx, tableIds, partitionIds);
            if (!res) {
                LOG.debug("failed to clean stale column statistics before time: {}", lastCleanTime);
            }
            lastCleanTime = LocalDateTime.now();
        }
    }

    private void clearStaleStatsWhenStarted() {
        if (!Config.statistic_check_expire_partition || checkTableIds.isEmpty()) {
            return;
        }

        if (checkTableIds.contains(CHECK_ALL_TABLES)) {
            checkTableIds.clear();
            List<Long> dbIds = GlobalStateMgr.getCurrentState().getLocalMetastore().getDbIds();
            for (Long dbId : dbIds) {
                Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
                if (null == db || StatisticUtils.statisticDatabaseBlackListCheck(db.getFullName())) {
                    continue;
                }

                for (Table table : GlobalStateMgr.getCurrentState().getLocalMetastore().getTables(db.getId())) {
                    if (table == null || !(table.isOlapOrCloudNativeTable() || table.isMaterializedView())) {
                        continue;
                    }
                    checkTableIds.add(new Pair<>(dbId, table.getId()));
                }
            }

        }

        List<Pair<Long, Long>> checkDbTableIds = Lists.newArrayList();
        List<Long> checkPartitionIds = Lists.newArrayList();
        ConnectContext statsConnectCtx = StatisticUtils.buildConnectContext();
        statsConnectCtx.setStatisticsConnection(true);

        int exprLimit = Config.expr_children_limit / 2;
        for (Pair<Long, Long> dbTableId : checkTableIds) {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbTableId.first);
            if (null == db) {
                continue;
            }

            Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), dbTableId.second);
            if (table == null) {
                continue;
            }

            List<Long> pids = table.getPartitions().stream().map(Partition::getId).collect(Collectors.toList());

            // SQL parse will limit expr number, so we need modify it in the session
            // Of course, it's low probability to reach the limit
            if (pids.size() > exprLimit) {
                checkDbTableIds.clear();
                checkPartitionIds.clear();
                checkDbTableIds.add(dbTableId);
                checkPartitionIds.addAll(pids);
                break;
            } else if ((checkDbTableIds.size() + checkPartitionIds.size() + pids.size()) > exprLimit) {
                break;
            }

            checkDbTableIds.add(dbTableId);
            checkPartitionIds.addAll(pids);
        }

        if (checkDbTableIds.isEmpty() || checkPartitionIds.isEmpty()) {
            return;
        }

        try (var scope = statsConnectCtx.bindScope()) {
            StatisticExecutor executor = new StatisticExecutor();
            List<Long> tables = checkDbTableIds.stream().map(p -> p.second).collect(Collectors.toList());

            statsConnectCtx.getSessionVariable().setExprChildrenLimit(checkPartitionIds.size() * 3);
            if (executor.dropTableInvalidPartitionStatistics(statsConnectCtx, tables, checkPartitionIds)) {
                checkDbTableIds.forEach(checkTableIds::remove);
            }
        }
    }

    public void dropBasicStatsMetaAndData(ConnectContext statsConnectCtx, List<Long> tableIds) {
        StatisticExecutor statisticExecutor = new StatisticExecutor();
        try (var guard = statsConnectCtx.bindScope()) {
            if (tableIds == null || tableIds.isEmpty()) {
                return;
            }
            List<Long> distinctTableIds = tableIds.stream().distinct().collect(Collectors.toList());
            List<BasicStatsMeta> metasToRemove = distinctTableIds.stream()
                    .map(basicStatsMetaMap::get)
                    .filter(java.util.Objects::nonNull)
                    .collect(Collectors.toList());
            if (metasToRemove.isEmpty()) {
                return;
            }

            // Both types of tables need to be deleted, because there may have been a switch of
            // collecting statistics types, leaving some discarded statistics data.
            boolean sampleOk = statisticExecutor.dropTableStatistics(statsConnectCtx, distinctTableIds,
                    StatsConstants.AnalyzeType.SAMPLE);
            boolean fullOk = statisticExecutor.dropTableStatistics(statsConnectCtx, distinctTableIds,
                    StatsConstants.AnalyzeType.FULL);
            if (sampleOk && fullOk) {
                GlobalStateMgr.getCurrentState().getEditLog().logRemoveBasicStatsMetaBatch(metasToRemove, wal -> {
                    for (BasicStatsMeta meta : metasToRemove) {
                        basicStatsMetaMap.remove(meta.getTableId());
                    }
                });
            }
        }
    }

    public void dropHistogramStatsMetaAndData(ConnectContext statsConnectCtx, List<Long> tableIds) {
        if (tableIds == null || tableIds.isEmpty()) {
            return;
        }
        List<Long> distinctTableIdsToDelete = tableIds.stream().distinct().collect(Collectors.toList());
        StatisticExecutor statisticExecutor = new StatisticExecutor();
        boolean ok = statisticExecutor.dropHistogramByTableIds(statsConnectCtx, distinctTableIdsToDelete);
        if (!ok) {
            return;
        }

        Set<Long> tableIdSet = new HashSet<>(distinctTableIdsToDelete);
        List<Pair<Long, String>> keysToRemove = new ArrayList<>();
        List<HistogramStatsMeta> metasToRemove = new ArrayList<>();
        for (Map.Entry<Pair<Long, String>, HistogramStatsMeta> entry : histogramStatsMetaMap.entrySet()) {
            if (tableIdSet.contains(entry.getKey().first)) {
                keysToRemove.add(entry.getKey());
                metasToRemove.add(entry.getValue());
            }
        }
        if (metasToRemove.isEmpty()) {
            return;
        }
        GlobalStateMgr.getCurrentState().getEditLog().logRemoveHistogramStatsMetaBatch(metasToRemove, wal -> {
            for (Pair<Long, String> key : keysToRemove) {
                histogramStatsMetaMap.remove(key);
            }
        });
    }

    public void dropMultiColumnStatsMetaAndData(ConnectContext statsConnectCtx, List<Long> tableIds) {
        if (tableIds == null || tableIds.isEmpty()) {
            return;
        }
        List<Long> distinctTableIdsToDelete = tableIds.stream().distinct().collect(Collectors.toList());
        StatisticExecutor statisticExecutor = new StatisticExecutor();
        boolean ok = statisticExecutor.dropTableMultiColumnStatistics(statsConnectCtx, distinctTableIdsToDelete);
        if (!ok) {
            return;
        }

        Set<Long> tableIdSet = new HashSet<>(distinctTableIdsToDelete);
        List<MultiColumnStatsKey> keysToRemove = new ArrayList<>();
        List<MultiColumnStatsMeta> metasToRemove = new ArrayList<>();
        for (Map.Entry<MultiColumnStatsKey, MultiColumnStatsMeta> entry : multiColumnStatsMetaMap.entrySet()) {
            MultiColumnStatsKey key = entry.getKey();
            if (tableIdSet.contains(key.tableId)) {
                keysToRemove.add(key);
                metasToRemove.add(entry.getValue());
            }
        }
        if (metasToRemove.isEmpty()) {
            return;
        }
        GlobalStateMgr.getCurrentState().getEditLog().logRemoveMultiColumnStatsMetaBatch(metasToRemove, wal -> {
            for (MultiColumnStatsKey key : keysToRemove) {
                multiColumnStatsMetaMap.remove(key);
            }
        });
    }

    public void dropExternalBasicStatsMetaAndData(String catalogName, String dbName, String tableName) {
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().dropExternalBasicStatsData(catalogName, dbName, tableName);
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().removeExternalBasicStatsMeta(catalogName, dbName, tableName);
    }

    public void dropExternalHistogramStatsMetaAndData(String catalogName, String dbName, String tableName) {
        List<String> columns = Lists.newArrayList();
        StatsMetaKey tableKey = new StatsMetaKey(catalogName, dbName, tableName);
        for (StatsMetaColumnKey histogramKey : externalHistogramStatsMetaMap.keySet()) {
            if (histogramKey.getTableKey().equals(tableKey)) {
                columns.add(histogramKey.getColumnName());
            }
        }

        dropExternalHistogramStatsMetaAndData(catalogName, dbName, tableName, columns);
    }

    public void dropExternalHistogramStatsMetaAndData(String catalogName, String dbName, String tableName,
                                                      List<String> columns) {
        StatisticExecutor statisticExecutor = new StatisticExecutor();
        statisticExecutor.dropExternalHistogram(StatisticUtils.buildConnectContext(), catalogName, dbName, tableName,
                columns);

        removeExternalHistogramStatsMeta(catalogName, dbName, tableName, columns);
    }

    public void dropExternalHistogramStatsMetaAndData(ConnectContext statsConnectCtx,
                                                      TableName tableName, Table table,
                                                      List<String> columns) {
        StatisticExecutor statisticExecutor = new StatisticExecutor();
        statisticExecutor.dropExternalHistogram(statsConnectCtx, table.getUUID(), columns);

        removeExternalHistogramStatsMeta(tableName.getCatalog(), tableName.getDb(), tableName.getTbl(), columns);
    }

    public void registerConnection(long analyzeID, ConnectContext ctx) {
        connectionMap.put(analyzeID, ctx);
    }

    public void unregisterConnection(long analyzeID, boolean killExecutor) {
        ConnectContext context = connectionMap.remove(analyzeID);
        cancelledAnalyzeIds.remove(analyzeID);
        if (killExecutor) {
            if (context != null) {
                context.kill(false, "kill analyze unregisterConnection");
            } else {
                throw new SemanticException("There is no running task with analyzeId " + analyzeID);
            }
        }
    }

    public void killConnection(long analyzeID) {
        ConnectContext context = connectionMap.get(analyzeID);
        if (context == null) {
            throw new SemanticException("There is no running task with analyzeId " + analyzeID);
        }
        cancelledAnalyzeIds.add(analyzeID);
        context.kill(false, USER_CANCEL_MESSAGE);
    }

    public boolean isAnalyzeCancelled(long analyzeID) {
        return cancelledAnalyzeIds.contains(analyzeID);
    }

    public void killAllPendingTasks() {
        if (ANALYZE_TASK_THREAD_POOL instanceof ThreadPoolExecutor executor) {
            BlockingQueue<Runnable> queue = executor.getQueue();
            List<Runnable> tasksToRemove = new ArrayList<>();

            for (Runnable task : queue) {
                if (task instanceof CancelableAnalyzeTask cancellableTask) {
                    cancellableTask.cancel();
                    tasksToRemove.add(task);
                }
            }

            queue.removeAll(tasksToRemove);
            LOG.info("Cancelled {} CancelableAnalyzeTask from queue", tasksToRemove.size());
        }
    }

    public ExecutorService getAnalyzeTaskThreadPool() {
        return ANALYZE_TASK_THREAD_POOL;
    }

    public void updateLoadRows(TransactionState transactionState) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(transactionState.getDbId());
        if (null == db || StatisticUtils.statisticDatabaseBlackListCheck(db.getFullName())) {
            return;
        }
        TxnCommitAttachment attachment = transactionState.getTxnCommitAttachment();
        if (attachment instanceof RLTaskTxnCommitAttachment) {
            if (!transactionState.getTableIdList().isEmpty()) {
                long tableId = transactionState.getTableIdList().get(0);
                long loadedRows = ((RLTaskTxnCommitAttachment) attachment).getLoadedRows();
                updateBasicStatsMeta(db.getId(), tableId, loadedRows);
            }
        } else if (attachment instanceof ManualLoadTxnCommitAttachment) {
            if (!transactionState.getTableIdList().isEmpty()) {
                long tableId = transactionState.getTableIdList().get(0);
                long loadedRows = ((ManualLoadTxnCommitAttachment) attachment).getLoadedRows();
                updateBasicStatsMeta(db.getId(), tableId, loadedRows);
            }
        } else if (attachment instanceof LoadJobFinalOperation) {
            LoadJobFinalOperation loadJobFinalOperation = (LoadJobFinalOperation) attachment;
            loadJobFinalOperation.getLoadingStatus().travelTableCounters(
                    kv -> updateBasicStatsMeta(db.getId(), kv.getKey(), kv.getValue().get(TableMetricsEntity.TABLE_LOAD_ROWS))
            );
        } else if (attachment instanceof InsertTxnCommitAttachment) {
            if (!transactionState.getTableIdList().isEmpty()) {
                long tableId = transactionState.getTableIdList().get(0);
                long loadRows = ((InsertTxnCommitAttachment) attachment).getLoadedRows();
                if (loadRows == 0 && transactionState.getSourceType() == TransactionState.LoadJobSourceType.DELETE) {
                    // A push-delete job doesn't report how many rows it removed. Treat the whole table as changed
                    // for the health check, but don't add it to the total row count used by the optimizer.
                    OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                                .getTable(db.getId(), tableId);
                    BasicStatsMeta basicStatsMeta = getTableBasicStatsMeta(tableId);
                    if (table != null && basicStatsMeta != null) {
                        basicStatsMeta.increaseChangedRows(table.getRowCount());
                    }
                } else {
                    updateBasicStatsMeta(db.getId(), tableId, loadRows);
                }
            }
        }
    }




    public void save(ImageWriter imageWriter) throws IOException, SRMetaBlockException {
        List<AnalyzeStatus> analyzeStatuses = getAnalyzeStatusMap().values().stream()
                .distinct().collect(Collectors.toList());

        int numJson = 1 + analyzeJobMap.size()
                + 1 + analyzeStatuses.size()
                + 1 + basicStatsMetaMap.size()
                + 1 + histogramStatsMetaMap.size()
                + 1 + externalBasicStatsMetaMap.size()
                + 1 + externalHistogramStatsMetaMap.size()
                + 1 + multiColumnStatsMetaMap.size();

        SRMetaBlockWriter writer = imageWriter.getBlockWriter(SRMetaBlockID.ANALYZE_MGR, numJson);

        writer.writeInt(analyzeJobMap.size());
        for (AnalyzeJob analyzeJob : analyzeJobMap.values()) {
            writer.writeJson(analyzeJob);
        }

        writer.writeInt(analyzeStatuses.size());
        for (AnalyzeStatus analyzeStatus : analyzeStatuses) {
            writer.writeJson(analyzeStatus);
        }

        writer.writeInt(basicStatsMetaMap.size());
        for (BasicStatsMeta basicStatsMeta : basicStatsMetaMap.values()) {
            writer.writeJson(basicStatsMeta);
        }

        writer.writeInt(histogramStatsMetaMap.size());
        for (HistogramStatsMeta histogramStatsMeta : histogramStatsMetaMap.values()) {
            writer.writeJson(histogramStatsMeta);
        }

        writer.writeInt(externalBasicStatsMetaMap.size());
        for (ExternalBasicStatsMeta basicStatsMeta : externalBasicStatsMetaMap.values()) {
            writer.writeJson(basicStatsMeta);
        }

        writer.writeInt(externalHistogramStatsMetaMap.size());
        for (ExternalHistogramStatsMeta histogramStatsMeta : externalHistogramStatsMetaMap.values()) {
            writer.writeJson(histogramStatsMeta);
        }


        writer.writeInt(multiColumnStatsMetaMap.size());
        for (MultiColumnStatsMeta multiColumnStatsMeta : multiColumnStatsMetaMap.values()) {
            writer.writeJson(multiColumnStatsMeta);
        }

        writer.close();
    }

    public void load(SRMetaBlockReader reader) throws IOException, SRMetaBlockException, SRMetaBlockEOFException {
        reader.readCollection(AnalyzeJob.class, this::replayAddAnalyzeJob);

        reader.readCollection(AnalyzeStatus.class, this::replayAddAnalyzeStatus);

        reader.readCollection(BasicStatsMeta.class, this::replayAddBasicStatsMeta);

        reader.readCollection(HistogramStatsMeta.class, this::replayAddHistogramStatsMeta);

        reader.readCollection(ExternalBasicStatsMeta.class, this::replayAddExternalBasicStatsMeta);

        reader.readCollection(ExternalHistogramStatsMeta.class, this::replayAddExternalHistogramStatsMeta);

        reader.readCollection(MultiColumnStatsMeta.class, this::replayAddMultiColumnStatsMeta);
    }

    private void updateBasicStatsMeta(long dbId, long tableId, long loadedRows) {
        BasicStatsMeta basicStatsMeta =
                GlobalStateMgr.getCurrentState().getAnalyzeMgr().getTableBasicStatsMeta(tableId);
        if (basicStatsMeta == null) {
            // first load without analyze op, we need fill a meta with loaded rows for cardinality estimation
            BasicStatsMeta meta = new BasicStatsMeta(dbId, tableId, Lists.newArrayList(),
                    StatsConstants.AnalyzeType.SAMPLE, LocalDateTime.now(),
                    StatsConstants.buildInitStatsProp(), loadedRows);
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().getBasicStatsMetaMap().put(tableId, meta);
        } else {
            basicStatsMeta.increaseDeltaRows(loadedRows);
        }
    }

    private static class SerializeData {
        @SerializedName("analyzeJobs")
        public List<NativeAnalyzeJob> jobs;

        @SerializedName("analyzeStatus")
        public List<NativeAnalyzeStatus> nativeStatus;

        @SerializedName("basicStatsMeta")
        public List<BasicStatsMeta> basicStatsMeta;

        @SerializedName("histogramStatsMeta")
        public List<HistogramStatsMeta> histogramStatsMeta;

        @SerializedName("multiColumnStatsMeta")
        public List<MultiColumnStatsMeta> multiColumnStatsMeta;
    }

    public static class StatsMetaKey {
        private final String catalogName;
        private final String dbName;
        private final String tableName;

        public StatsMetaKey(String catalogName, String dbName, String tableName) {
            this.catalogName = catalogName;
            this.dbName = dbName;
            this.tableName = tableName;
        }

        public String getCatalogName() {
            return catalogName;
        }

        public String getDbName() {
            return dbName;
        }

        public String getTableName() {
            return tableName;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof StatsMetaKey)) {
                return false;
            }
            StatsMetaKey that = (StatsMetaKey) o;
            return Objects.equal(catalogName, that.catalogName) &&
                    Objects.equal(dbName, that.dbName) &&
                    Objects.equal(tableName, that.tableName);
        }

        @Override
        public int hashCode() {
            return Objects.hashCode(catalogName, dbName, tableName);
        }
    }

    public static class StatsMetaColumnKey {
        private final StatsMetaKey tableKey;
        private final String columnName;
        public StatsMetaColumnKey(String catalogName, String dbName, String tableName, String columnName) {
            this.tableKey = new StatsMetaKey(catalogName, dbName, tableName);
            this.columnName = columnName;
        }

        public StatsMetaKey getTableKey() {
            return tableKey;
        }

        public String getColumnName() {
            return columnName;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof StatsMetaColumnKey)) {
                return false;
            }
            StatsMetaColumnKey that = (StatsMetaColumnKey) o;
            return Objects.equal(tableKey, that.tableKey) &&
                    Objects.equal(columnName, that.columnName);
        }

        @Override
        public int hashCode() {
            return Objects.hashCode(tableKey, columnName);
        }
    }

    public static class MultiColumnStatsKey {
        private final long tableId;
        private final Set<Integer> columnIds;
        private final List<StatisticsType> statisticsTypes;

        public MultiColumnStatsKey(long tableId, Set<Integer> columnIds, List<StatisticsType> statisticsTypes) {
            this.tableId = tableId;
            this.columnIds = columnIds;
            this.statisticsTypes = statisticsTypes;
        }

        public long getTableId() {
            return tableId;
        }

        public Set<Integer> getColumnIds() {
            return columnIds;
        }

        public List<StatisticsType> getStatisticsTypes() {
            return statisticsTypes;
        }

        @Override
        public boolean equals(Object o) {
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            MultiColumnStatsKey that = (MultiColumnStatsKey) o;
            return tableId == that.tableId && java.util.Objects.equals(columnIds, that.columnIds) &&
                    java.util.Objects.equals(statisticsTypes, that.statisticsTypes);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hash(tableId, columnIds, statisticsTypes);
        }
    }

    public void save(ImageWriterV3 imageWriter) throws IOException {
        List<AnalyzeStatus> analyzeStatuses = getAnalyzeStatusMap().values().stream().distinct().collect(Collectors.toList());
        try (SectionWriter writer = imageWriter.beginSection(SectionId.ANALYZE_JOB)) {
            writer.writeManager(AnalyzeMgrPB.getDefaultInstance());
            for (AnalyzeJob entry : analyzeJobMap.values()) {
                writer.writeEntry(entry.toProto());
            }
        }
        try (SectionWriter writer = imageWriter.beginSection(SectionId.ANALYZE_STATUS)) {
            for (AnalyzeStatus entry : analyzeStatuses) {
                writer.writeEntry(entry.toProto());
            }
        }
        try (SectionWriter writer = imageWriter.beginSection(SectionId.ANALYZE_BASIC_STATS)) {
            for (BasicStatsMeta entry : basicStatsMetaMap.values()) {
                writer.writeEntry(entry.toProto());
            }
        }
        try (SectionWriter writer = imageWriter.beginSection(SectionId.ANALYZE_HISTOGRAM_STATS)) {
            for (HistogramStatsMeta entry : histogramStatsMetaMap.values()) {
                writer.writeEntry(entry.toProto());
            }
        }
        try (SectionWriter writer = imageWriter.beginSection(SectionId.ANALYZE_EXTERNAL_BASIC_STATS)) {
            for (ExternalBasicStatsMeta entry : externalBasicStatsMetaMap.values()) {
                writer.writeEntry(entry.toProto());
            }
        }
        try (SectionWriter writer = imageWriter.beginSection(SectionId.ANALYZE_EXTERNAL_HISTOGRAM_STATS)) {
            for (ExternalHistogramStatsMeta entry : externalHistogramStatsMetaMap.values()) {
                writer.writeEntry(entry.toProto());
            }
        }
        try (SectionWriter writer = imageWriter.beginSection(SectionId.ANALYZE_MULTI_COLUMN_STATS)) {
            for (MultiColumnStatsMeta entry : multiColumnStatsMetaMap.values()) {
                writer.writeEntry(entry.toProto());
            }
        }
    }

    public List<Pair<SectionId, SectionLoader>> getImageV3Loaders() {
        return List.of(
                Pair.create(SectionId.ANALYZE_JOB, this::loadAnalyzeJobSection),
                Pair.create(SectionId.ANALYZE_STATUS, this::loadAnalyzeStatusSection),
                Pair.create(SectionId.ANALYZE_BASIC_STATS, this::loadBasicStatsMetaSection),
                Pair.create(SectionId.ANALYZE_HISTOGRAM_STATS, this::loadHistogramStatsMetaSection),
                Pair.create(SectionId.ANALYZE_EXTERNAL_BASIC_STATS, this::loadExternalBasicStatsMetaSection),
                Pair.create(SectionId.ANALYZE_EXTERNAL_HISTOGRAM_STATS, this::loadExternalHistogramStatsMetaSection),
                Pair.create(SectionId.ANALYZE_MULTI_COLUMN_STATS, this::loadMultiColumnStatsMetaSection));
    }

    private void loadAnalyzeJobSection(SectionReader reader) throws IOException {
        reader.readManager(AnalyzeMgrPB.parser());
        try {
            reader.readEntries(AnalyzeJobPB.parser(), pb -> {
                AnalyzeJob job = AnalyzeJob.fromProto(pb);
                var core = pb.getCore();
                Preconditions.checkArgument(core.hasType() && core.hasScheduleType(),
                        "incomplete analyze job %s", core.getId());
                if (job.getAnalyzeType() != null && job.getScheduleType() != null) {
                    replayAddAnalyzeJob(job);
                }
            });
        } catch (IllegalArgumentException | IllegalStateException | NullPointerException e) {
            throw new ImageFormatException("invalid " + reader.id().getName() + " entry", e);
        }
    }

    private void loadAnalyzeStatusSection(SectionReader reader) throws IOException {
        try {
            reader.readEntries(AnalyzeStatusPB.parser(), pb -> {
                AnalyzeStatus status = AnalyzeStatus.fromProto(pb);
                var core = pb.getCore();
                Preconditions.checkArgument(core.hasType() && core.hasScheduleType() && core.hasStatus(),
                        "incomplete analyze status %s", core.getId());
                if (status.getStatus() != null && status.getType() != null && status.getScheduleType() != null) {
                    replayAddAnalyzeStatus(status);
                }
            });
        } catch (IllegalArgumentException | IllegalStateException | NullPointerException e) {
            throw new ImageFormatException("invalid " + reader.id().getName() + " entry", e);
        }
    }

    private void loadBasicStatsMetaSection(SectionReader reader) throws IOException {
        try {
            reader.readEntries(BasicStatsMetaPB.parser(), pb -> {
                Preconditions.checkArgument(pb.hasType() && pb.hasUpdateTime(),
                        "missing statistics type or update time in %s", reader.id().getName());
                BasicStatsMeta meta = BasicStatsMeta.fromProto(pb);
                if (meta.getType() != null) {
                    replayAddBasicStatsMeta(meta);
                }
            });
        } catch (IllegalArgumentException | IllegalStateException | NullPointerException e) {
            throw new ImageFormatException("invalid " + reader.id().getName() + " entry", e);
        }
    }

    private void loadHistogramStatsMetaSection(SectionReader reader) throws IOException {
        try {
            reader.readEntries(HistogramStatsMetaPB.parser(), pb -> {
                Preconditions.checkArgument(pb.hasType() && pb.hasUpdateTime(),
                        "missing statistics type or update time in %s", reader.id().getName());
                HistogramStatsMeta meta = HistogramStatsMeta.fromProto(pb);
                if (meta.getType() != null) {
                    replayAddHistogramStatsMeta(meta);
                }
            });
        } catch (IllegalArgumentException | IllegalStateException | NullPointerException e) {
            throw new ImageFormatException("invalid " + reader.id().getName() + " entry", e);
        }
    }

    private void loadExternalBasicStatsMetaSection(SectionReader reader) throws IOException {
        try {
            reader.readEntries(ExternalBasicStatsMetaPB.parser(), pb -> {
                Preconditions.checkArgument(pb.hasType() && pb.hasUpdateTime(),
                        "missing statistics type or update time in %s", reader.id().getName());
                ExternalBasicStatsMeta meta = ExternalBasicStatsMeta.fromProto(pb);
                if (meta.getType() != null) {
                    replayAddExternalBasicStatsMeta(meta);
                }
            });
        } catch (IllegalArgumentException | IllegalStateException | NullPointerException e) {
            throw new ImageFormatException("invalid " + reader.id().getName() + " entry", e);
        }
    }

    private void loadExternalHistogramStatsMetaSection(SectionReader reader) throws IOException {
        try {
            reader.readEntries(ExternalHistogramStatsMetaPB.parser(), pb -> {
                Preconditions.checkArgument(pb.hasType() && pb.hasUpdateTime(),
                        "missing statistics type or update time in %s", reader.id().getName());
                ExternalHistogramStatsMeta meta = ExternalHistogramStatsMeta.fromProto(pb);
                if (meta.getType() != null) {
                    replayAddExternalHistogramStatsMeta(meta);
                }
            });
        } catch (IllegalArgumentException | IllegalStateException | NullPointerException e) {
            throw new ImageFormatException("invalid " + reader.id().getName() + " entry", e);
        }
    }

    private void loadMultiColumnStatsMetaSection(SectionReader reader) throws IOException {
        try {
            reader.readEntries(MultiColumnStatsMetaPB.parser(), pb -> {
                Preconditions.checkArgument(pb.hasAnalyzeType() && pb.hasUpdateTime(),
                        "missing statistics type or update time in %s", reader.id().getName());
                MultiColumnStatsMeta meta = MultiColumnStatsMeta.fromProto(pb);
                if (meta.getAnalyzeType() != null) {
                    replayAddMultiColumnStatsMeta(meta);
                }
            });
        } catch (IllegalArgumentException | IllegalStateException | NullPointerException e) {
            throw new ImageFormatException("invalid " + reader.id().getName() + " entry", e);
        }
    }
}
