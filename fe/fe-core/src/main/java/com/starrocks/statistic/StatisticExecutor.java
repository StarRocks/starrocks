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
import com.google.common.base.Stopwatch;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.JsonArray;
import com.google.gson.JsonParser;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.Status;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.RemoteFilesSampleStrategy;
import com.starrocks.connector.statistics.StatisticsUtils;
import com.starrocks.metric.LongCounterMetric;
import com.starrocks.metric.MetricRepo;
import com.starrocks.planner.ScanNode;
import com.starrocks.qe.AuditInternalLog;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.rule.transformation.RewriteToVectorPlanRule;
import com.starrocks.sql.optimizer.rule.tree.prunesubfield.SubfieldAccessPathNormalizer;
import com.starrocks.sql.optimizer.statistics.CacheDictManager;
import com.starrocks.sql.optimizer.statistics.IRelaxDictManager;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.THdfsFileFormat;
import com.starrocks.thrift.THdfsScanRange;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.type.JsonType;
import com.starrocks.type.Type;
import io.netty.buffer.Unpooled;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections4.ListUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.TCompactProtocol;
import org.jetbrains.annotations.NotNull;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.stream.Collectors;

public class StatisticExecutor {
    private static final Logger LOG = LogManager.getLogger(StatisticExecutor.class);
    private static final Set<THdfsFileFormat> SUPPORTED_FORMAT = ImmutableSet.of(THdfsFileFormat.PARQUET);

    private static final Predicate<THdfsScanRange> FORMAT_CHECKER = x -> x.isSetFile_format() &&
            SUPPORTED_FORMAT.contains(x.getFile_format());

    // How long a backend that could not serialize the current external-statistics result shape is taken at
    // its word before the shape is offered again. Long enough that a rolling upgrade does not pay for the
    // rejected query on every statistics load, short enough that the better shape comes back on its own
    // once the upgrade finishes - nothing else would ever turn it back on.
    private static final long EXTERNAL_QUERY_SHAPE_REPROBE_MS = 5 * 60 * 1000L;
    // The external-statistics result shapes, best first. The last one is what every backend can serialize,
    // so it is never skipped; each of the others remembers when a backend last rejected it.
    private static final List<Integer> EXTERNAL_QUERY_SHAPES = ImmutableList.of(
            StatsConstants.STATISTIC_EXTERNAL_QUERY_V4_VERSION,
            StatsConstants.STATISTIC_EXTERNAL_QUERY_V3_VERSION,
            StatsConstants.STATISTIC_EXTERNAL_QUERY_V2_VERSION);
    private static final Map<Integer, AtomicLong> EXTERNAL_QUERY_SHAPE_UNSUPPORTED_AT = ImmutableMap.of(
            StatsConstants.STATISTIC_EXTERNAL_QUERY_V4_VERSION, new AtomicLong(0),
            StatsConstants.STATISTIC_EXTERNAL_QUERY_V3_VERSION, new AtomicLong(0));

    public List<TStatisticData> queryStatisticSync(ConnectContext context, String tableUUID, Table table,
                                                   List<String> columnNames) {
        if (table == null) {
            // Statistical information query is an unlocked operation,
            // so it is possible for the table to be deleted while the code is running
            return Collections.emptyList();
        }
        List<Type> columnTypes = Lists.newArrayList();
        for (String colName : columnNames) {
            columnTypes.add(StatisticUtils.getQueryStatisticsColumnType(table, colName));
        }

        // The richer result shapes need a backend that knows how to serialize them. During a rolling
        // upgrade the frontend can be ahead of some backend, and asking one of those for a shape it does
        // not know returns nothing - which would read as "this table has no statistics" and send the
        // optimizer back to connector metadata for the whole table, for as long as the upgrade takes. So
        // ask for the best shape, and if a backend says it cannot, ask again for the next one: the extra
        // numbers sharpen the estimate, they are not what makes one possible.
        for (int i = 0; ; i++) {
            int version = EXTERNAL_QUERY_SHAPES.get(i);
            boolean last = i == EXTERNAL_QUERY_SHAPES.size() - 1;
            if (!last && !externalQueryShapeWorthTrying(version)) {
                continue;
            }
            String sql = StatisticSQLBuilder.buildQueryExternalFullStatisticsSQL(tableUUID, columnNames,
                    columnTypes, version);
            if (last) {
                return restoreExternalColumnNames(executeStatisticDQL(context, sql), columnNames);
            }
            try {
                return restoreExternalColumnNames(executeStatisticDQL(context, sql), columnNames);
            } catch (UnsupportedStatisticsVersionException e) {
                if (EXTERNAL_QUERY_SHAPE_UNSUPPORTED_AT.get(version).getAndSet(System.currentTimeMillis()) == 0) {
                    LOG.warn("A backend cannot serialize external statistics result version {}, falling back to " +
                            "the previous shape. Expected while backends are still being upgraded; statistics " +
                            "stay usable, only the estimates built on the newer numbers are skipped.", version, e);
                }
            }
        }
    }

    private static List<TStatisticData> restoreExternalColumnNames(List<TStatisticData> rows,
                                                                  List<String> columnNames) {
        StatisticUtils.restoreExternalColumnNames(rows, columnNames);
        return rows;
    }

    @VisibleForTesting
    static void resetExternalQueryShapeProbe() {
        EXTERNAL_QUERY_SHAPE_UNSUPPORTED_AT.values().forEach(rejectedAt -> rejectedAt.set(0));
    }

    // False only for a while after a backend rejected the shape, so the better one is retried on its own
    // once every backend has been upgraded.
    private static boolean externalQueryShapeWorthTrying(int version) {
        AtomicLong unsupportedAt = EXTERNAL_QUERY_SHAPE_UNSUPPORTED_AT.get(version);
        long rejectedAt = unsupportedAt.get();
        if (rejectedAt == 0) {
            return true;
        }
        if (System.currentTimeMillis() - rejectedAt < EXTERNAL_QUERY_SHAPE_REPROBE_MS) {
            return false;
        }
        unsupportedAt.compareAndSet(rejectedAt, 0);
        return true;
    }

    /**
     * The backend returned a result whose shape this frontend did not ask for and cannot read - in
     * practice, a backend older than the query version the statement named, which fills nothing in and
     * leaves the version unset. Distinguishable from a table that simply has no statistics: that returns
     * no result batch at all rather than an unreadable one.
     */
    static class UnsupportedStatisticsVersionException extends StarRocksPlannerException {
        UnsupportedStatisticsVersionException(int version) {
            super("Unknown statistics type " + version, ErrorType.INTERNAL_ERROR);
        }
    }

    public List<TStatisticData> queryStatisticSync(ConnectContext context, Long dbId, Long tableId,
                                                   List<String> columnNames) {
        BasicStatsMeta meta = GlobalStateMgr.getCurrentState().getAnalyzeMgr().getTableBasicStatsMeta(tableId);
        // TODO: remove this hack
        Table table = lookupTable(dbId, tableId);
        if (table == null) {
            // Statistical information query is an unlocked operation,
            // so it is possible for the table to be deleted while the code is running
            return Collections.emptyList();
        }

        Map<String, ColumnStatsMeta> analyzedColumns = meta != null ? meta.getAnalyzedColumns() : Maps.newHashMap();
        List<ColumnStatsMeta> columnStatsMetaList = Lists.newArrayList();
        for (String name : columnNames) {
            if (isSyntheticVectorColumn(table, name)) {
                continue;
            }
            if (meta == null || !analyzedColumns.containsKey(name)) {
                columnStatsMetaList.add(
                        new ColumnStatsMeta(name, StatsConstants.AnalyzeType.SAMPLE, LocalDateTime.MIN));
            } else {
                columnStatsMetaList.add(analyzedColumns.get(name));
            }
        }

        return queryColumnStats(context, dbId, tableId, columnStatsMetaList, table);
    }

    /**
     * Whether {@code name} is the synthetic distance column the vector ANN rewrite (RewriteToVectorPlanRule) appends to
     * a vector scan's output. The vector index produces it at runtime and storage never holds it, so a statistics
     * query naming it fails analysis with "Unknown column" and takes the rest of its batch down with it; the caller
     * defaults it to ColumnStatistic.unknown() instead.
     *
     * <p>The name alone does not decide it: {@code __vector_} is not a reserved prefix, so a real column, or a STRUCT
     * subfield path such as {@code __vector_payload.city}, may carry it and resolves to a type. Any other name the
     * table cannot resolve, such as a column just dropped while the statistics cache still names it, keeps failing
     * loudly rather than silently returning partial statistics.
     */
    @VisibleForTesting
    static boolean isSyntheticVectorColumn(Table table, String name) {
        return name.startsWith(RewriteToVectorPlanRule.SYNTHETIC_DISTANCE_COLUMN_PREFIX)
                && StatisticUtils.resolveQueryStatisticsColumnType(table, name) == null;
    }

    public List<TStatisticData> queryMultiColumnCombinedStats(ConnectContext context, List<Long> tableIds) {
        List<Long> queryTableIds = tableIds.stream()
                .map(tableId -> lookupTable(null, tableId))
                .filter(Objects::nonNull)
                .map(Table::getId)
                .collect(Collectors.toList());

        if (queryTableIds.isEmpty()) {
            return Collections.emptyList();
        }

        String sql = StatisticSQLBuilder.buildMultiColumnCombinedStatisticsSQL(queryTableIds);
        return executeStatisticDQL(context, sql);
    }

    private static Table lookupTable(Long dbId, Long tableId) {
        Table table = null;
        if (dbId == null) {
            List<Long> dbIds = GlobalStateMgr.getCurrentState().getLocalMetastore().getDbIds();
            for (Long id : dbIds) {
                Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(id);
                if (db == null) {
                    continue;
                }
                table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
                if (table == null) {
                    continue;
                }
                break;
            }
        } else {
            Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getId(), tableId);
        }
        return table;
    }

    private @NotNull List<TStatisticData> queryColumnStats(ConnectContext context, Long dbId, Long tableId,
                                                           List<ColumnStatsMeta> columnStatsMetaList,
                                                           Table table) {
        List<ColumnStatsMeta> columnWithFullStats =
                columnStatsMetaList.stream()
                        .filter(x -> x.getType() == StatsConstants.AnalyzeType.FULL)
                        .collect(Collectors.toList());
        List<ColumnStatsMeta> columnWithSampleStats =
                columnStatsMetaList.stream()
                        .filter(x -> x.getType() == StatsConstants.AnalyzeType.SAMPLE)
                        .collect(Collectors.toList());

        List<Long> partitionIds = null;
        if (table instanceof OlapTable olapTable) {
            Collection<Partition> partitions = olapTable.getPartitions();
            if (partitions.size() <= Config.statistic_load_max_partition_filter_num) {
                partitionIds = partitions.stream()
                        .map(Partition::getId)
                        .collect(Collectors.toList());
            }
        }

        List<TStatisticData> columnStats = Lists.newArrayList();
        if (CollectionUtils.isNotEmpty(columnWithFullStats)) {
            List<String> columnNamesForStats = columnWithFullStats.stream().map(ColumnStatsMeta::getColumnName)
                    .collect(Collectors.toList());
            List<Type> columnTypesForStats = columnWithFullStats.stream()
                            .map(x -> StatisticUtils.getQueryStatisticsColumnType(table, x.getColumnName()))
                            .collect(Collectors.toList());

            String statsSql = StatisticSQLBuilder.buildQueryFullStatisticsSQL(tableId, columnNamesForStats, 
                    columnTypesForStats, partitionIds);
            List<TStatisticData> tStatisticData = executeStatisticDQL(context, statsSql);
            columnStats.addAll(tStatisticData);
        }
        if (CollectionUtils.isNotEmpty(columnWithSampleStats)) {
            List<String> columnNamesForStats = columnWithSampleStats.stream().map(ColumnStatsMeta::getColumnName)
                    .collect(Collectors.toList());
            if (Config.statistic_use_meta_statistics) {
                List<Type> columnTypesForStats = columnWithSampleStats.stream()
                        .map(x -> StatisticUtils.getQueryStatisticsColumnType(table, x.getColumnName()))
                        .collect(Collectors.toList());
                String statsSql = StatisticSQLBuilder.buildQueryFullStatisticsSQL(
                        tableId, columnNamesForStats, columnTypesForStats, partitionIds);
                List<TStatisticData> tStatisticData = executeStatisticDQL(context, statsSql);
                columnStats.addAll(tStatisticData);
            } else {
                String statsSql = StatisticSQLBuilder.buildQuerySampleStatisticsSQL(dbId, tableId, columnNamesForStats);
                List<TStatisticData> tStatisticData = executeStatisticDQL(context, statsSql);
                columnStats.addAll(tStatisticData);
            }
        }
        return columnStats;
    }

    public void dropTableStatistics(ConnectContext statsConnectCtx, Long tableIds,
                                    StatsConstants.AnalyzeType analyzeType) {
        String sql = StatisticSQLBuilder.buildDropStatisticsSQL(tableIds, analyzeType);
        LOG.debug("Expire statistic SQL: {}", sql);

        boolean result = executeDML(statsConnectCtx, sql);
        if (!result) {
            LOG.warn("Execute statistic table expire fail.");
        }
    }

    public boolean dropTableStatistics(ConnectContext statsConnectCtx, List<Long> tableIds,
                                       StatsConstants.AnalyzeType analyzeType) {
        if (tableIds == null || tableIds.isEmpty()) {
            return true;
        }
        String sql = StatisticSQLBuilder.buildDropStatisticsSQL(tableIds, analyzeType);
        LOG.debug("Expire statistic SQL: {}", sql);
        return executeDML(statsConnectCtx, sql);
    }

    public void dropTableMultiColumnStatistics(ConnectContext statsConnectCtx, Long tableIds) {
        String sql = StatisticSQLBuilder.buildDropMultipleStatisticsSQL(tableIds);
        LOG.debug("Expire statistic SQL: {}", sql);

        boolean result = executeDML(statsConnectCtx, sql);
        if (!result) {
            LOG.warn("Execute statistic table expire fail.");
        }
    }

    public boolean dropTableMultiColumnStatistics(ConnectContext statsConnectCtx, List<Long> tableIds) {
        if (tableIds == null || tableIds.isEmpty()) {
            return true;
        }
        String sql = StatisticSQLBuilder.buildDropMultipleStatisticsSQL(tableIds);
        LOG.debug("Expire statistic SQL: {}", sql);
        return executeDML(statsConnectCtx, sql);
    }

    public boolean dropHistogramByTableIds(ConnectContext statsConnectCtx, List<Long> tableIds) {
        if (tableIds == null || tableIds.isEmpty()) {
            return true;
        }
        String sql = StatisticSQLBuilder.buildDropHistogramSQL(tableIds);
        LOG.debug("Expire histogram statistic SQL: {}", sql);
        return executeDML(statsConnectCtx, sql);
    }

    public void dropExternalTableStatistics(ConnectContext statsConnectCtx, String tableUUID) {
        String sql = StatisticSQLBuilder.buildDropExternalStatSQL(tableUUID);
        LOG.debug("Expire external statistic SQL: {}", sql);

        boolean result = executeDML(statsConnectCtx, sql);
        if (!result) {
            LOG.warn("Execute statistic table expire fail.");
        }
    }

    public void dropExternalTableStatistics(ConnectContext statsConnectCtx, String catalogName, String dbName, String tableName) {
        String sql = StatisticSQLBuilder.buildDropExternalStatSQL(catalogName, dbName, tableName);
        LOG.debug("Expire external statistic SQL: {}", sql);

        boolean result = executeDML(statsConnectCtx, sql);
        if (!result) {
            LOG.warn("Execute statistic table expire fail.");
        }
    }

    // Best-effort cleanup of the stale raw-keyed rows superseded by a fresh hashed-key write.
    // Failure just means the raw row lingers a bit longer (until this partition/column is
    // collected again); it must never fail the collection job that just succeeded.
    // The DELETE is issued only when a raw-keyed row exists in that scope (see
    // StatisticSQLBuilder#buildExistsExternalStatRawPartitionsSQL): in shared-data mode every DELETE on these
    // UNIQUE KEY tables later forces a compaction of the whole table, even when it matches nothing. If the
    // existence check fails, the DELETE is skipped rather than issued blindly; the rows are retried next time.
    public boolean dropExternalStatRawPartitions(ConnectContext statsConnectCtx, String rawTableUUID,
                                                 List<String> partitionNames, List<String> columnNames) {
        if (CollectionUtils.isEmpty(partitionNames) || CollectionUtils.isEmpty(columnNames)) {
            return true;
        }
        String existsSql = StatisticSQLBuilder.buildExistsExternalStatRawPartitionsSQL(rawTableUUID, partitionNames,
                columnNames);
        Optional<Boolean> exists = rawKeyedRowExists(statsConnectCtx, existsSql);
        if (exists.isEmpty()) {
            return false;
        }
        if (!exists.get()) {
            LOG.debug("No stale raw-keyed external statistic rows, skip cleanup: {}", existsSql);
            return true;
        }
        String sql = StatisticSQLBuilder.buildDropExternalStatSQLForPartitions(rawTableUUID, partitionNames, columnNames);
        LOG.debug("Cleanup stale raw-keyed external statistic rows SQL: {}", sql);
        return executeRawKeyedCleanupDML(statsConnectCtx, sql);
    }

    /**
     * Runs an existence check built by StatisticSQLBuilder#buildExistsExternalStatRawPartitionsSQL or
     * #buildExistsExternalHistogramRawColumnsSQL. Returns true if it returned a row, false if it returned none, and
     * empty if the check failed (the caller then skips the cleanup).
     * <p>
     * Like the DELETE that may follow, the check runs on the analyze job's own context, so KILL ANALYZE and the
     * job's query timeout apply to it. The statement clock is restarted first because the query deadline is the
     * context's start time plus its query timeout.
     */
    @VisibleForTesting
    protected Optional<Boolean> rawKeyedRowExists(ConnectContext statsConnectCtx, String existsSql) {
        int pipelineDop = statsConnectCtx.getSessionVariable().getPipelineDop();
        try (var guard = statsConnectCtx.bindScope()) {
            statsConnectCtx.setStartTime();
            List<TResultBatch> batches = SimpleExecutor.getRepoExecutor().executeDQL(existsSql, statsConnectCtx);
            for (TResultBatch batch : ListUtils.emptyIfNull(batches)) {
                if (batch.getRows() != null && !batch.getRows().isEmpty()) {
                    return Optional.of(true);
                }
            }
            return Optional.of(false);
        } catch (Exception e) {
            LOG.warn("Failed to check for stale raw-keyed external statistic rows, skip cleanup | SQL {}", existsSql, e);
            return Optional.empty();
        } finally {
            // SimpleExecutor#executeDQL(String, ConnectContext) overwrites the context's pipeline dop.
            statsConnectCtx.getSessionVariable().setPipelineDop(pipelineDop);
        }
    }

    @VisibleForTesting
    protected boolean executeRawKeyedCleanupDML(ConnectContext statsConnectCtx, String sql) {
        statsConnectCtx.setStartTime();
        return executeDML(statsConnectCtx, sql);
    }

    // Partitions of `tableUUID` whose external column statistics were all written more than `graceSeconds` ago.
    // Reads the internal statistics table only; never touches the external catalog. Runs on the analyze job's
    // own context, so KILL ANALYZE and the job's query timeout apply to it.
    public List<String> queryExternalStatPartitionsNotUpdatedSince(ConnectContext statsConnectCtx, String tableUUID,
                                                                  List<String> columnNames, long graceSeconds) {
        String sql = StatisticSQLBuilder.buildQueryExternalStatPartitionsNotUpdatedSinceSQL(tableUUID, columnNames,
                graceSeconds);
        LOG.debug("Query external statistic partitions SQL: {}", sql);
        List<String> partitionNames = Lists.newArrayList();
        List<TResultBatch> batches = SimpleExecutor.getRepoExecutor().executeDQL(sql, statsConnectCtx);
        for (TResultBatch batch : ListUtils.emptyIfNull(batches)) {
            for (ByteBuffer buffer : batch.getRows()) {
                String json = Unpooled.copiedBuffer(buffer).toString(StandardCharsets.UTF_8);
                JsonArray data = JsonParser.parseString(json).getAsJsonObject().get("data").getAsJsonArray();
                if (!data.get(0).isJsonNull()) {
                    partitionNames.add(data.get(0).getAsString());
                }
            }
        }
        return partitionNames;
    }

    public boolean dropExternalStatDroppedPartitions(ConnectContext statsConnectCtx, String tableUUID,
                                                     List<String> partitionNames, List<String> columnNames) {
        String sql = StatisticSQLBuilder.buildDropExternalStatSQLForDroppedPartitions(tableUUID, partitionNames,
                columnNames);
        LOG.debug("Cleanup external statistic rows of dropped partitions SQL: {}", sql);
        return executeDML(statsConnectCtx, sql);
    }

    public boolean dropExternalHistogramRawColumns(ConnectContext statsConnectCtx, String rawTableUUID,
                                                   List<String> columnNames) {
        if (CollectionUtils.isEmpty(columnNames)) {
            return true;
        }
        String existsSql = StatisticSQLBuilder.buildExistsExternalHistogramRawColumnsSQL(rawTableUUID, columnNames);
        Optional<Boolean> exists = rawKeyedRowExists(statsConnectCtx, existsSql);
        if (exists.isEmpty()) {
            return false;
        }
        if (!exists.get()) {
            LOG.debug("No stale raw-keyed external histogram rows, skip cleanup: {}", existsSql);
            return true;
        }
        String sql = StatisticSQLBuilder.buildDropExternalHistogramSQLForRawUuid(rawTableUUID, columnNames);
        LOG.debug("Cleanup stale raw-keyed external histogram row SQL: {}", sql);
        return executeRawKeyedCleanupDML(statsConnectCtx, sql);
    }

    public boolean dropPartitionStatistics(ConnectContext statsConnectCtx, List<Long> pids) {
        String sql = StatisticSQLBuilder.buildDropPartitionSQL(pids);
        LOG.debug("Expire partition statistic SQL: {}", sql);
        return executeDML(statsConnectCtx, sql);
    }

    public boolean dropTableInvalidPartitionStatistics(ConnectContext statsConnectCtx, List<Long> tables,
                                                       List<Long> pids) {
        String sql = StatisticSQLBuilder.buildDropTableInvalidPartitionSQL(tables, pids);
        LOG.debug("Expire invalid partition statistic SQL: {}", sql);
        return executeDML(statsConnectCtx, sql);
    }

    public List<TStatisticData> queryHistogram(ConnectContext statsConnectCtx, Long tableId, List<String> columnNames) {
        String sql = StatisticSQLBuilder.buildQueryHistogramStatisticsSQL(tableId, columnNames);
        return executeStatisticDQL(statsConnectCtx, sql);
    }

    public List<TStatisticData> queryHistogram(ConnectContext statsConnectCtx, String tableUUID, List<String> columnNames) {
        String sql = StatisticSQLBuilder.buildQueryConnectorHistogramStatisticsSQL(tableUUID, columnNames);
        return executeStatisticDQL(statsConnectCtx, sql);
    }

    public void dropHistogram(ConnectContext statsConnectCtx, Long tableId, List<String> columnNames) {
        if (columnNames == null || columnNames.isEmpty()) {
            return;
        }
        String sql = StatisticSQLBuilder.buildDropHistogramSQL(tableId, columnNames);
        boolean result = executeDML(statsConnectCtx, sql);
        if (!result) {
            LOG.warn("Execute statistic table expire fail.");
        }
    }

    public void dropExternalHistogram(ConnectContext statsConnectCtx, String tableUUID, List<String> columnNames) {
        if (columnNames == null || columnNames.isEmpty()) {
            return;
        }
        String sql = StatisticSQLBuilder.buildDropExternalHistogramSQL(tableUUID, columnNames);
        boolean result = executeDML(statsConnectCtx, sql);
        if (!result) {
            LOG.warn("Execute external histogram statistic table expire fail.");
        }
    }

    public void dropExternalHistogram(ConnectContext statsConnectCtx, String catalogName, String dbName, String tableName,
                                      List<String> columnNames) {
        if (columnNames == null || columnNames.isEmpty()) {
            return;
        }
        String sql = StatisticSQLBuilder.buildDropExternalHistogramSQL(catalogName, dbName, tableName, columnNames);
        boolean result = executeDML(statsConnectCtx, sql);
        if (!result) {
            LOG.warn("Execute external histogram statistic table expire fail.");
        }
    }

    // If you call this function, you must ensure that the db lock is added
    public static Pair<List<TStatisticData>, Status> queryDictSync(Long dbId, Long tableId, ColumnId columnId)
            throws Exception {
        if (dbId == -1) {
            return Pair.create(Collections.emptyList(), Status.OK);
        }

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new SemanticException("Database %s is not found", dbId);
        }

        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (table == null) {
            throw new SemanticException("Table %s is not found", tableId);
        }

        if (!(table.isOlapOrCloudNativeTable() || table.isMaterializedView())) {
            throw new SemanticException("Table '%s' is not a OLAP table or LAKE table or Materialize View",
                    table.getName());
        }

        long version = ((OlapTable) table).getGlobalDictVersionTime();
        List<String> pieces = SubfieldAccessPathNormalizer.parseSimpleJsonPath(columnId.getId());
        if (pieces.size() == 1) {
            String columnName = MetaUtils.getColumnNameByColumnId(dbId, tableId, columnId);
            String catalogName = InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME;
            String sql = "select cast(" + StatsConstants.STATISTIC_DICT_VERSION + " as Int), " +
                    "cast(" + version + " as bigint), " +
                    "dict_merge(" + StatisticUtils.quoting(columnName) + ", " +
                    CacheDictManager.LOW_CARDINALITY_THRESHOLD + ") as " +
                    StatisticUtils.quoting("_dict_merge_" + columnName) +
                    " from " + StatisticUtils.quoting(catalogName, db.getOriginName(), table.getName()) + " [_META_]";
            return executeStatisticDQLWithoutContext(sql);
        } else {
            return queryDictSyncForJson(dbId, tableId, columnId, version, db, table);
        }
    }

    private static Pair<List<TStatisticData>, Status> queryDictSyncForJson(Long dbId, Long tableId,
                                                                           ColumnId columnId,
                                                                           long version,
                                                                           Database db, Table table) throws TException {
        List<String> pieces = SubfieldAccessPathNormalizer.parseSimpleJsonPath(columnId.getId());
        if (pieces.isEmpty()) {
            throw new RuntimeException("invalid json path: " + columnId);
        }
        ColumnId realColumnId = ColumnId.create(pieces.get(0));
        Column column = MetaUtils.getColumnByColumnId(dbId, tableId, realColumnId);
        if (!column.getType().equals(JsonType.JSON)) {
            throw new SemanticException("Column '%s' is not a JSON type", column.getName());
        }
        String fullPath = String.join(".", pieces);
        String path = pieces.stream().skip(1).collect(Collectors.joining("."));
        String columnRef = String.format("get_json_string(%s, '%s')", StatisticUtils.quoting(column.getName()), path);
        String catalogName = InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME;
        String columnAlias = fullPath.replace(".", "_");

        String sql = "select cast(" + StatsConstants.STATISTIC_DICT_VERSION + " as Int), " +
                "cast(" + version + " as bigint), " +
                "dict_merge(" + columnRef + ", " +
                CacheDictManager.LOW_CARDINALITY_THRESHOLD + ") as " +
                StatisticUtils.quoting("_dict_merge_" + columnAlias) +
                " from " + StatisticUtils.quoting(catalogName, db.getOriginName(), table.getName()) + " [_META_]";

        return executeStatisticDQLWithoutContext(sql);
    }

    private static Pair<List<TStatisticData>, Status> executeStatisticDQLWithoutContext(String sql) throws TException {
        RemoteFilesSampleStrategy strategy = new RemoteFilesSampleStrategy();
        return executeStatisticDQLWithSample(sql, strategy);
    }

    private static Pair<List<TStatisticData>, Status> executeStatisticDQLWithSample(
            String sql, RemoteFilesSampleStrategy strategy) throws TException {
        ConnectContext context = StatisticUtils.buildConnectContext();
        // The parallelism degree of low-cardinality dict collect task is uniformly set to 1 to
        // prevent collection tasks from occupying a large number of be execution threads and scan threads.
        context.getSessionVariable().setPipelineDop(1);
        context.setThreadLocalInfo();
        StatementBase parsedStmt = SqlParser.parseOneWithStarRocksDialect(sql, context.getSessionVariable());

        ExecPlan execPlan = StatementPlanner.plan(parsedStmt, context, TResultSinkType.STATISTIC);

        assert execPlan != null;
        List<ScanNode> scanNodes = execPlan.getScanNodes();
        scanNodes.forEach(scanNode -> scanNode.setScanSampleStrategy(strategy));

        StmtExecutor executor = StmtExecutor.newInternalExecutor(context, parsedStmt);
        Pair<List<TResultBatch>, Status> sqlResult = executor.executeStmtWithExecPlan(context, execPlan);
        if (!sqlResult.second.ok()) {
            return Pair.create(Collections.emptyList(), sqlResult.second);
        } else {
            return Pair.create(deserializerStatisticData(sqlResult.first), sqlResult.second);
        }
    }

    public static Pair<List<TStatisticData>, Status> queryDictSync(String tableUUID, String columnName)
            throws Exception {
        return queryDictSync(tableUUID, columnName, new RemoteFilesSampleStrategy(5, FORMAT_CHECKER));
    }

    public static Pair<List<TStatisticData>, Status> queryDictSync(String tableUUID, String columnName,
                                                                   RemoteFilesSampleStrategy strategy)
            throws TException {
        List<String> names = StatisticsUtils.getTableNameByUUID(tableUUID);
        if (names.size() < 3) {
            return Pair.create(Collections.emptyList(), new Status(TStatusCode.GLOBAL_DICT_ERROR,
                    "tableUUID " + tableUUID + " error for collecting dict"));
        }
        String sql = "select cast(" + StatsConstants.STATISTIC_DICT_VERSION + " as Int), " +
                "cast(0 as bigint), " +
                "dict_merge(" + StatisticUtils.quoting(columnName) + ", " +
                CacheDictManager.LOW_CARDINALITY_THRESHOLD + ") from " +
                StatisticUtils.quoting(names.get(0), names.get(1), names.get(2));

        return executeStatisticDQLWithSample(sql, strategy);
    }

    public static Pair<List<TStatisticData>, Status> queryDictSync(String tableUUID, String columnName, String fileName)
            throws TException {
        RemoteFilesSampleStrategy strategy = new RemoteFilesSampleStrategy(fileName);
        return queryDictSync(tableUUID, columnName, strategy);
    }

    public static void updateDictSync(String tableUUID, String columnName, Optional<String> fileName) {
        try {
            if (fileName.isEmpty()) {
                IRelaxDictManager.getInstance().updateGlobalDict(tableUUID, columnName, Optional.empty());
                return;
            }
            Pair<List<TStatisticData>, Status> result = queryDictSync(tableUUID, columnName, fileName.get());
            if (result.second.isGlobalDictError()) {
                IRelaxDictManager.getInstance().updateGlobalDict(tableUUID, columnName, Optional.empty());
            } else if (result.second.ok()) {
                IRelaxDictManager.getInstance()
                        .updateGlobalDict(tableUUID, columnName, Optional.of(result.first.get(0)));
            }
        } catch (TException e) {
            // ignore
        } finally {
            IRelaxDictManager.getInstance().removeTemporaryInvalid(tableUUID, columnName);
        }
    }

    public List<TStatisticData> queryTableStats(ConnectContext context, Long tableId, List<Long> partitions) {
        String sql = StatisticSQLBuilder.buildQueryTableStatisticsSQL(tableId, partitions);
        return executeStatisticDQL(context, sql);
    }

    public List<TStatisticData> queryTableStats(ConnectContext context, Long tableId, Long partitionId) {
        String sql = StatisticSQLBuilder.buildQueryTableStatisticsSQL(tableId, partitionId);
        return executeStatisticDQL(context, sql);
    }

    public List<TStatisticData> queryPartitionLevelColumnNDV(ConnectContext context, long tableId,
                                                             List<Long> partitions, List<String> columns) {
        String sql = StatisticSQLBuilder.buildQueryPartitionStatisticsSQL(tableId, partitions, columns);
        return executeStatisticDQL(context, sql);
    }

    private static List<TStatisticData> deserializerStatisticData(List<TResultBatch> sqlResult) throws TException {
        List<TStatisticData> statistics = Lists.newArrayList();

        if (sqlResult.isEmpty()) {
            return statistics;
        }

        int version = sqlResult.get(0).getStatistic_version();
        if (sqlResult.stream().anyMatch(d -> d.getStatistic_version() != version)) {
            return statistics;
        }

        if (StatsConstants.STATISTIC_SUPPORTED_VERSION.contains(version)) {
            TDeserializer deserializer = new TDeserializer(new TCompactProtocol.Factory());
            for (TResultBatch resultBatch : sqlResult) {
                for (ByteBuffer bb : resultBatch.rows) {
                    TStatisticData sd = new TStatisticData();
                    byte[] bytes = new byte[bb.limit() - bb.position()];
                    bb.get(bytes);
                    deserializer.deserialize(sd, bytes);
                    statistics.add(sd);
                }
            }
        } else {
            throw new UnsupportedStatisticsVersionException(version);
        }

        return statistics;
    }

    public AnalyzeStatus collectStatistics(ConnectContext statsConnectCtx,
                                           StatisticsCollectJob statsJob,
                                           AnalyzeStatus analyzeStatus,
                                           boolean refreshAsync,
                                           boolean resetWarehouse) {
        Database db = statsJob.getDb();
        Table table = statsJob.getTable();

        LongCounterMetric runningJobs = MetricRepo.COUNTER_RUNNING_STATS_COLLECT_JOB.getMetric(statsJob.getName());
        LongCounterMetric totalJobs = MetricRepo.COUNTER_TOTAL_STATS_COLLECT_JOB.getMetric(statsJob.getName());
        runningJobs.increase(1L);
        totalJobs.increase(1L);

        try {
            Stopwatch watch = Stopwatch.createStarted();
            // Set start time if not already set
            if (analyzeStatus.getStartTime() == null) {
                analyzeStatus.setStartTime(LocalDateTime.now());
            }
            // Switch warehouse FIRST: setCurrentWarehouse() replaces sessionVariable with a
            // fresh clone of defaultSessionVariable, which would discard the enable_profile
            // override (and any prior overrides) applied next.
            if (resetWarehouse) {
                statsConnectCtx.setCurrentWarehouse(Config.lake_background_warehouse);
                StatisticUtils.applyStatsSessionOverrides(statsConnectCtx);
            }
            statsConnectCtx.getSessionVariable().setEnableProfile(Config.enable_statistics_collect_profile);
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().registerConnection(analyzeStatus.getId(), statsConnectCtx);
            // Only update running status without edit log, make restart job status is failed
            analyzeStatus.setStatus(StatsConstants.ScheduleStatus.RUNNING);
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().replayAddAnalyzeStatus(analyzeStatus);

            statsConnectCtx.setStatisticsConnection(true);
            statsJob.collect(statsConnectCtx, analyzeStatus);
            LOG.info("execute statistics job successfully, duration={}, job={}", watch.toString(), statsJob);
        } catch (Exception e) {
            LOG.warn("execute statistics job failed: {}", statsJob, e);
            analyzeStatus.setStatus(StatsConstants.ScheduleStatus.FAILED);
            analyzeStatus.setEndTime(LocalDateTime.now());
            analyzeStatus.setReason(e.getMessage());
            analyzeStatus.setCancelled(GlobalStateMgr.getCurrentState().getAnalyzeMgr()
                    .isAnalyzeCancelled(analyzeStatus.getId()));
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().addAnalyzeStatus(analyzeStatus);
            MetricRepo.COUNTER_FAILED_STATS_COLLECT_JOB.getMetric(statsJob.getName()).increase(1L);
            // The job failed, but the partitions it did collect are already on disk. Record their real
            // coverage so they can be used, and so a later run can pick up where this one stopped instead
            // of starting over - on a table whose collection keeps being cut short, always starting over
            // is how it never completes. Best-effort: this must not turn a failed job into a crash.
            try {
                if (!table.isNativeTableOrMaterializedView()
                        && statsJob.getAnalyzeType() != StatsConstants.AnalyzeType.HISTOGRAM) {
                    commitExternalStatistics(db, table, statsJob, analyzeStatus, refreshAsync, true);
                }
            } catch (Exception commitFailure) {
                LOG.warn("Failed to record what a failed external statistics job collected, table: {}.{}.{}",
                        statsJob.getCatalogName(), db.getFullName(), table.getName(), commitFailure);
            }
            return analyzeStatus;
        } finally {
            runningJobs.increase(-1L);
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().unregisterConnection(analyzeStatus.getId(), false);
        }

        analyzeStatus.setStatus(StatsConstants.ScheduleStatus.FINISH);
        analyzeStatus.setEndTime(LocalDateTime.now());
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().addAnalyzeStatus(analyzeStatus);

        // update StatisticsCache
        statsConnectCtx.setStatisticsConnection(false);
        if (statsJob.getAnalyzeType().equals(StatsConstants.AnalyzeType.HISTOGRAM)) {
            if (table.isNativeTableOrMaterializedView()) {
                for (String columnName : statsJob.getColumnNames()) {
                    HistogramStatsMeta histogramStatsMeta = new HistogramStatsMeta(db.getId(),
                            table.getId(), columnName, statsJob.getAnalyzeType(), analyzeStatus.getEndTime(),
                            statsJob.getProperties());
                    GlobalStateMgr.getCurrentState().getAnalyzeMgr().addHistogramStatsMeta(histogramStatsMeta);
                    GlobalStateMgr.getCurrentState().getAnalyzeMgr().refreshHistogramStatisticsCache(
                            histogramStatsMeta.getDbId(), histogramStatsMeta.getTableId(),
                            Lists.newArrayList(histogramStatsMeta.getColumn()), refreshAsync);
                }
            } else {
                // Only the columns whose histogram reached storage: a job that tolerated a failed column
                // finishes, but the column it lost has no histogram and must not be recorded as having one.
                List<String> histogramColumns = statsJob instanceof ExternalHistogramStatisticsCollectJob externalJob
                        ? externalJob.getCollectedColumns() : statsJob.getColumnNames();
                for (String columnName : histogramColumns) {
                    ExternalHistogramStatsMeta histogramStatsMeta = new ExternalHistogramStatsMeta(
                            statsJob.getCatalogName(), db.getFullName(), table.getName(), columnName,
                            statsJob.getAnalyzeType(), analyzeStatus.getEndTime(), statsJob.getProperties());
                    // Persist the table UUID (best-effort) so followers can invalidate the connector histogram
                    // cache during journal replay without resolving external table metadata.
                    try {
                        histogramStatsMeta.setTableUUID(table.getUUID());
                    } catch (Exception e) {
                        LOG.warn("Failed to resolve table UUID for external histogram stats meta, table: {}.{}.{}",
                                statsJob.getCatalogName(), db.getFullName(), table.getName(), e);
                    }

                    GlobalStateMgr.getCurrentState().getAnalyzeMgr().addExternalHistogramStatsMeta(histogramStatsMeta);
                    GlobalStateMgr.getCurrentState().getAnalyzeMgr().refreshConnectorTableHistogramStatisticsCache(
                            statsJob.getCatalogName(), db.getFullName(), table.getName(),
                            Lists.newArrayList(histogramStatsMeta.getColumn()), refreshAsync);
                }
            }
        } else {
            AnalyzeMgr analyzeMgr = GlobalStateMgr.getCurrentState().getAnalyzeMgr();
            if (table.isNativeTableOrMaterializedView()) {
                if (statsJob.isMultiColumnStatsJob()) {
                    // TODO(stephen): support auto collect column groups and multiple statistics type
                    Set<Integer> columnIds = statsJob.columnGroups.get(0).stream()
                            .map(table::getColumn)
                            .map(Column::getUniqueId)
                            .collect(Collectors.toSet());
                    MultiColumnStatsMeta meta = new MultiColumnStatsMeta(db.getId(), table.getId(), columnIds,
                            statsJob.getAnalyzeType(), statsJob.getStatisticsTypes(),
                            analyzeStatus.getEndTime(), statsJob.getProperties());
                    GlobalStateMgr.getCurrentState().getAnalyzeMgr().addMultiColumnStatsMeta(meta);
                    GlobalStateMgr.getCurrentState().getAnalyzeMgr().refreshMultiColumnStatisticsCache(meta.getTableId(), true);
                } else {
                    BasicStatsMeta basicStatsMeta = analyzeMgr.getTableBasicStatsMeta(table.getId());
                    if (basicStatsMeta == null) {
                        long existUpdateRows = analyzeMgr.getExistUpdateRows(table.getId());
                        basicStatsMeta = new BasicStatsMeta(db.getId(), table.getId(),
                                statsJob.getColumnNames(), statsJob.getAnalyzeType(), analyzeStatus.getEndTime(),
                                statsJob.getProperties(), existUpdateRows);
                        basicStatsMeta.increaseStatsCollectionCount(analyzeStatus);
                    } else {
                        basicStatsMeta = basicStatsMeta.clone();
                        basicStatsMeta.setUpdateTime(analyzeStatus.getEndTime());
                        basicStatsMeta.setProperties(statsJob.getProperties());
                        basicStatsMeta.setAnalyzeType(statsJob.getAnalyzeType());
                        basicStatsMeta.increaseStatsCollectionCount(analyzeStatus);
                    }

                    for (String column : ListUtils.emptyIfNull(statsJob.getColumnNames())) {
                        ColumnStatsMeta meta =
                                new ColumnStatsMeta(column, statsJob.getAnalyzeType(), analyzeStatus.getEndTime());
                        basicStatsMeta.addColumnStatsMeta(meta);
                    }
                    List<Long> partitions = statsJob.getFirstLoadRowCountPartitions();
                    analyzeMgr.addBasicStatsMeta(basicStatsMeta, partitions);
                    analyzeMgr.refreshBasicStatisticsCache(
                            basicStatsMeta.getDbId(), basicStatsMeta.getTableId(), basicStatsMeta.getColumns(),
                            refreshAsync, partitions);
                }
            } else {
                commitExternalStatistics(db, table, statsJob, analyzeStatus, refreshAsync, false);
            }
        }
        return analyzeStatus;
    }

    // Records what an external-table collection produced. Normally called once the job has finished, with
    // `jobFailed` false; the failure path calls it too, because a job that ran out of failure budget still
    // flushed everything it collected before that point (see
    // ExternalFullStatisticsCollectJob#executeCollectPhase) and those rows are on disk whether or not this
    // runs. Leaving them without metadata does not make them harmless - it makes them unusable, and the
    // next attempt starts from nothing again. What keeps that safe is that the metadata describes the
    // coverage the rows actually have, and that a column too sparsely covered to extrapolate from is left
    // out entirely (see connector_table_analyze_min_column_coverage_ratio).
    private void commitExternalStatistics(Database db, Table table, StatisticsCollectJob statsJob,
                                          AnalyzeStatus analyzeStatus, boolean refreshAsync, boolean jobFailed) {
        {
            {
                List<String> jobColumns = statsJob.getColumnNames();
                if (statsJob instanceof ExternalSampleStatisticsCollectJob sampleJob && sampleJob.getBatch() != null) {
                    // One of several collections that add up: its columns are recorded by what the statistics table
                    // holds for them by now. Only the direct-value columns it carried along are recorded below.
                    sampleJob.getBatch().commit(db, sampleJob.getSampleEstimates(), refreshAsync);
                    jobColumns = jobColumns.stream()
                            .filter(c -> StatisticUtils.isDirectValuePartitionColumn(table, c))
                            .collect(Collectors.toList());
                    if (jobColumns.isEmpty()) {
                        return;
                    }
                }
                Set<Long> sampledPartitions = new HashSet<>();
                Set<Long> fullCoveragePartitions = Collections.emptySet();
                int allPartitionSize = -1;
                if (statsJob.getAnalyzeType() == StatsConstants.AnalyzeType.SAMPLE) {
                    ExternalSampleStatisticsCollectJob sampleStatsJob = (ExternalSampleStatisticsCollectJob) statsJob;
                    sampledPartitions = sampleStatsJob.getSampledPartitionsHashValue();
                    fullCoveragePartitions = sampleStatsJob.getAllPartitionsHashValue();
                    allPartitionSize = sampleStatsJob.getAllPartitionSize();
                }

                StatsConstants.AnalyzeType commitAnalyzeType = statsJob.getAnalyzeType();
                List<String> columnsToCommit = jobColumns;
                Map<String, Set<Long>> collectedPartitionsByColumn = Collections.emptyMap();
                Map<String, Integer> requestedPartitionCountByColumn = Collections.emptyMap();
                if (statsJob instanceof ExternalFullStatisticsCollectJob externalJob
                        && (externalJob.hasToleratedFailures() || jobFailed)) {
                    // Some queries failed and were tolerated, so these rows cover fewer partitions than the job
                    // asked for. Record what was actually collected, per column: one partition is read by
                    // several column-group queries that fail independently, so coverage genuinely differs
                    // between columns of the same job. Metadata that still described the intended coverage
                    // would make the read path scale these rows by the wrong factor.
                    collectedPartitionsByColumn = externalJob.getCollectedPartitionsHashByColumn();
                    requestedPartitionCountByColumn = externalJob.getRequestedPartitionCountByColumn();
                    // A column with no collected partition has nothing to size its rows against - committing a
                    // zero-partition metadata entry would make the read path divide by zero. Leaving it out
                    // means the read path sees rows without metadata and treats them as unknown, which is the
                    // honest answer (see connector.statistics.StatisticsUtils#estimateColumnStatistics).
                    Map<String, Set<Long>> collected = collectedPartitionsByColumn;
                    columnsToCommit = ListUtils.emptyIfNull(jobColumns).stream()
                            .filter(c -> !collected.getOrDefault(c, Collections.emptySet()).isEmpty())
                            .collect(Collectors.toList());

                    if (commitAnalyzeType == StatsConstants.AnalyzeType.FULL) {
                        // FULL metadata means "these rows are the whole table" and carries no partition set at
                        // all, so it cannot describe a run that covered only part of it. Record this run as
                        // SAMPLE over the partitions it did collect - except for columns that are already
                        // recorded as FULL, which commitExternalColumnStatsMeta leaves alone: their previous
                        // run's rows still cover the partitions this one missed, so the table is still fully
                        // covered for them and a partial partition set would become a denominator far smaller
                        // than the rows it is dividing.
                        commitAnalyzeType = StatsConstants.AnalyzeType.SAMPLE;
                        // The table's partition count when the caller knew it: an incremental job requests
                        // only the updated partitions, which is not how many the table has.
                        allPartitionSize = externalJob.getTablePartitionCount() > 0
                                ? externalJob.getTablePartitionCount() : externalJob.getRequestedPartitionCount();
                    }

                    LOG.warn("Committing partial external statistics for table {}.{}.{}: analyzeType={} " +
                                    "columns={}/{} jobFailed={}", statsJob.getCatalogName(), db.getFullName(),
                            table.getName(), commitAnalyzeType, columnsToCommit.size(),
                            ListUtils.emptyIfNull(jobColumns).size(), jobFailed);
                } else if (jobFailed) {
                    // A failed job that is not the external full/sample kind has no per-column record of
                    // what it collected, so there is nothing trustworthy to commit.
                    return;
                }

                // FULL metadata tells the read path "these rows are the whole table" and is used unscaled. A FULL
                // job that refreshed only some partitions (the ones updated since the last run) cannot say that:
                // the rest of the table is covered only by whatever earlier runs left, which may miss partitions.
                // Record it as SAMPLE over the table's partition count instead, so the read path extrapolates by
                // how many partitions the rows actually come from - when they cover the table that is 1x.
                // No partition set is recorded, and the column's old one is dropped: the read path takes the
                // covered count from the rows, and a set would only be used as the denominator when a backend
                // cannot report that count, where a few partitions' hashes would scale every accumulated row.
                // An empty set makes that case unknown instead.
                boolean partialFullCommit = false;
                if (commitAnalyzeType == StatsConstants.AnalyzeType.FULL
                        && statsJob instanceof ExternalFullStatisticsCollectJob externalJob
                        && !externalJob.scansWholeTable() && externalJob.getTablePartitionCount() > 0) {
                    commitAnalyzeType = StatsConstants.AnalyzeType.SAMPLE;
                    allPartitionSize = externalJob.getTablePartitionCount();
                    partialFullCommit = true;
                    LOG.info("[ExternalStats] commit partial full as sample | catalog={} db={} table={} " +
                                    "scanned={} table_partitions={}", statsJob.getCatalogName(), db.getFullName(),
                            table.getName(), externalJob.getRequestedPartitionCount(), allPartitionSize);
                }

                if (columnsToCommit.isEmpty()) {
                    return;
                }

                // All of the job's columns, not jobColumns: this replaces the table's recorded column list, and after a
                // sample batch jobColumns is only the direct-value ones.
                commitExternalColumnStatsMeta(db, table, statsJob.getCatalogName(), statsJob.getColumnNames(),
                        columnsToCommit, commitAnalyzeType, updateTimeOf(statsJob, analyzeStatus),
                        statsJob.getProperties(), sampledPartitions, fullCoveragePartitions, allPartitionSize,
                        collectedPartitionsByColumn, requestedPartitionCountByColumn, partialFullCommit,
                        statsJob instanceof ExternalFullStatisticsCollectJob estimatingJob
                                ? estimatingJob.getSampleEstimates() : Collections.emptyMap(),
                        refreshAsync);
            }
        }
    }

    // The time the committed statistics are current as of. It must not be later than when the job read its
    // partition list: the next incremental run collects only partitions modified after this time, so a partition
    // committed while the job was queued or running, absent from its list, would otherwise never be collected.
    // Stamping earlier only makes the next run re-collect partitions changed in that window.
    static LocalDateTime updateTimeOf(StatisticsCollectJob statsJob, AnalyzeStatus analyzeStatus) {
        if (statsJob instanceof ExternalFullStatisticsCollectJob externalJob) {
            return externalJob.getCreateTime();
        }
        return analyzeStatus.getStartTime() == null ? LocalDateTime.now() : analyzeStatus.getStartTime();
    }

    // Durably records ColumnStatsMeta for `columnNamesToCommit` and refreshes the connector stats cache.
    // Normally called once, for every column in the job, only after the whole job finishes successfully
    // (see the call site above). ExternalSampleStatisticsCollectJob also calls this directly, right after
    // its direct-value-column phase (see StatisticUtils#isDirectValuePartitionColumn) completes, so a
    // later failure in the sampled-column phase can't retroactively erase an already-successful
    // full-partition scan's metadata. Safe to call twice for the same columns: addColumnStatsMeta
    // overwrites by column name, so the final post-job call is a harmless re-write for columns already
    // committed early.
    //
    // Direct-value columns are recorded with `fullCoveragePartitions` (honestly "every partition was
    // sampled for this column") instead of the job's own `sampledPartitions` subset, and with AnalyzeType
    // FULL - unless `collectedPartitionsByColumn` shows this run did not actually reach every partition. This makes the standard SAMPLE row-count extrapolation formula in
    // connector.statistics.StatisticsUtils#estimateColumnStatistics a 1x no-op for them if it's ever
    // reached, and lets FULL's early-return handle the common case - without any special-cased read-time
    // bypass. Legacy metadata written before this distinction existed keeps its own (genuinely partial)
    // sampledPartitions and is extrapolated normally, so it is never silently treated as already-complete.
    //
    // `allJobColumnNames` is the job's full declared column set (used for ExternalBasicStatsMeta's own
    // bookkeeping, e.g. setColumns); `columnNamesToCommit` is the (possibly smaller) subset to actually
    // build/store a ColumnStatsMeta entry for in this call.
    void commitExternalColumnStatsMeta(Database db, Table table, String catalogName, List<String> allJobColumnNames,
                                       List<String> columnNamesToCommit, StatsConstants.AnalyzeType jobAnalyzeType,
                                       LocalDateTime updateTime, Map<String, String> properties,
                                       Set<Long> sampledPartitions, Set<Long> fullCoveragePartitions,
                                       int allPartitionSize, boolean refreshAsync) {
        commitExternalColumnStatsMeta(db, table, catalogName, allJobColumnNames, columnNamesToCommit, jobAnalyzeType,
                updateTime, properties, sampledPartitions, fullCoveragePartitions, allPartitionSize,
                Collections.emptyMap(), Collections.emptyMap(), refreshAsync);
    }

    // `collectedPartitionsByColumn` overrides `sampledPartitions` for the columns it names. It is how a job
    // that tolerated a failed collection query reports the coverage it actually achieved, which differs per
    // column because one partition is read by several independently-failing column-group queries. Empty for
    // a job that collected everything it set out to, where the job-wide `sampledPartitions` applies to every
    // column.
    void commitExternalColumnStatsMeta(Database db, Table table, String catalogName, List<String> allJobColumnNames,
                                       List<String> columnNamesToCommit, StatsConstants.AnalyzeType jobAnalyzeType,
                                       LocalDateTime updateTime, Map<String, String> properties,
                                       Set<Long> sampledPartitions, Set<Long> fullCoveragePartitions,
                                       int allPartitionSize, Map<String, Set<Long>> collectedPartitionsByColumn,
                                       Map<String, Integer> requestedPartitionCountByColumn,
                                       boolean refreshAsync) {
        commitExternalColumnStatsMeta(db, table, catalogName, allJobColumnNames, columnNamesToCommit, jobAnalyzeType,
                updateTime, properties, sampledPartitions, fullCoveragePartitions, allPartitionSize,
                collectedPartitionsByColumn, requestedPartitionCountByColumn, false, refreshAsync);
    }

    // `dropRecordedPartitions`: replace the columns' recorded partition sets with `sampledPartitions` instead of
    // merging into them (see the partial FULL commit in commitExternalStatistics).
    void commitExternalColumnStatsMeta(Database db, Table table, String catalogName, List<String> allJobColumnNames,
                                       List<String> columnNamesToCommit, StatsConstants.AnalyzeType jobAnalyzeType,
                                       LocalDateTime updateTime, Map<String, String> properties,
                                       Set<Long> sampledPartitions, Set<Long> fullCoveragePartitions,
                                       int allPartitionSize, Map<String, Set<Long>> collectedPartitionsByColumn,
                                       Map<String, Integer> requestedPartitionCountByColumn,
                                       boolean dropRecordedPartitions, boolean refreshAsync) {
        commitExternalColumnStatsMeta(db, table, catalogName, allJobColumnNames, columnNamesToCommit, jobAnalyzeType,
                updateTime, properties, sampledPartitions, fullCoveragePartitions, allPartitionSize,
                collectedPartitionsByColumn, requestedPartitionCountByColumn, dropRecordedPartitions,
                Collections.emptyMap(), refreshAsync);
    }

    // `sampleEstimates`: whole-table values estimated from a sample (see
    // ExternalFullStatisticsCollectJob#getSampleEstimates), recorded on the columns this commit writes.
    void commitExternalColumnStatsMeta(Database db, Table table, String catalogName, List<String> allJobColumnNames,
                                       List<String> columnNamesToCommit, StatsConstants.AnalyzeType jobAnalyzeType,
                                       LocalDateTime updateTime, Map<String, String> properties,
                                       Set<Long> sampledPartitions, Set<Long> fullCoveragePartitions,
                                       int allPartitionSize, Map<String, Set<Long>> collectedPartitionsByColumn,
                                       Map<String, Integer> requestedPartitionCountByColumn,
                                       boolean dropRecordedPartitions,
                                       Map<String, ExternalSampleEstimate> sampleEstimates, boolean refreshAsync) {
        AnalyzeMgr analyzeMgr = GlobalStateMgr.getCurrentState().getAnalyzeMgr();
        // Read-modify-write, serialized against any other job committing metadata for this table: this
        // clones what is there, merges this job's columns into it and writes the result back, and an
        // interleaved commit would drop one of the two sets of columns (see updateExternalBasicStatsMeta).
        analyzeMgr.updateExternalBasicStatsMeta(catalogName, db.getFullName(), table.getName(),
                current -> buildExternalBasicStatsMeta(current, db, table, catalogName, allJobColumnNames,
                        columnNamesToCommit, jobAnalyzeType, updateTime, properties, sampledPartitions,
                        fullCoveragePartitions, allPartitionSize, collectedPartitionsByColumn,
                        requestedPartitionCountByColumn, dropRecordedPartitions, sampleEstimates));
        analyzeMgr.refreshConnectorTableBasicStatisticsCache(catalogName, db.getFullName(), table.getName(),
                columnNamesToCommit, refreshAsync);
    }

    // The metadata this job should leave behind, given whatever is already recorded for the table
    // (`currentMeta`, null when there is none). Pure: it only derives the new value, so the caller can
    // apply it under the commit lock.
    private ExternalBasicStatsMeta buildExternalBasicStatsMeta(
            ExternalBasicStatsMeta currentMeta, Database db, Table table, String catalogName,
            List<String> allJobColumnNames, List<String> columnNamesToCommit,
            StatsConstants.AnalyzeType jobAnalyzeType, LocalDateTime updateTime, Map<String, String> properties,
            Set<Long> sampledPartitions, Set<Long> fullCoveragePartitions, int allPartitionSize,
            Map<String, Set<Long>> collectedPartitionsByColumn,
            Map<String, Integer> requestedPartitionCountByColumn, boolean dropRecordedPartitions,
            Map<String, ExternalSampleEstimate> sampleEstimates) {
        ExternalBasicStatsMeta externalBasicStatsMeta = currentMeta;
        if (externalBasicStatsMeta == null) {
            externalBasicStatsMeta = new ExternalBasicStatsMeta(catalogName, db.getFullName(),
                    table.getName(), Lists.newArrayList(allJobColumnNames), jobAnalyzeType, updateTime, properties);
        } else {
            externalBasicStatsMeta = externalBasicStatsMeta.clone();
            externalBasicStatsMeta.setUpdateTime(updateTime);
            externalBasicStatsMeta.setProperties(properties);
            externalBasicStatsMeta.setAnalyzeType(jobAnalyzeType);
            // set columns to the latest collect job's columns
            externalBasicStatsMeta.setColumns(Lists.newArrayList(allJobColumnNames));
        }

        for (String column : ListUtils.emptyIfNull(columnNamesToCommit)) {
            ColumnStatsMeta existing = externalBasicStatsMeta.getColumnStatsMetaMap().get(column);
            // isFullCoverageByRows: also the SAMPLE entry an incremental FULL run leaves, whose rows likewise
            // still cover what this run missed - and whose update time must not move past the partitions
            // this run failed to refresh, or the next run would not select them again.
            if (collectedPartitionsByColumn.containsKey(column) && existing != null
                    && existing.isFullCoverageByRows()) {
                // This run covered only part of the table for this column, but the column is already recorded
                // as fully collected - and it still is: the rows an earlier complete run wrote for the
                // partitions this run missed are still there, so the whole table is covered, just at mixed
                // freshness. Replacing that with this run's partition set would hand the read path a
                // denominator counting a handful of partitions while the rows it divides span all of them.
                // The job's failure budget does not prevent this: it counts queries across the whole job,
                // while coverage is per column, so a wide table can lose nearly every partition of one column
                // group and still be well inside the budget.
                LOG.info("Keeping FULL statistics metadata for column {} of table {}.{}.{}: this run collected " +
                                "{} of its partitions and the rest are still covered by the previous run",
                        column, catalogName, db.getFullName(), table.getName(),
                        collectedPartitionsByColumn.get(column).size());
                continue;
            }

            // A direct-value column is normally recorded as covering every partition, because that is what its
            // scan does. An entry in collectedPartitionsByColumn says this run did not manage that, and then
            // the measured coverage wins: claiming full coverage for a column that lost partitions would tell
            // the read path to use its row count and NDV as complete, with nothing to correct them.
            // Only when this job did scan every partition for it: a SAMPLE job routes direct-value columns to all
            // partitions (and hands their hashes over as `fullCoveragePartitions`), a FULL commit scanned the
            // whole table; a FULL job that refreshed only some partitions is committed as SAMPLE with no full
            // coverage and must not be promoted back to FULL here.
            boolean isDirectValue = StatisticUtils.isDirectValuePartitionColumn(table, column)
                    && !collectedPartitionsByColumn.containsKey(column)
                    && (jobAnalyzeType == StatsConstants.AnalyzeType.FULL || !fullCoveragePartitions.isEmpty());
            Set<Long> columnSampledPartitions;
            if (isDirectValue) {
                // Full coverage should always just be full coverage - no merging with whatever
                // (necessarily smaller) sampled-partition set a prior, non-eligible-era run recorded.
                columnSampledPartitions = fullCoveragePartitions;
            } else {
                columnSampledPartitions = new HashSet<>(
                        collectedPartitionsByColumn.getOrDefault(column, sampledPartitions));
                if (!dropRecordedPartitions && externalBasicStatsMeta.getColumnStatsMetaMap().containsKey(column)) {
                    columnSampledPartitions.addAll(externalBasicStatsMeta.getColumnStatsMeta(column).
                            getSampledPartitionsHashValue());
                }
            }
            int requestedPartitionCount = requestedPartitionCountByColumn.getOrDefault(column, 0);
            if (isTooSparseToRecord(column, catalogName, db, table, columnSampledPartitions,
                    requestedPartitionCount)) {
                continue;
            }
            StatsConstants.AnalyzeType columnAnalyzeType = isDirectValue ? StatsConstants.AnalyzeType.FULL : jobAnalyzeType;
            ColumnStatsMeta meta = new ColumnStatsMeta(column, columnAnalyzeType, updateTime,
                    columnSampledPartitions, allPartitionSize, requestedPartitionCount);
            ExternalSampleEstimate estimate = sampleEstimates.get(column);
            if (estimate != null) {
                meta.setSampleNdvEstimate(estimate.ndv());
                meta.setSampleRowCountEstimate(estimate.rowCount());
                meta.setSampleNullCountEstimate(estimate.nullCount());
            }
            externalBasicStatsMeta.addColumnStatsMeta(meta);
        }
        // Persist the table UUID (best-effort) so followers can invalidate the connector stats cache
        // during journal replay without resolving external table metadata. If the UUID can't be
        // resolved, leave it null and replay will fall back to the metadata-based path.
        try {
            externalBasicStatsMeta.setTableUUID(table.getUUID());
        } catch (Exception e) {
            LOG.warn("Failed to resolve table UUID for external basic stats meta, table: {}.{}.{}",
                    catalogName, db.getFullName(), table.getName(), e);
        }
        return externalBasicStatsMeta;
    }

    /**
     * Whether a column ended up with too few of its partitions collected for the result to be worth
     * recording. Such a column is left without metadata, which the read path treats as unknown and falls
     * back to the connector's own table metadata for
     * (see connector.statistics.StatisticsUtils#estimateColumnStatistics).
     *
     * <p>That fallback is the better answer at low coverage. Row counts are extrapolated from the
     * partitions collected, so a thin sample still scales to roughly the right number - but NDV is not
     * extrapolated at all, and NDV is what join cardinality estimates are most sensitive to. A column
     * collected from a twentieth of its partitions would hand the optimizer an NDV roughly twenty times
     * too small, presented as fact. The metadata fallback gives an accurate row count and no NDV, and no
     * NDV means a default selectivity rather than a confidently wrong one.
     *
     * <p>Measured against what this collection asked for, not against the table: a sample is not sparse
     * because it is a sample. `requestedPartitionCount` of 0 means the caller did not say, and then this
     * cannot judge and does not.
     */
    private static boolean isTooSparseToRecord(String column, String catalogName, Database db, Table table,
                                               Set<Long> collectedPartitions, int requestedPartitionCount) {
        double floor = Config.connector_table_analyze_min_column_coverage_ratio;
        if (floor <= 0 || requestedPartitionCount <= 0) {
            return false;
        }
        // Partitions collected by an earlier run can outnumber what this one asked for, when the table's
        // partition list has moved on; they still have rows, so that is coverage, just not short coverage.
        double coverage = Math.min(1.0, collectedPartitions.size() * 1.0 / requestedPartitionCount);
        if (coverage >= floor) {
            return false;
        }
        LOG.warn("[ExternalStats] column too sparsely collected to record | catalog={} db={} table={} column={} " +
                        "collected={} requested={} coverage={} floor={}", catalogName, db.getFullName(),
                table.getName(), column, collectedPartitions.size(), requestedPartitionCount, coverage, floor);
        return true;
    }

    public List<TStatisticData> executeStatisticDQL(ConnectContext context, String sql) {
        List<TResultBatch> sqlResult = executeDQL(context, sql);
        try {
            return deserializerStatisticData(sqlResult);
        } catch (TException e) {
            throw new SemanticException(e.getMessage());
        }
    }

    /**
     * In case of INSERT-OVERWRITE, the partition-id would change but the statistics would not. So we need to update
     * the partition id of the statistics. Since PRIMARY-KEY tables doesn't really support update key columns, we
     * choose to copy existing row but change the id of it,  then delete existing row.
     * If the second step failed before finish, the statistics cleanup procedure will handle it.
     */
    public static void overwritePartitionStatistics(ConnectContext context,
                                                    long dbId,
                                                    long tableId,
                                                    long sourcePartition,
                                                    long targetPartition) {
        List<String> sqlList =
                FullStatisticsCollectJob.buildOverwritePartitionSQL(tableId, sourcePartition, targetPartition);

        // copy
        executeDML(context, sqlList.get(0));

        GlobalStateMgr.getCurrentState().getAnalyzeMgr().recordDropPartition(sourcePartition);
        // NOTE: why don't we refresh the statistics cache ?
        // OVERWRITE will create a new partition and delete the existing one, so next time when consulting the stats
        // cache, it would get a cache-miss so reload the cache. and also the cache of deleted partition would be
        // vacuumed by background job. so to conclude we don't need to refresh the stats cache manually
        GlobalStateMgr.getCurrentState().getStatisticStorage().overwritePartitionStatistics(
                tableId, sourcePartition, targetPartition);
    }

    private List<TResultBatch> executeDQL(ConnectContext context, String sql) {
        context.setQueryId(UUIDUtil.genUUID());
        if (Config.enable_print_sql) {
            LOG.info("Begin to execute sql, type: Statistics collect，query id:{}, sql:{}", context.getQueryId(), sql);
        }
        if (FeConstants.enableUnitStatistics) {
            return Collections.emptyList();
        }
        Stopwatch watch = Stopwatch.createStarted();
        StatementBase parsedStmt = SqlParser.parseOneWithStarRocksDialect(sql, context.getSessionVariable());
        ExecPlan execPlan = StatementPlanner.plan(parsedStmt, context, TResultSinkType.STATISTIC);
        StmtExecutor executor = StmtExecutor.newInternalExecutor(context, parsedStmt);
        context.setExecutor(executor);
        context.getSessionVariable().setEnableMaterializedViewRewrite(false);
        Pair<List<TResultBatch>, Status> sqlResult = executor.executeStmtWithExecPlan(context, execPlan);
        if (!sqlResult.second.ok()) {
            String errorMsg = context.getState().getErrorMessage();
            if (Strings.isNullOrEmpty(errorMsg) && executor.getCoordinator() != null) {
                errorMsg = executor.getCoordinator().getExecStatus().getErrorMsg();
            }
            throw new SemanticException("Statistics query fail | Error Message [%s] | QueryId [%s] | SQL [%s]",
                    errorMsg, DebugUtil.printId(context.getQueryId()), sql);
        } else {
            AuditInternalLog.handleInternalLog(AuditInternalLog.InternalType.QUERY, DebugUtil.printId(context.getQueryId()),
                    sql, watch);
            return sqlResult.first;
        }
    }

    private static boolean executeDML(ConnectContext context, String sql) {
        StatementBase parsedStmt;
        // Nested analysis and error reporting must use the internal session, not the caller's catalog or state.
        try (var guard = context.bindScope()) {
            Stopwatch watch = Stopwatch.createStarted();
            parsedStmt = SqlParser.parseOneWithStarRocksDialect(sql, context.getSessionVariable());
            StmtExecutor executor = StmtExecutor.newInternalExecutor(context, parsedStmt);
            context.setExecutor(executor);
            context.setQueryId(UUIDUtil.genUUID());
            executor.execute();
            AuditInternalLog.handleInternalLog(AuditInternalLog.InternalType.DML, DebugUtil.printId(context.getQueryId()),
                    sql, watch);
            return true;
        } catch (Exception e) {
            LOG.warn("statistic DML fail | {} | SQL {}", DebugUtil.printId(context.getQueryId()), sql, e);
            return false;
        }
    }
}
