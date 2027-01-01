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

package com.starrocks.sql.optimizer.statistics;

import com.github.benmanes.caffeine.cache.AsyncCacheLoader;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.Weigher;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.connector.statistics.ConnectorColumnStatsCacheLoader;
import com.starrocks.connector.statistics.ConnectorHistogramColumnStatsCacheLoader;
import com.starrocks.connector.statistics.ConnectorPartitionSummary;
import com.starrocks.connector.statistics.ConnectorTableColumnKey;
import com.starrocks.connector.statistics.ConnectorTableColumnStats;
import com.starrocks.connector.statistics.StatisticsUtils;
import com.starrocks.memory.MemoryTrackable;
import com.starrocks.memory.estimate.Estimator;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.statistic.ExternalBasicStatsMeta;
import com.starrocks.statistic.StatisticUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static com.starrocks.metric.MetricRepo.SYNC_STATS_LOAD_BUDGET_EXHAUSTED_TOTAL;

public class CachedStatisticStorage implements StatisticStorage, MemoryTrackable {
    private static final Logger LOG = LogManager.getLogger(CachedStatisticStorage.class);

    // Target partition/column rows per explicit refresh query. A single column can exceed this target.
    private static final int PARTITION_STATS_REFRESH_BATCH_ROWS = 100_000;
    private static final int PARTITION_STATS_REFRESH_BATCH_COLUMNS = 32;

    private final Executor statsCacheRefresherExecutor =
            ThreadPoolManager.newDaemonFixedThreadPoolWithUnboundedQueue(Config.statistic_cache_thread_pool_size,
                    "stats-cache-refresher", true);

    AsyncLoadingCache<TableStatsCacheKey, Optional<Long>> tableStatsCache =
            createAsyncLoadingCache(new TableStatsCacheLoader());

    AsyncLoadingCache<ColumnStatsCacheKey, Optional<ColumnStatistic>> columnStatistics =
            createAsyncLoadingCache(new ColumnBasicStatsCacheLoader());

    AsyncLoadingCache<ColumnStatsCacheKey, Optional<PartitionStats>> partitionStatistics =
            createAsyncLoadingCache(new PartitionStatsCacheLoader());

    // An entry weighs 1 plus 1 per KB of its per-partition summary, so the summaries share the entry budget
    // instead of multiplying it (a summary of 100k partitions is ~4 MB, 4k entries: ~100 MB at the default size).
    AsyncLoadingCache<ConnectorTableColumnKey, Optional<ConnectorTableColumnStats>> connectorTableCachedStatistics =
            createAsyncLoadingCache(new ConnectorColumnStatsCacheLoader(), (key, value) -> {
                ConnectorPartitionSummary summary = value.map(ConnectorTableColumnStats::getPartitionSummary)
                        .orElse(null);
                return summary == null ? 1 : (int) Math.min(Integer.MAX_VALUE, 1L + summary.cacheWeight());
            });

    AsyncLoadingCache<ColumnStatsCacheKey, Optional<Histogram>> histogramCache =
            createAsyncLoadingCache(new ColumnHistogramStatsCacheLoader());

    AsyncLoadingCache<ConnectorTableColumnKey, Optional<Histogram>> connectorHistogramCache =
            createAsyncLoadingCache(new ConnectorHistogramColumnStatsCacheLoader());

    AsyncLoadingCache<Long, Optional<MultiColumnCombinedStatistics>> multiColumnStats =
            createAsyncLoadingCache(new MultiColumnCombinedStatsCacheLoader());

    @Override
    public Map<Long, Optional<Long>> getTableStatistics(Long tableId, Collection<Partition> partitions) {
        // get Statistics Table column info, just return default column statistics
        if (StatisticUtils.statisticTableBlackListCheck(tableId)) {
            return partitions.stream().collect(Collectors.toMap(Partition::getId, p -> Optional.empty()));
        }

        List<TableStatsCacheKey> keys = partitions.stream().map(p -> new TableStatsCacheKey(tableId, p.getId()))
                .collect(Collectors.toList());

        try {
            CompletableFuture<Map<TableStatsCacheKey, Optional<Long>>> result = tableStatsCache.getAll(keys);
            waitForStatsFutureIfWaitEnabled(result, () -> "tableId: %s".formatted(tableId));
            if (result.isDone()) {
                Map<TableStatsCacheKey, Optional<Long>> data = result.get();
                return keys.stream().collect(Collectors.toMap(TableStatsCacheKey::getPartitionId,
                        k -> data.getOrDefault(k, Optional.empty())));
            }
            // Some partitions are still loading. Keep the ones already loaded instead of discarding them all.
            return getLoadedTableStatistics(keys);
        } catch (InterruptedException e) {
            LOG.warn("Failed to execute tableStatsCache.getAll", e);
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            LOG.warn("Faied to execute tableStatsCache.getAll", e);
        }
        return partitions.stream().collect(Collectors.toMap(Partition::getId, p -> Optional.empty()));
    }

    /**
     * The row counts of the partitions whose load has completed. A partition that is still loading, is not cached,
     * or failed to load is left out: absent means not loaded yet, while Optional.empty() means loaded but without
     * statistics. Reads through asMap() so that it neither counts as a cache hit or miss nor loads again.
     */
    private Map<Long, Optional<Long>> getLoadedTableStatistics(List<TableStatsCacheKey> keys) {
        Map<TableStatsCacheKey, CompletableFuture<Optional<Long>>> cached = tableStatsCache.asMap();
        Map<Long, Optional<Long>> loaded = new HashMap<>();
        for (TableStatsCacheKey key : keys) {
            CompletableFuture<Optional<Long>> future = cached.get(key);
            if (future == null || !future.isDone() || future.isCompletedExceptionally()) {
                continue;
            }
            Optional<Long> rowCount = future.getNow(null);
            if (rowCount != null) {
                loaded.put(key.getPartitionId(), rowCount);
            }
        }
        return loaded;
    }

    /**
     * Applies an explicit refresh to {@code cache}. The loaded values replace the old ones; a requested key that is
     * missing from the result (the loader could not load it, e.g. before the FE is ready) or a failed load invalidates
     * the old value instead of leaving it in place as if it were current, so the next access loads it again.
     */
    private static <K, V> CompletableFuture<Void> applyRefresh(AsyncLoadingCache<K, V> cache, List<K> keys,
                                                               CompletableFuture<Map<K, V>> future) {
        return future.handle((result, e) -> {
            if (e != null || result == null) {
                cache.synchronous().invalidateAll(keys);
                return null;
            }
            cache.synchronous().putAll(result);
            if (result.size() < keys.size()) {
                cache.synchronous().invalidateAll(
                        keys.stream().filter(key -> !result.containsKey(key)).collect(Collectors.toList()));
            }
            return null;
        });
    }

    @Override
    public void refreshTableStatistic(Table table, boolean isSync) {
        List<TableStatsCacheKey> statsCacheKeyList = new ArrayList<>();
        for (Partition partition : table.getPartitions()) {
            statsCacheKeyList.add(new TableStatsCacheKey(table.getId(), partition.getId()));
        }

        refreshTableStatisticKeys(statsCacheKeyList, isSync);
    }

    @Override
    public void refreshTableStatistic(Table table, List<Long> partitions, boolean isSync) {
        if (partitions == null) {
            refreshTableStatistic(table, isSync);
            return;
        }
        List<TableStatsCacheKey> keys = new ArrayList<>(partitions.size());
        for (Long id : partitions) {
            if (id != null && table.getPartition(id) != null &&
                    !(table instanceof OlapTable olap && olap.isTempPartition(id))) {
                keys.add(new TableStatsCacheKey(table.getId(), id));
            }
        }
        refreshTableStatisticKeys(keys, isSync);
    }

    private void refreshTableStatisticKeys(List<TableStatsCacheKey> statsCacheKeyList, boolean isSync) {
        if (statsCacheKeyList.isEmpty()) {
            return;
        }
        try {
            TableStatsCacheLoader loader = new TableStatsCacheLoader();
            CompletableFuture<Map<TableStatsCacheKey, Optional<Long>>> future = loader.asyncLoadAll(statsCacheKeyList,
                    statsCacheRefresherExecutor);
            CompletableFuture<Void> applied = applyRefresh(tableStatsCache, statsCacheKeyList, future);
            if (isSync) {
                applied.get();
            }
        } catch (InterruptedException e) {
            LOG.warn("Failed to execute refreshTableStatistic", e);
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            LOG.warn("Failed to execute refreshTableStatistic", e);
        }
    }

    @Override
    public void refreshColumnStatistics(Table table, List<String> columns, boolean isSync) {
        Preconditions.checkState(table != null);

        // get Statistics Table column info, just return default column statistics
        if (StatisticUtils.statisticTableBlackListCheck(table.getId()) ||
                !StatisticUtils.checkStatisticTableStateNormal()) {
            return;
        }

        List<ColumnStatsCacheKey> cacheKeys = new ArrayList<>();
        long tableId = table.getId();
        for (String column : columns) {
            cacheKeys.add(new ColumnStatsCacheKey(tableId, column));
        }

        try {
            ColumnBasicStatsCacheLoader loader = new ColumnBasicStatsCacheLoader();
            CompletableFuture<Map<ColumnStatsCacheKey, Optional<ColumnStatistic>>> future =
                    loader.asyncLoadAll(cacheKeys, statsCacheRefresherExecutor);
            CompletableFuture<Void> applied = applyRefresh(columnStatistics, cacheKeys, future);
            if (isSync) {
                applied.get();
            }
        } catch (Exception e) {
            LOG.warn("Failed to refresh getColumnStatistics", e);
        }
        refreshCachedPartitionStatistics(table, cacheKeys, isSync);
    }

    private void refreshCachedPartitionStatistics(Table table, List<ColumnStatsCacheKey> cacheKeys, boolean isSync) {
        // Recollecting a column also changes its partition NDV and null fraction. Include in-flight loads,
        // which the synchronous view hides, so they cannot later cache pre-collection statistics.
        // Inspect the async map without recording hits/misses or loading cold, analyzed columns.
        List<ColumnStatsCacheKey> cachedKeys = cacheKeys.stream().filter(partitionStatistics.asMap()::containsKey)
                .collect(Collectors.toList());
        if (cachedKeys.isEmpty()) {
            return;
        }
        try {
            PartitionStatsCacheLoader loader = new PartitionStatsCacheLoader();
            long partitionCount = Math.max(1L, table.getPartitions().size());
            int batchSize = (int) Math.max(1L, Math.min(PARTITION_STATS_REFRESH_BATCH_COLUMNS,
                    PARTITION_STATS_REFRESH_BATCH_ROWS / partitionCount));
            LOG.debug("Refresh cached partition statistics, tableId: {}, cachedColumns: {}, partitions: {}, batchColumns: {}",
                    table.getId(), cachedKeys.size(), partitionCount, batchSize);
            CompletableFuture<Void> applied = CompletableFuture.completedFuture(null);
            for (List<ColumnStatsCacheKey> batch : Lists.partition(cachedKeys, batchSize)) {
                // Publish each batch before loading the next. Carry only completion, not all replacement maps.
                applied = applied.thenCompose(ignored -> refreshPartitionStatisticsBatch(loader, batch));
            }
            if (isSync) {
                applied.get();
            }
        } catch (InterruptedException e) {
            LOG.warn("Failed to refresh partition statistics", e);
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            LOG.warn("Failed to refresh partition statistics", e);
        }
    }

    private CompletableFuture<Void> refreshPartitionStatisticsBatch(PartitionStatsCacheLoader loader,
                                                                     List<ColumnStatsCacheKey> batch) {
        // A queued batch may have been invalidated or evicted while the preceding batch was loading.
        List<ColumnStatsCacheKey> cachedKeys = batch.stream().filter(partitionStatistics.asMap()::containsKey)
                .collect(Collectors.toList());
        if (cachedKeys.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Map<ColumnStatsCacheKey, Optional<PartitionStats>>> future;
        try {
            future = loader.asyncLoadAll(cachedKeys, statsCacheRefresherExecutor);
        } catch (Exception e) {
            LOG.warn("Failed to refresh partition statistics, tableId: {}, columns: {}",
                    cachedKeys.get(0).tableId, cachedKeys.size(), e);
            future = CompletableFuture.failedFuture(e);
        }
        return applyRefresh(partitionStatistics, cachedKeys, future);
    }

    @Override
    public void refreshHistogramStatistics(Table table, List<String> columns, boolean isSync) {
        Preconditions.checkState(table != null);

        if (StatisticUtils.statisticTableBlackListCheck(table.getId()) ||
                !StatisticUtils.checkStatisticTableStateNormal()) {
            return;
        }

        List<ColumnStatsCacheKey> cacheKeys = new ArrayList<>();
        long tableId = table.getId();
        for (String column : columns) {
            cacheKeys.add(new ColumnStatsCacheKey(tableId, column));
        }

        try {
            ColumnHistogramStatsCacheLoader loader = new ColumnHistogramStatsCacheLoader();
            CompletableFuture<Map<ColumnStatsCacheKey, Optional<Histogram>>> future =
                    loader.asyncLoadAll(cacheKeys, statsCacheRefresherExecutor);
            CompletableFuture<Void> applied = applyRefresh(histogramCache, cacheKeys, future);
            if (isSync) {
                applied.get();
            }
        } catch (Exception e) {
            LOG.warn("Failed to refresh histogram", e);
        }
    }

    @Override
    public List<ConnectorTableColumnStats> getConnectorTableStatistics(Table table, List<String> columns) {
        return getConnectorTableStatistics(table, columns, true);
    }

    @Override
    public List<ConnectorTableColumnStats> getConnectorTableStatistics(Table table, List<String> columns,
                                                                       boolean queryTriggerAnalyzeEnabled) {
        Preconditions.checkState(table != null);

        // A table ANALYZE cannot collect (JDBC, ...) never has stored column statistics. Looking them up
        // anyway fails in the loader (StatisticsUtils.getTableByUUID rejects a JDBC table's 3-part UUID)
        // with an IllegalStateException per planning.
        if (!table.isNativeTableOrMaterializedView() && !table.isAnalyzableExternalTable()) {
            return getDefaultConnectorTableStatistics(columns);
        }

        // get Statistics Table column info, just return default column statistics
        if (StatisticUtils.statisticTableBlackListCheck(table.getId())) {
            return getDefaultConnectorTableStatistics(columns);
        }

        if (!StatisticUtils.checkStatisticTableStateNormal()) {
            return getDefaultConnectorTableStatistics(columns);
        }

        List<ConnectorTableColumnKey> cacheKeys = new ArrayList<>();
        for (String column : columns) {
            cacheKeys.add(new ConnectorTableColumnKey(table.getUUID(), column));
        }

        try {
            CompletableFuture<Map<ConnectorTableColumnKey, Optional<ConnectorTableColumnStats>>> result =
                    connectorTableCachedStatistics.getAll(cacheKeys);

            SessionVariable sessionVariable = ConnectContext.get() == null ?
                    GlobalStateMgr.getCurrentState().getVariableMgr().newSessionVariable() :
                    ConnectContext.get().getSessionVariable();
            // Decided here, on the query's thread: the callback runs on the refresher's, which has no
            // ConnectContext, and possibly after the statement has moved on to its next optimization.
            boolean triggerAnalyze = queryTriggerAnalyzeEnabled && sessionVariable.isEnableQueryTriggerAnalyze();
            result.whenCompleteAsync((res, e) -> {
                if (e != null) {
                    LOG.warn("Get connector table column statistics filed, exception: ", e);
                    return;
                }
                // Followers too: the manager forwards their requests to the leader, which runs the analyze.
                if (triggerAnalyze) {
                    GlobalStateMgr.getCurrentState().getConnectorTableTriggerAnalyzeMgr().checkAndUpdateTableStats(res);
                }
            }, statsCacheRefresherExecutor);
            if (result.isDone()) {
                List<ConnectorTableColumnStats> columnStatistics = new ArrayList<>();
                Map<ConnectorTableColumnKey, Optional<ConnectorTableColumnStats>> realResult;
                realResult = result.get();
                // Looked up on the first column that has statistics and shared by the rest: it rebuilds the
                // table, so doing it per column made planning quadratic in the column count.
                ExternalBasicStatsMeta basicStatsMeta = null;
                boolean basicStatsMetaResolved = false;
                for (String column : columns) {
                    Optional<ConnectorTableColumnStats> columnStatistic =
                            realResult.getOrDefault(new ConnectorTableColumnKey(table.getUUID(), column),
                                    Optional.empty());
                    if (columnStatistic.isPresent()) {
                        if (!basicStatsMetaResolved) {
                            basicStatsMeta = StatisticsUtils.getExternalBasicStatsMeta(table);
                            basicStatsMetaResolved = true;
                        }
                        columnStatistics.add(StatisticsUtils.estimateColumnStatistics(table, column,
                                columnStatistic.get(), basicStatsMeta));
                    } else {
                        columnStatistics.add(ConnectorTableColumnStats.unknown());
                    }
                }
                return columnStatistics;
            } else {
                return getDefaultConnectorTableStatistics(columns);
            }
        } catch (Exception e) {
            LOG.warn("Failed to execute connectorTableCachedStatistics.getAll", e);
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return getDefaultConnectorTableStatistics(columns);
        }
    }

    @Override
    public List<ConnectorTableColumnStats> getConnectorTableStatisticsSync(Table table, List<String> columns) {
        Preconditions.checkState(table != null);

        if (!table.isNativeTableOrMaterializedView() && !table.isAnalyzableExternalTable()) {
            return getDefaultConnectorTableStatistics(columns);
        }

        if (!StatisticUtils.checkStatisticTableStateNormal()) {
            return getDefaultConnectorTableStatistics(columns);
        }

        List<ConnectorTableColumnKey> cacheKeys = new ArrayList<>();
        for (String column : columns) {
            cacheKeys.add(new ConnectorTableColumnKey(table.getUUID(), column));
        }

        try {
            Map<ConnectorTableColumnKey, Optional<ConnectorTableColumnStats>> result =
                    connectorTableCachedStatistics.synchronous().getAll(cacheKeys);
            List<ConnectorTableColumnStats> columnStatistics = new ArrayList<>();

            for (String column : columns) {
                Optional<ConnectorTableColumnStats> columnStatistic =
                        result.getOrDefault(new ConnectorTableColumnKey(table.getUUID(), column), Optional.empty());
                if (columnStatistic.isPresent()) {
                    columnStatistics.add(columnStatistic.get());
                } else {
                    columnStatistics.add(ConnectorTableColumnStats.unknown());
                }
            }
            return columnStatistics;
        } catch (Exception e) {
            LOG.warn("Failed to execute getConnectorTableStatisticsSync", e);
            return getDefaultConnectorTableStatistics(columns);
        }
    }

    @Override
    public void expireConnectorTableColumnStatistics(Table table, List<String> columns) {
        if (table == null || columns == null) {
            return;
        }
        List<ConnectorTableColumnKey> allKeys = Lists.newArrayList();
        for (String column : columns) {
            ConnectorTableColumnKey key = new ConnectorTableColumnKey(table.getUUID(), column);
            allKeys.add(key);
        }
        connectorTableCachedStatistics.synchronous().invalidateAll(allKeys);
    }

    @Override
    public void invalidateConnectorTableColumnStatistics(String tableUUID, List<String> columns) {
        if (tableUUID == null || tableUUID.isEmpty() || columns == null) {
            return;
        }
        List<ConnectorTableColumnKey> allKeys = columns.stream()
                .map(column -> new ConnectorTableColumnKey(tableUUID, column))
                .collect(Collectors.toList());
        connectorTableCachedStatistics.synchronous().invalidateAll(allKeys);
    }

    @Override
    public void refreshConnectorTableColumnStatistics(Table table, List<String> columns, boolean isSync) {
        Preconditions.checkState(table != null);
        List<ConnectorTableColumnKey> cacheKeys = new ArrayList<>();
        for (String column : columns) {
            cacheKeys.add(new ConnectorTableColumnKey(table.getUUID(), column));
        }

        if (!GlobalStateMgr.getCurrentState().isReady()) {
            // The loader cannot query before ready (e.g. journal replay at startup, or a lagging follower).
            // Drop the old values so they are not served as current, and let the next access reload them.
            connectorTableCachedStatistics.synchronous().invalidateAll(cacheKeys);
            return;
        }

        if (!StatisticUtils.checkStatisticTableStateNormal()) {
            return;
        }

        try {
            ConnectorColumnStatsCacheLoader loader = new ConnectorColumnStatsCacheLoader();
            CompletableFuture<Map<ConnectorTableColumnKey, Optional<ConnectorTableColumnStats>>> future =
                    loader.asyncLoadAll(cacheKeys, statsCacheRefresherExecutor);
            CompletableFuture<Void> applied = applyRefresh(connectorTableCachedStatistics, cacheKeys, future);
            if (isSync) {
                applied.get();
            }
        } catch (Exception e) {
            LOG.warn("Failed to refresh getConnectorTableStatistics", e);
        }
    }

    @Override
    public ColumnStatistic getColumnStatistic(Table table, String column) {
        Preconditions.checkState(table != null);

        // get Statistics Table column info, just return default column statistics
        if (StatisticUtils.statisticTableBlackListCheck(table.getId())) {
            return ColumnStatistic.unknown();
        }

        if (!StatisticUtils.checkStatisticTableStateNormal()) {
            return ColumnStatistic.unknown();
        }
        try {
            CompletableFuture<Optional<ColumnStatistic>> result =
                    columnStatistics.get(new ColumnStatsCacheKey(table.getId(), column));
            waitForStatsFutureIfWaitEnabled(result, () -> "tableId: %s, column: %s".formatted(table.getId(), column));
            if (result.isDone()) {
                Optional<ColumnStatistic> realResult;
                realResult = result.get();
                return realResult.orElseGet(ColumnStatistic::unknown);
            } else {
                return ColumnStatistic.unknown();
            }
        } catch (Exception e) {
            LOG.warn("Failed to execute getColumnStatistic", e);
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return ColumnStatistic.unknown();
        }
    }

    // ColumnStatistic List sequence is guaranteed to be consistent with Columns
    @Override
    public List<ColumnStatistic> getColumnStatistics(Table table, List<String> columns) {
        Preconditions.checkState(table != null);

        // get Statistics Table column info, just return default column statistics
        if (StatisticUtils.statisticTableBlackListCheck(table.getId())) {
            return getDefaultColumnStatisticList(columns);
        }

        if (!StatisticUtils.checkStatisticTableStateNormal()) {
            return getDefaultColumnStatisticList(columns);
        }

        List<ColumnStatsCacheKey> cacheKeys = new ArrayList<>();
        long tableId = table.getId();
        for (String column : columns) {
            cacheKeys.add(new ColumnStatsCacheKey(tableId, column));
        }

        try {
            CompletableFuture<Map<ColumnStatsCacheKey, Optional<ColumnStatistic>>> result =
                    columnStatistics.getAll(cacheKeys);

            waitForStatsFutureIfWaitEnabled(result, () -> "tableId: %s, columns: [%s]".formatted(table.getId(),
                    stringifyColumnCacheKeys(cacheKeys)));
            if (result.isDone()) {
                List<ColumnStatistic> columnStatistics = new ArrayList<>();
                Map<ColumnStatsCacheKey, Optional<ColumnStatistic>> realResult;
                realResult = result.get();
                for (String column : columns) {
                    Optional<ColumnStatistic> columnStatistic =
                            realResult.getOrDefault(new ColumnStatsCacheKey(tableId, column), Optional.empty());
                    if (columnStatistic.isPresent()) {
                        columnStatistics.add(columnStatistic.get());
                    } else {
                        columnStatistics.add(ColumnStatistic.unknown());
                    }
                }
                return columnStatistics;
            } else {
                return getDefaultColumnStatisticList(columns);
            }
        } catch (Exception e) {
            LOG.warn("Failed to execute getColumnStatistics", e);
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return getDefaultColumnStatisticList(columns);
        }
    }

    /**
     *
     */
    @VisibleForTesting
    public Map<String, PartitionStats> getColumnNDVForPartitions(Table table, List<String> columns) {

        List<ColumnStatsCacheKey> cacheKeys = columns.stream()
                .map(column -> new ColumnStatsCacheKey(table.getId(), column)).toList();

        try {
            CompletableFuture<Map<ColumnStatsCacheKey, Optional<PartitionStats>>> resultFuture =
                    partitionStatistics.getAll(cacheKeys);
            waitForStatsFutureIfWaitEnabled(resultFuture, () -> "tableId: %s, columns: [%s]".formatted(table.getId(),
                    stringifyColumnCacheKeys(cacheKeys)));

            if (resultFuture.isDone()) {
                Map<ColumnStatsCacheKey, Optional<PartitionStats>> result = resultFuture.get();

                Map<String, PartitionStats> columnStatistics = Maps.newHashMap();
                result.forEach((k, v) ->
                        v.ifPresent(partitionStats -> columnStatistics.put(k.column, partitionStats)));
                return columnStatistics;
            }
            return Collections.emptyMap();
        } catch (InterruptedException e) {
            LOG.warn("Get partition NDV interrupted", e);
            Thread.currentThread().interrupt();
            return Collections.emptyMap();
        } catch (Exception e) {
            LOG.warn("Get partition NDV failed", e);
            return Collections.emptyMap();
        }
    }

    /**
     * We don't really maintain all statistics for partition, as most of them are not necessary.
     * Currently, the only partition-level statistics is DistinctCount, which may differs a lot among partitions
     */
    @Override
    public Map<Long, List<ColumnStatistic>> getColumnStatisticsOfPartitionLevel(Table table, List<Long> partitions,
                                                                                List<String> columns) {

        Preconditions.checkState(table != null);

        // get Statistics Table column info, just return default column statistics
        if (StatisticUtils.statisticTableBlackListCheck(table.getId())) {
            return null;
        }
        if (!StatisticUtils.checkStatisticTableStateNormal()) {
            return null;
        }

        List<ColumnStatistic> columnStatistics = getColumnStatistics(table, columns);
        Map<String, PartitionStats> columnNDVForPartitions = getColumnNDVForPartitions(table, columns);
        if (MapUtils.isEmpty(columnNDVForPartitions)) {
            return null;
        }

        Map<Long, List<ColumnStatistic>> result = Maps.newHashMap();
        for (long partition : partitions) {
            List<ColumnStatistic> newStatistics = Lists.newArrayList();
            for (int i = 0; i < columns.size(); i++) {
                ColumnStatistic columnStatistic = columnStatistics.get(i);
                PartitionStats partitionStats = columnNDVForPartitions.get(columns.get(i));
                if (partitionStats == null) {
                    // some of the columns miss statistics
                    return null;
                }
                if (!partitionStats.getDistinctCount().containsKey(partition)) {
                    // some of the partitions miss statistics
                    return null;
                }
                double distinctCount = partitionStats.getDistinctCount().get(partition);
                double nullFraction = partitionStats.getNullFraction().get(partition);
                ColumnStatistic newStats = ColumnStatistic.buildFrom(columnStatistic)
                        .setDistinctValuesCount(distinctCount)
                        .setNullsFraction(nullFraction).build();
                newStatistics.add(newStats);
            }
            result.put(partition, newStatistics);
        }
        return result;
    }

    @Override
    public void expireTableAndColumnStatistics(Table table, List<String> columns) {
        List<TableStatsCacheKey> tableStatsCacheKeys = Lists.newArrayList();
        for (Partition partition : table.getPartitions()) {
            tableStatsCacheKeys.add(new TableStatsCacheKey(table.getId(), partition.getId()));
        }
        tableStatsCache.synchronous().invalidateAll(tableStatsCacheKeys);

        if (columns == null) {
            return;
        }
        List<ColumnStatsCacheKey> allKeys = Lists.newArrayList();
        for (String column : columns) {
            ColumnStatsCacheKey key = new ColumnStatsCacheKey(table.getId(), column);
            allKeys.add(key);
        }
        columnStatistics.synchronous().invalidateAll(allKeys);
        partitionStatistics.synchronous().invalidateAll(allKeys);
    }

    @Override
    public void addColumnStatistic(Table table, String column, ColumnStatistic columnStatistic) {
        this.columnStatistics.synchronous()
                .put(new ColumnStatsCacheKey(table.getId(), column), Optional.of(columnStatistic));
    }

    @Override
    public void addHistogramStatistics(Table table, String column, Histogram histogram) {
        this.histogramCache.synchronous()
                .put(new ColumnStatsCacheKey(table.getId(), column), Optional.of(histogram));
    }

    @Override
    public Map<String, Histogram> getHistogramStatistics(Table table, List<String> columns) {
        Preconditions.checkState(table != null);

        // Skip loading histogram statistics when we are inside a statistics-collect connection
        // (recursion guard) or when the target is a statistics-internal table, or when the
        // statistics tables are not in a healthy state. Without this guard a histogram-collect
        // INSERT that holds the histogram_statistics READ lock would synchronously load the
        // histogram of its own source table, and that loader re-acquires the histogram_statistics
        // READ lock -> self-deadlock. This mirrors the guard already present in getColumnStatistics.
        if (StatisticUtils.statisticTableBlackListCheck(table.getId())) {
            return Maps.newHashMap();
        }
        if (!StatisticUtils.checkStatisticTableStateNormal()) {
            return Maps.newHashMap();
        }

        List<String> columnHasHistogram = new ArrayList<>();
        for (String columnName : columns) {
            if (GlobalStateMgr.getCurrentState().getAnalyzeMgr().getHistogramStatsMetaMap()
                    .get(new Pair<>(table.getId(), columnName)) != null) {
                columnHasHistogram.add(columnName);
            }
        }

        List<ColumnStatsCacheKey> cacheKeys = new ArrayList<>();
        long tableId = table.getId();
        for (String columnName : columnHasHistogram) {
            cacheKeys.add(new ColumnStatsCacheKey(tableId, columnName));
        }

        try {
            CompletableFuture<Map<ColumnStatsCacheKey, Optional<Histogram>>> result = histogramCache.getAll(cacheKeys);
            waitForStatsFutureIfWaitEnabled(result, () -> "tableId: %s, columns: [%s]".formatted(tableId,
                    stringifyColumnCacheKeys(cacheKeys)));
            if (result.isDone()) {
                Map<ColumnStatsCacheKey, Optional<Histogram>> realResult;
                realResult = result.get();

                Map<String, Histogram> histogramStats = new HashMap<>();
                for (String columnName : columns) {
                    Optional<Histogram> histogramStatistics =
                            realResult.getOrDefault(new ColumnStatsCacheKey(tableId, columnName), Optional.empty());
                    histogramStatistics.ifPresent(histogram -> histogramStats.put(columnName, histogram));
                }
                return histogramStats;
            } else {
                return Maps.newHashMap();
            }
        } catch (Exception e) {
            LOG.warn("Failed to execute getHistogramStatistics", e);
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return Maps.newHashMap();
        }
    }

    @Override
    public Map<String, Histogram> getConnectorHistogramStatistics(Table table, List<String> columns) {
        Preconditions.checkState(table != null);
        if (!table.isNativeTableOrMaterializedView() && !table.isAnalyzableExternalTable()) {
            return Maps.newHashMap();
        }

        List<ConnectorTableColumnKey> cacheKeys = new ArrayList<>();
        for (String columnName : columns) {
            cacheKeys.add(new ConnectorTableColumnKey(table.getUUID(), columnName));
        }

        try {
            CompletableFuture<Map<ConnectorTableColumnKey, Optional<Histogram>>> result =
                    connectorHistogramCache.getAll(cacheKeys);
            if (result.isDone()) {
                Map<ConnectorTableColumnKey, Optional<Histogram>> realResult = result.get();

                Map<String, Histogram> histogramStats = Maps.newHashMap();
                for (String columnName : columns) {
                    Optional<Histogram> histogramStatistics =
                            realResult.getOrDefault(new ConnectorTableColumnKey(table.getUUID(), columnName), Optional.empty());
                    histogramStatistics.ifPresent(histogram -> histogramStats.put(columnName, histogram));
                }
                return histogramStats;
            } else {
                return Maps.newHashMap();
            }
        } catch (Exception e) {
            LOG.warn("Failed to execute getConnectorHistogramStatistics", e);
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return Maps.newHashMap();
        }
    }

    @Override
    public void expireHistogramStatistics(Long tableId, List<String> columns) {
        Preconditions.checkNotNull(columns);

        List<ColumnStatsCacheKey> allKeys = Lists.newArrayList();
        for (String column : columns) {
            ColumnStatsCacheKey key = new ColumnStatsCacheKey(tableId, column);
            allKeys.add(key);
        }
        histogramCache.synchronous().invalidateAll(allKeys);
    }

    @Override
    public void expireConnectorHistogramStatistics(Table table, List<String> columns) {
        if (table == null || columns == null) {
            return;
        }
        List<ConnectorTableColumnKey> allKeys = Lists.newArrayList();
        for (String column : columns) {
            ConnectorTableColumnKey key = new ConnectorTableColumnKey(table.getUUID(), column);
            allKeys.add(key);
        }
        connectorHistogramCache.synchronous().invalidateAll(allKeys);
    }

    @Override
    public void invalidateConnectorHistogramStatistics(String tableUUID, List<String> columns) {
        if (tableUUID == null || tableUUID.isEmpty() || columns == null) {
            return;
        }
        List<ConnectorTableColumnKey> allKeys = columns.stream()
                .map(column -> new ConnectorTableColumnKey(tableUUID, column))
                .collect(Collectors.toList());
        connectorHistogramCache.synchronous().invalidateAll(allKeys);
    }

    private List<ColumnStatistic> getDefaultColumnStatisticList(List<String> columns) {
        List<ColumnStatistic> columnStatisticList = new ArrayList<>();
        for (int i = 0; i < columns.size(); ++i) {
            columnStatisticList.add(ColumnStatistic.unknown());
        }
        return columnStatisticList;
    }

    private List<ConnectorTableColumnStats> getDefaultConnectorTableStatistics(List<String> columns) {
        List<ConnectorTableColumnStats> connectorTableColumnStatsList = new ArrayList<>();
        for (int i = 0; i < columns.size(); ++i) {
            connectorTableColumnStatsList.add(ConnectorTableColumnStats.unknown());
        }
        return connectorTableColumnStatsList;
    }

    public MultiColumnCombinedStatistics getMultiColumnCombinedStatistics(Long tableId) {
        if (StatisticUtils.statisticTableBlackListCheck(tableId) ||
                !StatisticUtils.checkStatisticTableStateNormal()) {
            return MultiColumnCombinedStatistics.EMPTY;
        }

        try {
            CompletableFuture<Optional<MultiColumnCombinedStatistics>> result = multiColumnStats.get(tableId);
            waitForStatsFutureIfWaitEnabled(result, () -> "tableId: %s".formatted(tableId));
            if (result.isDone()) {
                Optional<MultiColumnCombinedStatistics> data = result.get();
                return data.orElse(MultiColumnCombinedStatistics.EMPTY);
            }
        } catch (InterruptedException e) {
            LOG.warn("Failed to execute tableStatsCache.getAll", e);
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            LOG.warn("Faied to execute tableStatsCache.getAll", e);
        }
        return MultiColumnCombinedStatistics.EMPTY;
    }

    @Override
    public void refreshMultiColumnStatistics(Long tableId, boolean isSync) {
        try {
            if (StatisticUtils.statisticTableBlackListCheck(tableId) ||
                    !StatisticUtils.checkStatisticTableStateNormal()) {
                return;
            }

            MultiColumnCombinedStatsCacheLoader loader = new MultiColumnCombinedStatsCacheLoader();
            CompletableFuture<Optional<MultiColumnCombinedStatistics>> future =
                    loader.asyncLoad(tableId, statsCacheRefresherExecutor);
            CompletableFuture<Void> applied = future.handle((res, e) -> {
                // A failed refresh must not leave the old value in place as if it were current.
                if (e != null || res == null) {
                    multiColumnStats.synchronous().invalidate(tableId);
                } else {
                    multiColumnStats.synchronous().put(tableId, res);
                }
                return null;
            });
            if (isSync) {
                applied.get();
            }
        } catch (InterruptedException e) {
            LOG.warn("Failed to execute refresh multi-column combined statistics", e);
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            LOG.warn("Failed to execute refresh multi-column combined statistics", e);
        }
    }

    public void expireMultiColumnStatistics(Long tableId) {
        Preconditions.checkNotNull(tableId);
        multiColumnStats.synchronous().invalidate(tableId);
    }

    @Override
    public long estimateSize() {
        return Estimator.estimate(tableStatsCache.synchronous().asMap(), 20) +
                Estimator.estimate(columnStatistics.synchronous().asMap(), 20) +
                Estimator.estimate(partitionStatistics.synchronous().asMap(), 20) +
                Estimator.estimate(histogramCache.synchronous().asMap(), 20) +
                Estimator.estimate(connectorTableCachedStatistics.synchronous().asMap(), 20) +
                Estimator.estimate(connectorHistogramCache.synchronous().asMap(), 20) +
                Estimator.estimate(multiColumnStats.synchronous().asMap(), 20);
    }

    @Override
    public Map<String, Long> estimateCount() {
        return ImmutableMap.<String, Long>builder()
                .put("TableStats", tableStatsCache.synchronous().estimatedSize())
                .put("ColumnStats", columnStatistics.synchronous().estimatedSize())
                .put("PartitionStats", partitionStatistics.synchronous().estimatedSize())
                .put("HistogramStats", histogramCache.synchronous().estimatedSize())
                .put("ConnectorTableStats", connectorTableCachedStatistics.synchronous().estimatedSize())
                .put("ConnectorHistogramStats", connectorHistogramCache.synchronous().estimatedSize())
                .put("MultiColumnCombinedStats", multiColumnStats.synchronous().estimatedSize())
                .build();
    }

    public Map<String, LoadingCache<?, ?>> getNamedCacheMap() {
        return ImmutableMap.<String, LoadingCache<?, ?>>builder()
                .put("table_stats", tableStatsCache.synchronous())
                .put("column_stats", columnStatistics.synchronous())
                .put("partition_stats", partitionStatistics.synchronous())
                .put("connector_table_stats", connectorTableCachedStatistics.synchronous())
                .put("histogram_stats", histogramCache.synchronous())
                .put("connector_histogram_stats", connectorHistogramCache.synchronous())
                .put("multi_column_stats", multiColumnStats.synchronous())
                .build();
    }

    private <K, V> AsyncLoadingCache<K, V> createAsyncLoadingCache(AsyncCacheLoader<K, V> cacheLoader) {
        return createAsyncLoadingCache(cacheLoader, null);
    }

    private <K, V> AsyncLoadingCache<K, V> createAsyncLoadingCache(AsyncCacheLoader<K, V> cacheLoader,
                                                                   Weigher<K, V> weigher) {
        Caffeine<Object, Object> cacheBuilder = Caffeine.newBuilder()
                .expireAfterWrite(Config.statistic_update_interval_sec * 2, TimeUnit.SECONDS)
                .executor(statsCacheRefresherExecutor);
        if (weigher == null) {
            cacheBuilder.maximumSize(Config.statistic_cache_columns);
        } else {
            cacheBuilder.maximumWeight(Config.statistic_cache_columns).weigher(weigher);
        }

        // Only enable refreshAfterWrite if the config is enabled
        if (Config.enable_statistic_cache_refresh_after_write) {
            cacheBuilder.refreshAfterWrite(Config.statistic_update_interval_sec, TimeUnit.SECONDS);
        }

        if (Config.enable_statistic_cache_metrics) {
            cacheBuilder.recordStats();
        }

        return cacheBuilder.buildAsync(cacheLoader);
    }

    private <T> void waitForStatsFutureIfWaitEnabled(CompletableFuture<T> future, Supplier<String> contextSupplier)
            throws InterruptedException, ExecutionException {
        if (!Config.enable_sync_statistics_load) {
            return;
        }

        final var desiredTimeoutMs = Config.sync_statistics_load_timeout_ms;
        if (desiredTimeoutMs <= 0) {
            return;
        }

        final var statisticsLoadBudget = getStatisticsLoadBudget();
        final var hasStatisticsLoadBudget = statisticsLoadBudget != null;
        final var timeoutMs = hasStatisticsLoadBudget ?
                statisticsLoadBudget.getRemainingTimeoutMs(desiredTimeoutMs) : desiredTimeoutMs;
        if (timeoutMs <= 0) {
            increaseSyncStatsBudgetExceededIfBudgetExhausted(statisticsLoadBudget);
            return;
        }

        long startNanos = System.nanoTime();
        boolean isTimeout = false;
        try {
            future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            isTimeout = true;
            LOG.warn("Timeout waiting for stats to be loaded into the cache. (timeout: {}ms, context: {})",
                    timeoutMs, contextSupplier.get());
        } finally {
            if (hasStatisticsLoadBudget) {
                statisticsLoadBudget.recordWait(System.nanoTime() - startNanos);
            }
        }
        if (isTimeout) {
            increaseSyncStatsBudgetExceededIfBudgetExhausted(statisticsLoadBudget);
        }
    }

    private void increaseSyncStatsBudgetExceededIfBudgetExhausted(StatisticsLoadBudget statisticsLoadBudget) {
        if (statisticsLoadBudget != null && statisticsLoadBudget.getRemainingBudgetMs() <= 0) {
            SYNC_STATS_LOAD_BUDGET_EXHAUSTED_TOTAL.increase(1L);
        }
    }

    private StatisticsLoadBudget getStatisticsLoadBudget() {
        ConnectContext connectContext = ConnectContext.get();
        if (connectContext == null) {
            return null;
        }
        return connectContext.getStatisticsLoadBudget();
    }

    private static String stringifyColumnCacheKeys(Collection<ColumnStatsCacheKey> columnStatsCacheKeys) {
        return columnStatsCacheKeys.stream() //
                .map(ColumnStatsCacheKey::toString) //
                .collect(Collectors.joining(", "));
    }
}
