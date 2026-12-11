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

import com.github.benmanes.caffeine.cache.AsyncCacheLoader;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.statistics.ColumnBasicStatsCacheLoader;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.statistic.ColumnStatsMeta;
import com.starrocks.statistic.ExternalBasicStatsMeta;
import com.starrocks.statistic.StatisticExecutor;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.stream.Collectors;

import static com.starrocks.connector.statistics.StatisticsUtils.getTableByUUID;

public class ConnectorColumnStatsCacheLoader implements
        AsyncCacheLoader<ConnectorTableColumnKey, Optional<ConnectorTableColumnStats>> {
    private static final Logger LOG = LogManager.getLogger(ConnectorColumnStatsCacheLoader.class);
    private final StatisticExecutor statisticExecutor = new StatisticExecutor();

    @Override
    public @NonNull CompletableFuture<Optional<ConnectorTableColumnStats>> asyncLoad(@NonNull ConnectorTableColumnKey cacheKey,
                                                                                     @NonNull Executor executor) {
        return CompletableFuture.supplyAsync(() -> {
            if (!GlobalStateMgr.getCurrentState().isReady()) {
                // Not loaded is not "no statistics": a null value is not cached, so the next access loads again.
                LOG.debug("Skip loading connector column stats before catalog ready: {}", cacheKey);
                return null;
            }
            try {
                ConnectContext connectContext = StatisticUtils.buildConnectContext();
                connectContext.setThreadLocalInfo();
                List<TStatisticData> statisticData = queryStatisticsData(connectContext, cacheKey.tableUUID, cacheKey.column);
                // check TStatisticData is not empty, There may be no such column Statistics in BE
                if (!statisticData.isEmpty()) {
                    ConnectorTableColumnStats stats =
                            convert2ColumnStatistics(connectContext, cacheKey.tableUUID, statisticData.get(0));
                    Map<String, ConnectorTableColumnStats> single = Maps.newHashMap();
                    single.put(cacheKey.column, stats);
                    attachPartitionSummaries(connectContext, cacheKey.tableUUID, single);
                    return Optional.of(single.get(cacheKey.column));
                } else {
                    return Optional.empty();
                }
            } catch (RuntimeException e) {
                // A failed load is not "no statistics": do not cache it, so the next access loads again.
                LOG.error(e);
                throw new CompletionException(e);
            } catch (Exception e) {
                throw new CompletionException(e);
            } finally {
                ConnectContext.remove();
            }
        }, executor);
    }

    @Override
    public CompletableFuture<Map<@NonNull ConnectorTableColumnKey, @NonNull Optional<ConnectorTableColumnStats>>> asyncLoadAll(
            @NonNull Iterable<? extends @NonNull ConnectorTableColumnKey> keys, @NonNull Executor executor) {
        return CompletableFuture.supplyAsync(() -> {
            Map<ConnectorTableColumnKey, Optional<ConnectorTableColumnStats>> result = Maps.newHashMap();
            if (!GlobalStateMgr.getCurrentState().isReady()) {
                // Keys absent from a bulk result are not cached, so they are loaded again once ready.
                // Pre-filling them with Optional.empty() would cache them as "no statistics" until expiry.
                LOG.debug("Skip loading connector column stats before catalog ready");
                return result;
            }

            // There may be no statistics for the column in BE
            // Complete the list of statistics information, otherwise the columns without statistics may be called repeatedly
            for (ConnectorTableColumnKey cacheKey : keys) {
                result.put(cacheKey, Optional.empty());
            }

            try {
                String tableUUID = null;
                for (ConnectorTableColumnKey key : keys) {
                    tableUUID = key.tableUUID;
                }

                ConnectContext statsConnectCtx = StatisticUtils.buildConnectContext();
                statsConnectCtx.setThreadLocalInfo();
                // A column the table does not have gets no entry at all, not even "no statistics": the entries
                // are handed to the trigger-analyze manager, which would queue an analyze job for the column,
                // and that job fails on a column the table does not have.
                Table table = getTableByUUID(statsConnectCtx, tableUUID);
                List<String> columns = new ArrayList<>();
                for (ConnectorTableColumnKey key : keys) {
                    if (StatisticUtils.findQueryStatisticsColumnType(table, key.column) == null) {
                        result.remove(key);
                    } else {
                        columns.add(key.column);
                    }
                }
                if (columns.isEmpty()) {
                    return result;
                }
                List<TStatisticData> statisticData = queryStatisticsData(statsConnectCtx, tableUUID, columns);

                Map<String, ConnectorTableColumnStats> loaded = Maps.newHashMap();
                for (TStatisticData data : statisticData) {
                    loaded.put(data.columnName, convert2ColumnStatistics(statsConnectCtx, tableUUID, data));
                }
                attachPartitionSummaries(statsConnectCtx, tableUUID, loaded);
                for (Map.Entry<String, ConnectorTableColumnStats> entry : loaded.entrySet()) {
                    result.put(new ConnectorTableColumnKey(tableUUID, entry.getKey()), Optional.of(entry.getValue()));
                }
                return result;
            } catch (RuntimeException e) {
                LOG.error(e);
                throw new CompletionException(e);
            } catch (Exception e) {
                throw new CompletionException(e);
            } finally {
                ConnectContext.remove();
            }
        }, executor);
    }

    @Override
    public CompletableFuture<Optional<ConnectorTableColumnStats>> asyncReload(
            @NonNull ConnectorTableColumnKey key, @NonNull Optional<ConnectorTableColumnStats> oldValue,
            @NonNull Executor executor) {
        if (!GlobalStateMgr.getCurrentState().isReady()) {
            // Keep the old value: a null reload result would evict it.
            return CompletableFuture.completedFuture(oldValue);
        }
        return asyncLoad(key, executor);
    }

    public List<TStatisticData> queryStatisticsData(ConnectContext context, String tableUUID, String column) {
        return queryStatisticsData(context, tableUUID, ImmutableList.of(column));
    }

    public List<TStatisticData> queryStatisticsData(ConnectContext context, String tableUUID, List<String> columns) {
        Table table = getTableByUUID(context, tableUUID);
        // A column the table does not have has no statistics. Querying it would fail the whole batch,
        // so no other column of the batch would get statistics either.
        List<String> existingColumns = columns.stream()
                .filter(column -> StatisticUtils.findQueryStatisticsColumnType(table, column) != null)
                .collect(Collectors.toList());
        if (existingColumns.isEmpty()) {
            return Collections.emptyList();
        }
        return statisticExecutor.queryStatisticSync(context, tableUUID, table, existingColumns);
    }

    // A partition column also gets what the ANALYZE rows said about each partition, which the aggregate has merged
    // away; it lives and expires with the column's entry. The aggregate is the plan without it.
    private void attachPartitionSummaries(ConnectContext context, String tableUUID,
                                          Map<String, ConnectorTableColumnStats> stats) {
        try {
            doAttachPartitionSummaries(context, tableUUID, stats);
        } catch (Exception e) {
            // never costs the column its statistics
            LOG.warn("Failed to attach the per-partition statistics of {}", tableUUID, e);
        }
    }

    private void doAttachPartitionSummaries(ConnectContext context, String tableUUID,
                                            Map<String, ConnectorTableColumnStats> stats) {
        Table table = getTableByUUID(context, tableUUID);
        if (table == null) {
            return;
        }
        Set<String> partitionColumns = table.getPartitionColumnGranules().keySet();
        if (partitionColumns.isEmpty()) {
            return;
        }
        long maxPartitions = ConnectorPartitionSummaryLoader.maxPartitions;
        ExternalBasicStatsMeta basicStatsMeta = null;
        boolean basicStatsMetaResolved = false;
        List<String> columns = new ArrayList<>();
        for (Map.Entry<String, ConnectorTableColumnStats> entry : stats.entrySet()) {
            if (!partitionColumns.contains(entry.getKey().toLowerCase(Locale.ROOT))) {
                continue;
            }
            if (!isWithinPartitionLimit(entry.getValue(), maxPartitions)) {
                continue;
            }
            if (!basicStatsMetaResolved) {
                basicStatsMeta = StatisticsUtils.getExternalBasicStatsMeta(table);
                basicStatsMetaResolved = true;
            }
            ColumnStatsMeta columnStatsMeta = basicStatsMeta == null ? null
                    : basicStatsMeta.getColumnStatsMetaMap().get(entry.getKey());
            if (!isSampled(columnStatsMeta)) {
                columns.add(entry.getKey());
            }
        }
        if (columns.isEmpty()) {
            return;
        }
        Map<String, ConnectorPartitionSummary> summaries =
                ConnectorPartitionSummaryLoader.load(context, table, tableUUID, columns);
        // a summary that would take a large share of the cache is dropped, not the aggregate it rides on
        long maxWeight = Math.max(1, Config.statistic_cache_columns / 10);
        summaries.forEach((column, summary) -> {
            if (summary.cacheWeight() <= maxWeight) {
                stats.computeIfPresent(column, (name, columnStats) -> columnStats.withPartitionSummary(summary));
            }
        });
    }

    // The aggregate already says how many partitions its rows came from (0 when the backend did not report it,
    // then the query's own LIMIT bounds the load): above the limit the summary would be read and thrown away.
    @VisibleForTesting
    static boolean isWithinPartitionLimit(ConnectorTableColumnStats stats, long maxPartitions) {
        return maxPartitions > 0 && stats.getCollectedPartitionCount() <= maxPartitions;
    }

    // A SAMPLE analysis covers some partitions and scales the rest, so the per-partition rows never add up to the
    // aggregate and the estimate falls back to it. An unknown analysis type is not skipped: the metadata may
    // simply not be committed yet.
    @VisibleForTesting
    static boolean isSampled(ColumnStatsMeta columnStatsMeta) {
        return columnStatsMeta != null && columnStatsMeta.getType() != StatsConstants.AnalyzeType.FULL;
    }

    private ConnectorTableColumnStats convert2ColumnStatistics(ConnectContext context, String tableUUID,
                                                               TStatisticData statisticData) {
        Table table = getTableByUUID(context, tableUUID);
        Type columnType = StatisticUtils.getQueryStatisticsColumnType(table, statisticData.columnName);

        ColumnStatistic columnStatistic = ColumnBasicStatsCacheLoader.buildColumnStatistics(statisticData,
                table.getCatalogName(), table.getCatalogDBName(), table.getCatalogTableName(), statisticData.columnName,
                columnType);
        return new ConnectorTableColumnStats(columnStatistic, statisticData.rowCount, statisticData.updateTime,
                statisticData.isSetCollectedPartitionCount() ? statisticData.collectedPartitionCount : 0,
                statisticData.isSetPerPartitionNdvSum() ? statisticData.perPartitionNdvSum : 0,
                statisticData.isSetThirdNdv() ? statisticData.thirdNdv : 0,
                statisticData.isSetTwoThirdsNdv() ? statisticData.twoThirdsNdv : 0,
                statisticData.isSetThirdPartitionCount() ? statisticData.thirdPartitionCount : 0,
                statisticData.isSetTwoThirdsPartitionCount() ? statisticData.twoThirdsPartitionCount : 0);
    }
}
