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
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.function.Predicate;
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
                List<String> columns = new ArrayList<>();
                for (ConnectorTableColumnKey key : keys) {
                    tableUUID = key.tableUUID;
                    columns.add(key.column);
                }

                ConnectContext statsConnectCtx = StatisticUtils.buildConnectContext();
                statsConnectCtx.setThreadLocalInfo();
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
        return statisticExecutor.queryStatisticSync(context, tableUUID, table, columns);
    }

    // A partition column also gets what the ANALYZE rows said about each partition, which the aggregate has merged
    // away; it lives and expires with the column's entry. The aggregate is the plan without it.
    private void attachPartitionSummaries(ConnectContext context, String tableUUID,
                                          Map<String, ConnectorTableColumnStats> stats) {
        // the summary queries run on the cache's loader threads: a ceiling of their own, not the collection timeout
        int queryTimeout = context.getSessionVariable().getQueryTimeoutS();
        if (Config.connector_partition_summary_load_timeout_second > 0) {
            context.getSessionVariable().setQueryTimeoutS((int) Math.min(queryTimeout,
                    Config.connector_partition_summary_load_timeout_second));
        }
        try {
            doAttachPartitionSummaries(context, tableUUID, stats);
        } catch (Exception e) {
            // never costs the column its statistics
            LOG.warn("Failed to attach the per-partition statistics of {}", tableUUID, e);
        } finally {
            context.getSessionVariable().setQueryTimeoutS(queryTimeout);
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
        long maxPartitions = ConnectorPartitionSummaryLoader.maxPartitions(table);
        ExternalBasicStatsMeta basicStatsMeta = null;
        boolean basicStatsMetaResolved = false;
        List<String> columns = new ArrayList<>();
        List<String> overLimit = new ArrayList<>();
        for (Map.Entry<String, ConnectorTableColumnStats> entry : stats.entrySet()) {
            if (!partitionColumns.contains(entry.getKey().toLowerCase(Locale.ROOT))) {
                continue;
            }
            if (!basicStatsMetaResolved) {
                basicStatsMeta = StatisticsUtils.getExternalBasicStatsMeta(table);
                basicStatsMetaResolved = true;
            }
            ColumnStatsMeta columnStatsMeta = basicStatsMeta == null ? null
                    : basicStatsMeta.getColumnStatsMetaMap().get(entry.getKey());
            if (isSampled(columnStatsMeta)) {
                continue;
            }
            (isWithinPartitionLimit(entry.getValue(), maxPartitions) ? columns : overLimit).add(entry.getKey());
        }
        Map<String, ConnectorPartitionSummary> summaries = new HashMap<>();
        List<String> overBudget = new ArrayList<>();
        if (!columns.isEmpty()) {
            summaries.putAll(ConnectorPartitionSummaryLoader.load(context, table, tableUUID, columns, overBudget));
            overLimit.addAll(unreportedOverLimit(columns, stats, summaries));
        }
        // A mergeable partition column over the limit (a tenant next to a date) keeps one entry per value instead,
        // which answers a predicate on that column alone. A column it cannot bring under the limit falls back to the
        // other statistics, as one over the limit always did.
        Set<String> mergeable = overLimit.isEmpty() && overBudget.isEmpty() ? Set.of()
                : ConnectorPartitionSummaryLoader.mergeableColumns(table);
        if (!mergeable.isEmpty()) {
            List<String> grouped = groupedCandidates(overLimit, overBudget, summaries.keySet(), mergeable, stats,
                    maxPartitions);
            if (!grouped.isEmpty()) {
                summaries.putAll(ConnectorPartitionSummaryLoader.loadGrouped(context, table, tableUUID, grouped));
            }
        }
        if (summaries.isEmpty()) {
            return;
        }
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

    // A backend that did not report the partition count lets a column over the limit through: its rows were read up
    // to the limit and dropped, so it gets the same second chance as one known to be over it.
    @VisibleForTesting
    static List<String> unreportedOverLimit(List<String> loaded, Map<String, ConnectorTableColumnStats> stats,
                                            Map<String, ConnectorPartitionSummary> summaries) {
        return loaded.stream()
                .filter(column -> stats.get(column).getCollectedPartitionCount() <= 0 && !summaries.containsKey(column))
                .collect(Collectors.toList());
    }

    // The columns to read merged per value, in order: those over the limit first, the fewest values first, then those
    // the per-partition load left out for its row budget alone, though within the limit (same order among them). They
    // share one read budget, and a column only cut by the budget must not crowd out one that has no other way.
    @VisibleForTesting
    static List<String> groupedCandidates(List<String> overLimit, List<String> overBudget, Set<String> loaded,
                                          Set<String> mergeable, Map<String, ConnectorTableColumnStats> stats,
                                          long maxPartitions) {
        Predicate<String> mayMerge = column -> mergeable.contains(column.toLowerCase(Locale.ROOT))
                && mayFitWhenGrouped(stats.get(column), maxPartitions);
        List<String> first = overLimit.stream().filter(mayMerge).collect(Collectors.toList());
        List<String> then = overBudget.stream()
                .filter(column -> !loaded.contains(column) && !overLimit.contains(column))
                .filter(mayMerge)
                .collect(Collectors.toList());
        List<String> result = new ArrayList<>(fewestValuesFirst(first, stats));
        result.addAll(fewestValuesFirst(then, stats));
        return result;
    }

    // Merged per value, a column keeps one entry per distinct value: one whose table-wide NDV is well over the limit
    // (an HLL estimate, hence the margin) would be aggregated in full only to be thrown away. An unknown NDV is tried.
    @VisibleForTesting
    static boolean mayFitWhenGrouped(ConnectorTableColumnStats stats, long maxPartitions) {
        double ndv = stats.getColumnStatistic().getDistinctValuesCount();
        return !(ndv > 1.5 * maxPartitions);
    }

    // The columns to merge, the fewest values (table-wide NDV) first, unknown last, then by name: they share one read
    // budget, and a column with many values must not crowd out one with few (a tenant beside two wide keys).
    @VisibleForTesting
    static List<String> fewestValuesFirst(List<String> columns, Map<String, ConnectorTableColumnStats> stats) {
        return columns.stream()
                .sorted(Comparator.comparingDouble((String column) -> expectedGroups(stats.get(column)))
                        .thenComparing(Comparator.naturalOrder()))
                .collect(Collectors.toList());
    }

    private static double expectedGroups(ConnectorTableColumnStats stats) {
        ColumnStatistic statistic = stats.getColumnStatistic();
        double ndv = statistic.getDistinctValuesCount();
        return statistic.isUnknown() || Double.isNaN(ndv) ? Double.MAX_VALUE : ndv;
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
