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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import com.google.gson.JsonArray;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.connector.ConnectorPartitionTraits;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Decides what a query-triggered collection of an external table with many partitions reads next. Each trigger
 * collects at most statistic_sample_collect_partition_size partitions; what is left is found by comparing the
 * table's partitions with the rows in the statistics table, so collections add up over triggers and survive a leader
 * change. Partitions changed since their rows were written are refreshed at the usual analyze interval.
 */
public class ExternalSampleBatchPlanner {
    private static final Logger LOG = LogManager.getLogger(ExternalSampleBatchPlanner.class);

    // What earlier batches of a table met. In memory on the leader only: losing it costs a retry in a worse order.
    @VisibleForTesting
    static class TableState {
        private final Map<String, Long> lastAttempts = new ConcurrentHashMap<>();
        private final Set<String> failedPartitions = ConcurrentHashMap.newKeySet();
        private volatile ExternalSampleBatch.Type stuckType;
    }

    private static final Cache<String, TableState> STATES = Caffeine.newBuilder()
            .maximumSize(10000).expireAfterAccess(1, TimeUnit.DAYS).build();

    @VisibleForTesting
    static void clearStates() {
        STATES.invalidateAll();
    }

    // Rows of one partition over the requested columns.
    record PartitionRows(long oldestSeconds, int columnCount, boolean hasAnchor) {
    }

    // The partitions a refresh reads, and how many changed ones did not fit in.
    record RefreshSelection(List<String> partitions, int left) {
    }

    private final String catalogName;
    private final Database db;
    private Table table;
    private final TableState state;

    public ExternalSampleBatchPlanner(String catalogName, Database db, Table table) {
        this.catalogName = catalogName;
        this.db = db;
        this.table = table;
        this.state = STATES.get(table.getUUID(), k -> new TableState());
    }

    /** Whether statistics last updated at `updateTime` have reached their analyze interval. */
    public static boolean isRefreshDue(LocalDateTime updateTime, double rowCount, LocalDateTime now) {
        return !refreshDueTime(updateTime, rowCount).isAfter(now);
    }

    private static LocalDateTime refreshDueTime(LocalDateTime updateTime, double rowCount) {
        long interval = rowCount < Config.connector_table_query_trigger_analyze_small_table_rows
                ? Config.connector_table_query_trigger_analyze_small_table_interval
                : Config.connector_table_query_trigger_analyze_large_table_interval;
        return updateTime.plusSeconds(interval);
    }

    /**
     * The next batch for `columns` (no direct-value partition column among them), or null when none of them needs
     * anything. `metas` is what is recorded for the table's columns.
     */
    public ExternalSampleBatch plan(List<String> columns, Map<String, ColumnStatsMeta> metas, ConnectContext context) {
        // Taken before the partitions are listed: one changed meanwhile must look newer than this batch.
        LocalDateTime planTime = LocalDateTime.now();
        GlobalStateMgr.getCurrentState().getMetadataMgr().refreshTable(catalogName, db.getFullName(), table,
                Lists.newArrayList(), true);
        table = ExternalStatsCollectTraits.build(table).reloadAfterRefresh(catalogName, db.getOriginName());
        List<String> collectable = ConnectorPartitionTraits.build(table).getPartitionNames().stream()
                .filter(p -> !ExternalFullStatisticsCollectJob.DO_NOT_COLLECT_PARTITIONS.contains(p))
                .distinct().collect(Collectors.toList());
        if (collectable.isEmpty()) {
            return null;
        }

        int cap = Config.connector_table_query_trigger_max_sample_partitions;
        Map<String, Integer> partitionCounts = new HashMap<>();
        Map<String, Double> rowCounts = new HashMap<>();
        loadColumnTotals(columns, context, partitionCounts, rowCounts);

        Map<ExternalSampleBatch.Type, List<String>> due = new LinkedHashMap<>();
        // When the last of the due columns became due: rows written since then belong to the current round of refreshes.
        long roundStartSeconds = 0;
        for (String column : columns) {
            ColumnStatsMeta meta = metas.get(column);
            if (meta == null) {
                due.computeIfAbsent(ExternalSampleBatch.Type.FIRST, k -> new ArrayList<>()).add(column);
                continue;
            }
            double rows = Math.max(rowCounts.getOrDefault(column, 0.0), meta.getSampleRowCountEstimate());
            if (isRefreshDue(meta.getUpdateTime(), rows, planTime)) {
                due.computeIfAbsent(ExternalSampleBatch.Type.REFRESH, k -> new ArrayList<>()).add(column);
                roundStartSeconds = Math.max(roundStartSeconds, refreshDueTime(meta.getUpdateTime(), rows)
                        .atZone(ZoneId.systemDefault()).toEpochSecond());
            }
            if (meta.isSampleExtendable(cap)) {
                due.computeIfAbsent(ExternalSampleBatch.Type.EXTEND, k -> new ArrayList<>()).add(column);
            }
        }
        ExternalSampleBatch.Type type = chooseType(due.keySet(), state.stuckType);
        if (type == null) {
            return null;
        }

        // Columns that may gain partitions in the same batch; a refresh reads the same partitions for all of them.
        List<String> candidates = new ArrayList<>(due.get(type));
        if (type == ExternalSampleBatch.Type.FIRST) {
            candidates.addAll(due.getOrDefault(ExternalSampleBatch.Type.EXTEND, Collections.emptyList()));
        }
        String anchor = due.get(type).stream().min(Comparator
                .comparingLong((String c) -> state.lastAttempts.getOrDefault(c, 0L))
                .thenComparingInt(c -> partitionCounts.getOrDefault(c, 0))
                .thenComparing(Comparator.naturalOrder())).orElseThrow();

        Map<String, String> partitionByKey = new HashMap<>();
        collectable.forEach(p -> partitionByKey.put(ExternalFullStatisticsCollectJob.partitionNameKey(table, p), p));
        Map<String, PartitionRows> rowsByPartition = new HashMap<>();
        List<String> invalidNames = new ArrayList<>();
        loadPartitionRows(candidates, anchor, context, partitionByKey, rowsByPartition, invalidNames);
        if (type == ExternalSampleBatch.Type.REFRESH && candidates.size() > 1 && cap > 0
                && rowsByPartition.size() > (long) cap + Config.statistic_sample_collect_partition_size) {
            // The columns cover different partitions: refreshed together, each would get those of all the others.
            candidates = new ArrayList<>(List.of(anchor));
            rowsByPartition.clear();
            invalidNames.clear();
            loadPartitionRows(candidates, anchor, context, partitionByKey, rowsByPartition, invalidNames);
        }
        Set<String> collectedBefore = rowsByPartition.entrySet().stream().filter(e -> e.getValue().hasAnchor())
                .map(Map.Entry::getKey).collect(Collectors.toSet());

        Strata strata = null;
        List<String> partitions;
        int refreshLeft = 0;
        List<String> batchColumns = candidates;
        int batchSize = Config.statistic_sample_collect_partition_size;
        if (type == ExternalSampleBatch.Type.REFRESH) {
            Map<String, Long> modified = loadModifiedTimes();
            int addLimit = cap <= 0 ? batchSize : Math.max(0, cap - rowsByPartition.size());
            RefreshSelection selection = selectRefresh(collectable, rowsByPartition, modified, state.failedPartitions,
                    Config.statistic_collect_query_timeout, roundStartSeconds, batchSize, addLimit);
            partitions = selection.partitions();
            refreshLeft = selection.left();
        } else {
            List<String> uncollected = collectable.stream().filter(p -> !collectedBefore.contains(p))
                    .collect(Collectors.toList());
            int limit = cap <= 0 ? batchSize : Math.min(batchSize, cap - collectedBefore.size());
            if (limit <= 0 || uncollected.isEmpty()) {
                partitions = Collections.emptyList();
            } else {
                strata = resolveStrata(collectable, batchSize);
                partitions = selectUncollected(uncollected, strata.outliers(), state.failedPartitions, limit,
                        ExternalFullStatisticsCollectJob.resolveNullValues(table), strata.sizes() != null);
                batchColumns = joiningColumns(anchor, candidates, partitions, rowsByPartition, partitionCounts, cap,
                        context);
            }
        }
        if (strata == null) {
            strata = partitions.isEmpty() ? new Strata(Collections.emptyList(), null)
                    : resolveStrata(collectable, batchSize);
        }

        Map<String, LocalDateTime> updateTimes = new HashMap<>();
        for (String column : batchColumns) {
            ColumnStatsMeta meta = metas.get(column);
            // While changed partitions are left the columns stay due, so that the next batch goes on with them.
            boolean advance = meta == null || (type == ExternalSampleBatch.Type.REFRESH && refreshLeft == 0);
            updateTimes.put(column, advance ? planTime : meta.getUpdateTime());
        }
        long attempt = System.currentTimeMillis();
        batchColumns.forEach(c -> state.lastAttempts.put(c, attempt));
        LOG.info("[ExternalStats] sample batch plan | catalog={} db={} table={} type={} anchor={} columns={} batch={} " +
                        "collected={} total={} invalid_names={} known_failed={} refresh_left={}", catalogName, db.getFullName(),
                table.getName(), type, anchor, batchColumns.size(), partitions.size(), collectedBefore.size(),
                collectable.size(), invalidNames.size(), state.failedPartitions.size(), refreshLeft);
        return new ExternalSampleBatch(type, catalogName, table, batchColumns, partitions, collectable, updateTimes,
                collectedBefore, invalidNames, strata.outliers(), strata.sizes());
    }

    /** Remembers how a batch went, for the choice of the next ones. */
    public void recordOutcome(ExternalSampleBatch batch) {
        state.failedPartitions.removeAll(new HashSet<>(batch.getPartitions()));
        state.failedPartitions.addAll(batch.unfinishedPartitions());
        state.stuckType = batch.hasProgressed() || batch.isMetaOnly() ? null : batch.getType();
    }

    // First columns without statistics, then refreshes, then more partitions - except that a kind whose last batch
    // got nowhere lets another one go first, so that it cannot block the others for good.
    @VisibleForTesting
    static ExternalSampleBatch.Type chooseType(Collection<ExternalSampleBatch.Type> due,
                                               ExternalSampleBatch.Type stuck) {
        return due.stream().min(Comparator.comparing((ExternalSampleBatch.Type t) -> t == stuck)
                .thenComparing(Comparator.naturalOrder())).orElse(null);
    }

    // Up to `limit` partitions without rows: the outliers among them, then a spread sample of the others. Partitions
    // that failed before only fill what the rest leaves free.
    @VisibleForTesting
    static List<String> selectUncollected(List<String> uncollected, List<String> outliers, Set<String> failed,
                                          int limit, Collection<String> nullValues, boolean nullAsCandidates) {
        Set<String> outlierSet = new HashSet<>(outliers);
        List<String> selected = uncollected.stream().filter(p -> outlierSet.contains(p) && !failed.contains(p))
                .limit(limit).collect(Collectors.toCollection(ArrayList::new));
        List<String> fresh = uncollected.stream().filter(p -> !outlierSet.contains(p) && !failed.contains(p))
                .collect(Collectors.toList());
        if (selected.size() < limit && !fresh.isEmpty()) {
            selected.addAll(StatisticUtils.getLatestPartitionsSample(fresh, limit - selected.size(), nullValues,
                    nullAsCandidates));
        }
        // the spread sample may leave out partitions of a null value; they are read once nothing else is left
        Set<String> chosen = new HashSet<>(selected);
        uncollected.stream().filter(p -> !chosen.contains(p)).filter(p -> !failed.contains(p)).sorted()
                .limit(Math.max(0, limit - selected.size())).forEachOrdered(selected::add);
        uncollected.stream().filter(failed::contains).sorted()
                .limit(Math.max(0, limit - selected.size())).forEachOrdered(selected::add);
        return selected;
    }

    // Up to `limit` partitions to read again: those changed since their oldest row (all of them when the connector
    // gives no change times), oldest rows first. Changed ones that do not fit in are counted as left, except those that
    // could keep a round open for good (failed before, or changed again after being read since `roundStartSeconds`) and
    // those without a change time, which are read in rotation, one batch per interval. Free places go to the newest
    // partitions without any row, at most `addLimit` of them: a refresh comes back at every interval, so it would push
    // the coverage up without end.
    @VisibleForTesting
    static RefreshSelection selectRefresh(List<String> collectable, Map<String, PartitionRows> rows,
                                          Map<String, Long> modifiedMs, Set<String> failed, long marginSeconds,
                                          long roundStartSeconds, int limit, int addLimit) {
        List<String> stale = collectable.stream().filter(rows::containsKey)
                .filter(p -> {
                    Long modified = modifiedMs.get(p);
                    // A row is stamped when written, which may be a whole job after the partition was read. Rows of
                    // this round do not get that margin, or the next batch would read the same partitions again.
                    long oldest = rows.get(p).oldestSeconds();
                    return modified == null
                            || modified > (oldest < roundStartSeconds ? oldest - marginSeconds : oldest) * 1000;
                })
                .sorted(Comparator.comparing((String p) -> failed.contains(p))
                        .thenComparingLong(p -> rows.get(p).oldestSeconds())
                        .thenComparing(Comparator.naturalOrder()))
                .collect(Collectors.toList());
        List<String> selected = new ArrayList<>(stale.subList(0, Math.min(limit, stale.size())));
        int left = (int) stale.stream().skip(limit).filter(p -> modifiedMs.containsKey(p) && !failed.contains(p)
                && rows.get(p).oldestSeconds() < roundStartSeconds).count();
        collectable.stream().filter(p -> !rows.containsKey(p))
                .sorted(Comparator.comparing((String p) -> failed.contains(p))
                        .thenComparing(Comparator.comparingLong((String p) -> modifiedMs.getOrDefault(p, 0L)).reversed())
                        .thenComparing(Comparator.reverseOrder()))
                .limit(Math.min(addLimit, limit - selected.size())).forEachOrdered(selected::add);
        return new RefreshSelection(selected, left);
    }

    // The anchor, and every other candidate that has no row on any of the batch's partitions: one that has would
    // read them again for nothing, and gets its own batch later. The coverage limit is a soft one here: a column just
    // below it may join a whole batch, and ends up at most one batch above it.
    private List<String> joiningColumns(String anchor, List<String> candidates, List<String> partitions,
                                        Map<String, PartitionRows> rowsByPartition,
                                        Map<String, Integer> partitionCounts, int cap, ConnectContext context) {
        Set<String> withRows = new HashSet<>();
        if (candidates.size() > 1 && partitions.stream().anyMatch(rowsByPartition::containsKey)) {
            List<String> keys = partitions.stream()
                    .map(p -> ExternalFullStatisticsCollectJob.partitionNameKey(table, p)).collect(Collectors.toList());
            Map<String, String> storedToReal = StatisticUtils.externalStoredToRealColumnNames(candidates);
            for (JsonArray row : ExternalFullStatisticsCollectJob.executeRepoDQL(context,
                    "SELECT DISTINCT column_name FROM " + StatsConstants.EXTERNAL_FULL_STATISTICS_TABLE_NAME + " WHERE "
                            + ExternalSampleBatch.columnPredicate(table, candidates) + " AND partition_name IN ("
                            + ExternalSampleBatch.quoted(keys) + ")")) {
                String column = row.get(0).getAsString();
                withRows.add(storedToReal.getOrDefault(column, column));
            }
        }
        return candidates.stream()
                .filter(c -> c.equals(anchor)
                        || (!withRows.contains(c) && (cap <= 0 || partitionCounts.getOrDefault(c, 0) < cap)))
                .collect(Collectors.toList());
    }

    private void loadColumnTotals(List<String> columns, ConnectContext context, Map<String, Integer> partitionCounts,
                                  Map<String, Double> rowCounts) {
        Map<String, String> storedToReal = StatisticUtils.externalStoredToRealColumnNames(columns);
        for (JsonArray row : ExternalFullStatisticsCollectJob.executeRepoDQL(context,
                "SELECT column_name, count(distinct partition_name), sum(row_count) FROM "
                        + StatsConstants.EXTERNAL_FULL_STATISTICS_TABLE_NAME + " WHERE "
                        + ExternalSampleBatch.columnPredicate(table, columns) + " GROUP BY column_name")) {
            String stored = row.get(0).getAsString();
            String column = storedToReal.getOrDefault(stored, stored);
            partitionCounts.put(column, row.get(1).getAsInt());
            rowCounts.put(column, row.get(2).isJsonNull() ? 0 : row.get(2).getAsDouble());
        }
    }

    private void loadPartitionRows(List<String> columns, String anchor, ConnectContext context,
                                   Map<String, String> partitionByKey, Map<String, PartitionRows> rowsByPartition,
                                   List<String> invalidNames) {
        String sql = "SELECT partition_name, min(t), count(*), max(if(column_name = "
                + ExternalSampleBatch.quoted(StatisticUtils.toStoredExternalColumnNames(List.of(anchor))) + ", 1, 0))"
                + " FROM (SELECT partition_name, column_name, unix_timestamp(max(update_time)) AS t FROM "
                + StatsConstants.EXTERNAL_FULL_STATISTICS_TABLE_NAME + " WHERE "
                + ExternalSampleBatch.columnPredicate(table, columns)
                + " GROUP BY partition_name, column_name) r GROUP BY partition_name";
        for (JsonArray row : ExternalFullStatisticsCollectJob.executeRepoDQL(context, sql)) {
            String partition = partitionByKey.get(row.get(0).getAsString());
            if (partition == null) {
                invalidNames.add(row.get(0).getAsString());
                continue;
            }
            rowsByPartition.put(partition, new PartitionRows(row.get(1).getAsLong(), row.get(2).getAsInt(),
                    row.get(3).getAsInt() > 0));
        }
    }

    // Last change of each partition in epoch milliseconds; empty when the connector does not have them.
    private Map<String, Long> loadModifiedTimes() {
        Map<String, Long> modified = new HashMap<>();
        try {
            for (Map.Entry<String, PartitionInfo> e :
                    ConnectorPartitionTraits.build(table).getPartitionNameWithPartitionInfo().entrySet()) {
                modified.put(e.getKey(), e.getValue().getModifiedTimeUnit().toMillis(e.getValue().getModifiedTime()));
            }
        } catch (Exception e) {
            LOG.info("[ExternalStats] no partition change times, refreshing the oldest rows | catalog={} db={} table={} " +
                    "reason={}", catalogName, db.getFullName(), table.getName(), e.getMessage());
            return Collections.emptyMap();
        }
        return modified;
    }

    private record Strata(List<String> outliers, ExternalSampleStatisticsCollectJob.PartitionSizes sizes) {
    }

    // The far larger partitions, picked over the whole table so that every batch agrees on them, and the sizes the
    // estimate scales by (the same choice as StatisticsCollectJobFactory makes for a one-off sample).
    private Strata resolveStrata(List<String> collectable, int batchSize) {
        double ratio = Config.connector_table_analyze_sample_outlier_budget_ratio;
        if (ratio <= 0 || collectable.size() <= batchSize) {
            return new Strata(Collections.emptyList(), null);
        }
        ExternalSampleStatisticsCollectJob.PartitionSizes sizes =
                ExternalSampleStatisticsCollectJob.resolvePartitionSizes(table, collectable);
        if (sizes == null) {
            return new Strata(Collections.emptyList(), null);
        }
        long readCap = sizes.rows()
                ? ExternalFullStatisticsCollectJob.resolveScanCap(Collections.emptyMap(),
                        StatsConstants.EXTERNAL_ANALYZE_SCAN_ROWS_CAP, Config.connector_table_analyze_scan_rows_cap, -1)
                : ExternalFullStatisticsCollectJob.resolveScanCap(Collections.emptyMap(),
                        StatsConstants.EXTERNAL_ANALYZE_SCAN_BYTES_CAP, Config.connector_table_analyze_scan_bytes_cap, -1);
        return new Strata(StatisticUtils.pickOutlierPartitions(collectable, batchSize,
                ExternalFullStatisticsCollectJob.resolveNullValues(table), sizes.sizes(), readCap, ratio), sizes);
    }
}
