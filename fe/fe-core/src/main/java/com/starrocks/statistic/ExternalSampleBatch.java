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
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.JsonArray;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.util.SqlUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.LocalDateTime;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * One query-triggered collection of a sampled external table: a bounded set of partitions, planned from what the
 * statistics table already holds (see {@link ExternalSampleBatchPlanner}), so that successive collections add up
 * instead of reading the same partitions again.
 *
 * <p>A partition counts as collected for a column when it is a current partition of the table and has a statistics
 * row for the column. Planning, the whole-table estimate and the recorded remaining count all use that one rule.
 */
public class ExternalSampleBatch {
    private static final Logger LOG = LogManager.getLogger(ExternalSampleBatch.class);

    // Stored partition names per IN list of a query against the statistics table.
    @VisibleForTesting
    static final int NAMES_PER_QUERY = 1000;

    public enum Type {
        // columns without statistics yet
        FIRST,
        // partitions changed since their rows were written
        REFRESH,
        // partitions without rows; does not move the columns' update time, which paces the refreshes
        EXTEND
    }

    private final Type type;
    private final String catalogName;
    private final Table table;
    private final List<String> columns;
    // Empty when there is nothing to read and only the recorded metadata is to be brought up to date.
    private final List<String> partitions;
    // The partitions of the table that can be collected.
    private final List<String> collectablePartitions;
    // The update time to record per column if the batch succeeds for it.
    private final Map<String, LocalDateTime> updateTimes;
    // Partitions the leading column had rows for before this batch.
    private final Set<String> collectedBefore;
    // Names in the statistics table that are not a current partition's (dropped, or stored under an old spelling).
    private final List<String> invalidStoredNames;
    private final List<String> outliers;
    private final ExternalSampleStatisticsCollectJob.PartitionSizes sizes;
    private final long planTimeSeconds;

    // Outcome, known once the batch was committed.
    private Set<String> finishedPartitions = Collections.emptySet();
    private boolean progressed;

    ExternalSampleBatch(Type type, String catalogName, Table table, List<String> columns, List<String> partitions,
                        List<String> collectablePartitions, Map<String, LocalDateTime> updateTimes,
                        Set<String> collectedBefore, List<String> invalidStoredNames, List<String> outliers,
                        ExternalSampleStatisticsCollectJob.PartitionSizes sizes) {
        this.type = type;
        this.catalogName = catalogName;
        this.table = table;
        this.columns = columns;
        this.partitions = partitions;
        this.collectablePartitions = collectablePartitions;
        this.updateTimes = updateTimes;
        this.collectedBefore = collectedBefore;
        this.invalidStoredNames = invalidStoredNames;
        this.outliers = outliers;
        this.sizes = sizes;
        this.planTimeSeconds = System.currentTimeMillis() / 1000;
    }

    public Type getType() {
        return type;
    }

    // The table object the batch was planned on, which the job must read.
    public Table getTable() {
        return table;
    }

    public List<String> getColumns() {
        return columns;
    }

    public List<String> getPartitions() {
        return partitions;
    }

    public boolean isMetaOnly() {
        return partitions.isEmpty();
    }

    int getCollectableCount() {
        return collectablePartitions.size();
    }

    List<String> getOutliers() {
        return outliers;
    }

    ExternalSampleStatisticsCollectJob.PartitionSizes getSizes() {
        return sizes;
    }

    List<String> getInvalidStoredNames() {
        return invalidStoredNames;
    }

    Set<String> getCollectedBefore() {
        return collectedBefore;
    }

    @VisibleForTesting
    Map<String, LocalDateTime> getUpdateTimes() {
        return updateTimes;
    }

    // The partitions with rows for the leading column once every partition of this batch was collected.
    List<String> coveredPartitions() {
        Set<String> covered = new HashSet<>(collectedBefore);
        covered.addAll(partitions);
        return Lists.newArrayList(covered);
    }

    // Whether the batch wrote any row. One that did not is a failure, or it would be tried again at once.
    public boolean hasProgressed() {
        return progressed;
    }

    // The partitions of this batch that some column still got no row for.
    Set<String> unfinishedPartitions() {
        Set<String> unfinished = new HashSet<>(partitions);
        unfinished.removeAll(finishedPartitions);
        return unfinished;
    }

    // What this batch is, shown with its analyze status.
    public Map<String, String> describe() {
        Map<String, String> properties = new LinkedHashMap<>();
        properties.put("sample_batch_type", type.name());
        properties.put("sample_batch_partitions", String.valueOf(partitions.size()));
        properties.put("sample_collected_partitions", String.valueOf(collectedBefore.size()));
        properties.put("sample_total_partitions", String.valueOf(collectablePartitions.size()));
        return properties;
    }

    // Records, for each column, how many partitions still have no rows, counted from the statistics table, along with
    // this batch's estimates. Also called when the job failed halfway: the rows it wrote count all the same. A failed
    // count leaves the metadata as it was; the next batch plans from the rows either way.
    public void commit(Database db, Map<String, ExternalSampleEstimate> estimates, boolean refreshAsync) {
        Map<String, Integer> collected;
        Set<String> progressedColumns = new HashSet<>();
        try {
            ConnectContext context = StatisticUtils.buildConnectContext();
            if (!partitions.isEmpty()) {
                resolveProgress(ExternalFullStatisticsCollectJob.executeRepoDQL(context, buildProgressSQL()),
                        progressedColumns);
            }
            collected = countCollectedPartitions(context);
        } catch (Exception e) {
            LOG.warn("[ExternalStats] sample batch progress unknown, metadata not updated | catalog={} db={} table={} " +
                    "type={}", catalogName, db.getFullName(), table.getName(), type, e);
            return;
        }

        AnalyzeMgr analyzeMgr = GlobalStateMgr.getCurrentState().getAnalyzeMgr();
        analyzeMgr.updateExternalBasicStatsMeta(catalogName, db.getFullName(), table.getName(),
                current -> buildMeta(current, db, collected, progressedColumns, estimates));
        analyzeMgr.refreshConnectorTableBasicStatisticsCache(catalogName, db.getFullName(), table.getName(), columns,
                refreshAsync);
    }

    @VisibleForTesting
    void resolveProgress(List<JsonArray> rows, Set<String> progressedColumns) {
        Map<String, String> storedToReal = StatisticUtils.externalStoredToRealColumnNames(columns);
        Map<String, Integer> columnsByPartition = new HashMap<>();
        for (JsonArray row : rows) {
            String column = row.get(0).getAsString();
            progressedColumns.add(storedToReal.getOrDefault(column, column));
            columnsByPartition.merge(row.get(1).getAsString(), 1, Integer::sum);
        }
        progressed = !rows.isEmpty();
        finishedPartitions = partitions.stream()
                .filter(p -> columnsByPartition.getOrDefault(
                        ExternalFullStatisticsCollectJob.partitionNameKey(table, p), 0) >= columns.size())
                .collect(Collectors.toSet());
    }

    @VisibleForTesting
    ExternalBasicStatsMeta buildMeta(ExternalBasicStatsMeta current, Database db, Map<String, Integer> collected,
                                     Set<String> progressedColumns, Map<String, ExternalSampleEstimate> estimates) {
        int total = collectablePartitions.size();
        List<ColumnStatsMeta> metas = Lists.newArrayList();
        LocalDateTime latest = null;
        for (String column : columns) {
            ColumnStatsMeta existing = current == null ? null : current.getColumnStatsMeta(column);
            int count = Math.min(total, collected.getOrDefault(column, 0));
            if (count <= 0 || (existing == null && isTooSparse(count))) {
                continue;
            }
            // Refreshing nothing must not count as a refresh: the column stays due.
            boolean keepTime = existing != null && !partitions.isEmpty() && !progressedColumns.contains(column);
            LocalDateTime updateTime = keepTime ? existing.getUpdateTime() : updateTimes.get(column);
            if (existing == null || !updateTime.equals(existing.getUpdateTime())) {
                latest = updateTime;
            }
            ColumnStatsMeta meta = new ColumnStatsMeta(column, StatsConstants.AnalyzeType.SAMPLE, updateTime,
                    Collections.emptySet(), total, 0);
            int remaining = total - count;
            meta.setRemainingPartitionCount(remaining);
            // Rows of every partition need no estimate; until then the last one stands when none was made this time.
            ExternalSampleEstimate estimate = estimates.get(column);
            if (remaining > 0 && estimate != null) {
                meta.setSampleNdvEstimate(estimate.ndv());
                meta.setSampleRowCountEstimate(estimate.rowCount());
                meta.setSampleNullCountEstimate(estimate.nullCount());
            } else if (remaining > 0 && existing != null) {
                meta.setSampleNdvEstimate(existing.getSampleNdvEstimate());
                meta.setSampleRowCountEstimate(existing.getSampleRowCountEstimate());
                meta.setSampleNullCountEstimate(existing.getSampleNullCountEstimate());
            }
            metas.add(meta);
            LOG.info("[ExternalStats] sample batch commit | catalog={} db={} table={} type={} column={} batch={} " +
                            "collected={} total={} rows={}->{} ndv={}->{}", catalogName, db.getFullName(),
                    table.getName(), type, column, partitions.size(), count, total,
                    existing == null ? 0 : existing.getSampleRowCountEstimate(), meta.getSampleRowCountEstimate(),
                    existing == null ? 0 : existing.getSampleNdvEstimate(), meta.getSampleNdvEstimate());
        }
        if (metas.isEmpty()) {
            return null;
        }
        ExternalBasicStatsMeta updated;
        if (current == null) {
            updated = new ExternalBasicStatsMeta(catalogName, db.getFullName(), table.getName(),
                    Lists.newArrayList(columns), StatsConstants.AnalyzeType.SAMPLE, latest, Maps.newHashMap());
        } else {
            updated = current.clone();
            updated.setColumns(Lists.newArrayList(columns));
            updated.setAnalyzeType(StatsConstants.AnalyzeType.SAMPLE);
            if (latest != null) {
                updated.setUpdateTime(latest);
            }
        }
        metas.forEach(updated::addColumnStatsMeta);
        try {
            // lets followers invalidate their cache at replay without resolving the table
            updated.setTableUUID(table.getUUID());
        } catch (Exception e) {
            LOG.warn("Failed to resolve table UUID for external basic stats meta, table: {}.{}.{}", catalogName,
                    db.getFullName(), table.getName(), e);
        }
        return updated;
    }

    // A column new to the statistics is not recorded from a small part of its first sample (see
    // connector_table_analyze_min_column_coverage_ratio).
    private boolean isTooSparse(int count) {
        int cap = Config.connector_table_query_trigger_max_sample_partitions;
        int expected = Math.min(Config.statistic_sample_collect_partition_size, collectablePartitions.size());
        expected = cap > 0 ? Math.min(expected, cap) : expected;
        return count < Config.connector_table_analyze_min_column_coverage_ratio * expected;
    }

    // Which columns got rows for which partitions of this batch since it was planned.
    @VisibleForTesting
    String buildProgressSQL() {
        return "SELECT column_name, partition_name FROM " + StatsConstants.EXTERNAL_FULL_STATISTICS_TABLE_NAME
                + " WHERE " + columnPredicate(table, columns) + " AND partition_name IN ("
                + quoted(partitions.stream().map(p -> ExternalFullStatisticsCollectJob.partitionNameKey(table, p))
                        .collect(Collectors.toList()))
                + ") GROUP BY column_name, partition_name HAVING unix_timestamp(max(update_time)) >= "
                + planTimeSeconds;
    }

    private Map<String, Integer> countCollectedPartitions(ConnectContext context) {
        String select = "SELECT column_name, count(distinct partition_name) FROM "
                + StatsConstants.EXTERNAL_FULL_STATISTICS_TABLE_NAME + " WHERE " + columnPredicate(table, columns);
        Map<String, Integer> counts = new HashMap<>();
        addCounts(counts, ExternalFullStatisticsCollectJob.executeRepoDQL(context,
                select + " GROUP BY column_name"), 1);
        for (List<String> names : Lists.partition(invalidStoredNames, NAMES_PER_QUERY)) {
            addCounts(counts, ExternalFullStatisticsCollectJob.executeRepoDQL(context, select
                    + " AND partition_name IN (" + quoted(names) + ") GROUP BY column_name"), -1);
        }
        return counts;
    }

    private void addCounts(Map<String, Integer> counts, List<JsonArray> rows, int sign) {
        Map<String, String> storedToReal = StatisticUtils.externalStoredToRealColumnNames(columns);
        for (JsonArray row : rows) {
            String column = row.get(0).getAsString();
            counts.merge(storedToReal.getOrDefault(column, column), sign * row.get(1).getAsInt(), Integer::sum);
        }
    }

    static String columnPredicate(Table table, Collection<String> columns) {
        return StatisticSQLBuilder.buildTableUUIDInPredicate(table.getUUID()) + " AND column_name IN ("
                + quoted(StatisticUtils.toStoredExternalColumnNames(columns)) + ")";
    }

    static String quoted(Collection<String> values) {
        return values.stream().map(v -> "'" + SqlUtils.escapeSqlString(v) + "'").collect(Collectors.joining(", "));
    }
}
