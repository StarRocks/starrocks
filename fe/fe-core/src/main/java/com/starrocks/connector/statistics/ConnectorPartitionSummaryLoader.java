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
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.util.DateUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.statistic.StatisticSQLBuilder;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import io.netty.buffer.Unpooled;
import org.apache.commons.collections4.ListUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static com.starrocks.sql.optimizer.Utils.getLongFromDateTime;

/**
 * Reads the per-partition rows behind the aggregated column statistics of an external table, for the columns the
 * table is partitioned by (see {@link ConnectorPartitionSummary}). Reads the internal statistics table only.
 */
public final class ConnectorPartitionSummaryLoader {
    private static final Logger LOG = LogManager.getLogger(ConnectorPartitionSummaryLoader.class);

    private ConnectorPartitionSummaryLoader() {
    }

    /** One (partition, column) row of external_column_statistics. */
    @VisibleForTesting
    record Row(String partitionName, String columnName, long rowCount, long nullCount, long distinctCount,
               String min, String max) {
    }

    // The most analyzed partitions of a column whose rows and value ranges are kept one by one. A summary takes about
    // 48 bytes per partition, so the default 200,000 is near the 10 MB the statistics cache takes in one entry, and
    // planning walks it entry by entry. A table without a way to merge plans from the whole-table aggregate over the
    // limit, with an estimate off by the skew of the values, so the limit stays that high. A table that can merge a
    // partition column per value (Table#getPartitionSummaryMergeableColumnNames, see loadGrouped) still counts a
    // filter on that column exactly over the limit: it takes the lower connector_partition_summary_mergeable_max_partitions
    // (20,000 by default, about 1 MB a column), saving FE memory and planning time.
    public static long maxPartitions(Table table) {
        return table != null && !mergeableColumns(table).isEmpty()
                ? Config.connector_partition_summary_mergeable_max_partitions
                : Config.connector_partition_summary_max_partitions;
    }

    // The partition columns the table can merge per value (lower-cased) whose type a summary can hold at all: a column
    // no summary is built for cannot stand in for the partitions over the limit.
    static Set<String> mergeableColumns(Table table) {
        Set<String> declared = table.getPartitionSummaryMergeableColumnNames();
        if (declared.isEmpty()) {
            return declared;
        }
        Set<String> result = new HashSet<>();
        for (String column : declared) {
            Type type = StatisticUtils.getQueryStatisticsColumnType(table, column);
            if (type != null && canSummarize(type)) {
                result.add(column.toLowerCase(Locale.ROOT));
            }
        }
        return result;
    }

    // a type ANALYZE keeps no bounds for has nothing to summarize; a double tells wide decimals apart no better than
    // it does big integers
    static boolean canSummarize(Type type) {
        return type.canStatistic() && !(type.isDecimalOfAnyVersion() && type.getPrecision() > 15);
    }

    // Rows one load reads at most, over all its columns (a row per partition and column): room for two columns at
    // the partition limit.
    static long maxRowsPerLoad(Table table) {
        return 2 * maxPartitions(table);
    }

    /**
     * The summary of each of {@code columns} that has statistics rows; a column with more partitions than
     * {@link #maxPartitions(Table)} or whose rows cannot be read is left out: the
     * aggregate alone still plans the table.
     *
     * <p>Each column is read by its own query, so one column with too many partitions costs only its own summary
     * instead of every column of the load. The rows one load reads in total stay within {@link #maxRowsPerLoad(Table)}:
     * a column that would take more than what is left is left out, and added to {@code overBudget}: it may be within
     * the partition limit, so it is left out for the budget alone, not for its own partitions.
     */
    public static Map<String, ConnectorPartitionSummary> load(ConnectContext context, Table table, String tableUUID,
                                                              List<String> columns, List<String> overBudget) {
        return load(context, table, tableUUID, columns, maxRowsPerLoad(table), overBudget);
    }

    @VisibleForTesting
    static Map<String, ConnectorPartitionSummary> load(ConnectContext context, Table table, String tableUUID,
                                                       List<String> columns, long maxRowsPerLoad,
                                                       List<String> overBudget) {
        if (columns.isEmpty()) {
            return Map.of();
        }
        Map<String, ConnectorPartitionSummary> result = new HashMap<>();
        long maxPartitions = maxPartitions(table);
        long remainingRows = maxRowsPerLoad;
        for (String column : columns) {
            long columnLimit = Math.min(maxPartitions, remainingRows);
            if (columnLimit <= 0) {
                overBudget.add(column);
                continue;
            }
            try {
                // one row past the limit tells a column that is over it from one that is exactly at it
                String sql = StatisticSQLBuilder.buildQueryExternalPartitionSummarySQL(tableUUID, List.of(column),
                        columnLimit + 1);
                // a long column name comes back as its stored hash
                List<Row> rows = executeRows(sql, context).stream().map(row -> new Row(row.partitionName(), column,
                        row.rowCount(), row.nullCount(), row.distinctCount(), row.min(), row.max())).toList();
                remainingRows -= rows.size();
                if (rows.size() > columnLimit && columnLimit < maxPartitions) {
                    // cut short by the budget, not by the partition limit
                    overBudget.add(column);
                }
                result.putAll(build(table, rows, columnLimit));
            } catch (Exception e) {
                LOG.warn("Failed to load the per-partition statistics of {}.{}", table.getName(), column, e);
            }
        }
        return result;
    }

    /**
     * The summaries of {@code columns}, identity partition columns, with each column's partitions merged per value:
     * an entry is all the partitions of one value, so a table with many partitions over few values of the column (a
     * tenant next to a date) keeps one entry per value. Each column is merged on its own values, so its summary
     * answers a predicate on that column only; it never lines up with another column's (see buildColumn). No
     * partition name hashes: the entries are not partitions. A column with more values than {@link #maxPartitions(Table)},
     * whose rows cannot be read, or past what is left of the load budget, is left out.
     */
    public static Map<String, ConnectorPartitionSummary> loadGrouped(ConnectContext context, Table table,
                                                                     String tableUUID, List<String> columns) {
        Map<String, ConnectorPartitionSummary> result = new HashMap<>();
        long remainingRows = maxRowsPerLoad(table);
        for (String column : columns) {
            long columnLimit = Math.min(maxPartitions(table), remainingRows);
            if (columnLimit <= 0) {
                break;
            }
            try {
                Type type = StatisticUtils.getQueryStatisticsColumnType(table, column);
                if (type == null) {
                    continue;
                }
                String sql = StatisticSQLBuilder.buildQueryExternalGroupedPartitionSummarySQL(tableUUID, column,
                        columnLimit + 1);
                List<Row> rows = new ArrayList<>();
                for (Row row : executeRows(sql, context)) {
                    // the value is the entry's bounds; the NULL value is a group of its own
                    String value = row.partitionName();
                    rows.add(new Row(value == null ? "\u0000" : value, row.columnName(), row.rowCount(),
                            row.nullCount(), row.distinctCount(), value, value));
                }
                if (rows.size() > columnLimit) {
                    // over the limit: dropped, and its rows leave the budget of the next column as they found it
                    continue;
                }
                remainingRows -= rows.size();
                ConnectorPartitionSummary summary = buildColumn(type, rows, column);
                if (summary != null) {
                    result.put(column, summary);
                }
            } catch (Exception e) {
                LOG.warn("Failed to load the grouped per-partition statistics of {}.{}", table.getName(), column, e);
            }
        }
        return result;
    }

    private static List<Row> executeRows(String sql, ConnectContext context) {
        List<Row> rows = new ArrayList<>();
        // a statement of its own: the time an earlier statement on this context waited in the query queue
        // (pendingTimeSecond) is not added to this one's timeout
        if (context != null) {
            context.setStartTime();
        }
        List<TResultBatch> batches = SimpleExecutor.getRepoExecutor().executeDQL(sql, context);
        for (TResultBatch batch : ListUtils.emptyIfNull(batches)) {
            for (ByteBuffer buffer : batch.getRows()) {
                String json = Unpooled.copiedBuffer(buffer).toString(StandardCharsets.UTF_8);
                JsonArray data = JsonParser.parseString(json).getAsJsonObject().get("data").getAsJsonArray();
                // the merged rows (loadGrouped) carry no min / max of their own
                rows.add(new Row(string(data, 0), string(data, 1), number(data, 2), number(data, 3),
                        number(data, 4), data.size() > 5 ? string(data, 5) : null,
                        data.size() > 6 ? string(data, 6) : null));
            }
        }
        return rows;
    }

    // rows come ordered by (column_name, partition_name)
    @VisibleForTesting
    static Map<String, ConnectorPartitionSummary> build(Table table, List<Row> rows, long maxPartitions) {
        Map<String, List<Row>> byColumn = new HashMap<>();
        for (Row row : rows) {
            if (row.partitionName() != null && row.columnName() != null) {
                byColumn.computeIfAbsent(row.columnName(), k -> new ArrayList<>()).add(row);
            }
        }
        Map<String, ConnectorPartitionSummary> result = new HashMap<>();
        for (Map.Entry<String, List<Row>> entry : byColumn.entrySet()) {
            List<Row> columnRows = entry.getValue();
            Type type = StatisticUtils.getQueryStatisticsColumnType(table, entry.getKey());
            if (type == null || columnRows.size() > maxPartitions) {
                continue;
            }
            ConnectorPartitionSummary summary = buildColumn(type, columnRows);
            if (summary != null) {
                result.put(entry.getKey(), summary);
            }
        }
        return result;
    }

    // null when the column's min / max cannot be compared reliably, the estimate then keeps the table-wide statistics
    @VisibleForTesting
    static ConnectorPartitionSummary buildColumn(Type type, List<Row> rows) {
        return buildColumn(type, rows, null);
    }

    // groupedOn: null when each row is one partition, whose name hash is kept; otherwise the column whose values the
    // rows merge partitions on (loadGrouped). It goes into the fingerprint: summaries grouped on different columns can
    // carry the same values in the same order, and must not be combined entry by entry.
    @VisibleForTesting
    static ConnectorPartitionSummary buildColumn(Type type, List<Row> rows, String groupedOn) {
        boolean partitionRows = groupedOn == null;
        if (!canSummarize(type)) {
            return null;
        }
        if (type.isDatetime() && rows.stream().anyMatch(r -> hasFraction(r.min()) || hasFraction(r.max()))) {
            // bounds are kept to the second: partitions inside one second could not be told apart
            return null;
        }
        int n = rows.size();
        long[] rowCounts = new long[n];
        long[] nullCounts = new long[n];
        double[] distinctCounts = new double[n];
        boolean isString = type.getPrimitiveType().isCharFamily();
        double[] mins = isString ? null : new double[n];
        double[] maxs = isString ? null : new double[n];
        String[] stringMins = isString ? new String[n] : null;
        String[] stringMaxs = isString ? new String[n] : null;
        Hasher hasher = Hashing.murmur3_128().newHasher();
        if (!partitionRows) {
            hasher.putByte((byte) 1).putString(groupedOn.toLowerCase(Locale.ROOT), StandardCharsets.UTF_8)
                    .putByte((byte) 0);
        }
        for (int i = 0; i < n; i++) {
            Row row = rows.get(i);
            hasher.putString(row.partitionName(), StandardCharsets.UTF_8).putByte((byte) 0);
            rowCounts[i] = row.rowCount();
            nullCounts[i] = row.nullCount();
            distinctCounts[i] = row.distinctCount();
            if (isString) {
                // ANALYZE writes a missing bound as '' (IFNULL(MIN(..), '')). With a non-empty max, an empty min is
                // the empty string itself, the smallest string; an empty max leaves the partition's bounds unknown
                // (null), which keeps the partition in every estimate and out of the covered spans.
                // A merged entry's bounds are its value itself, NULL only for the all-NULL group: there an empty
                // string is a value like any other.
                boolean knownBounds = row.rowCount() > row.nullCount() && row.min() != null
                        && row.max() != null && (!partitionRows || !row.max().isEmpty());
                stringMins[i] = knownBounds ? row.min() : null;
                // a merged entry's bounds are its one value: keep one string, not two equal copies
                stringMaxs[i] = !knownBounds ? null : partitionRows ? row.max() : stringMins[i];
            } else {
                mins[i] = toDouble(type, row.min());
                maxs[i] = toDouble(type, row.max());
            }
        }
        long[] nameHashes = partitionRows ? new long[n] : null;
        for (int i = 0; partitionRows && i < n; i++) {
            nameHashes[i] = ConnectorPartitionSummary.hashPartitionName(rows.get(i).partitionName());
        }
        return new ConnectorPartitionSummary(rowCounts, nullCounts, distinctCounts, mins, maxs, stringMins,
                stringMaxs, hasher.hash().asLong(), nameHashes);
    }

    // The same domain ColumnBasicStatsCacheLoader gives a column's min / max; NaN when absent or unreadable.
    @VisibleForTesting
    static double toDouble(Type type, String value) {
        if (value == null || value.isEmpty()) {
            return Double.NaN;
        }
        try {
            if (type.getPrimitiveType().equals(PrimitiveType.DATE)) {
                return getLongFromDateTime(DateUtils.parseStringWithDefaultHSM(value, DateUtils.DATE_FORMATTER_UNIX));
            } else if (type.getPrimitiveType().equals(PrimitiveType.DATETIME)) {
                return getLongFromDateTime(DateUtils.parseDatTimeString(value));
            }
            return Double.parseDouble(value);
        } catch (Exception e) {
            return Double.NaN;
        }
    }

    private static boolean hasFraction(String value) {
        int dot = value == null ? -1 : value.indexOf('.');
        return dot >= 0 && value.substring(dot + 1).chars().anyMatch(ch -> ch >= '1' && ch <= '9');
    }

    private static String string(JsonArray data, int i) {
        JsonElement element = data.get(i);
        return element.isJsonNull() ? null : element.getAsString();
    }

    private static long number(JsonArray data, int i) {
        JsonElement element = data.get(i);
        return element.isJsonNull() ? 0 : element.getAsLong();
    }
}
