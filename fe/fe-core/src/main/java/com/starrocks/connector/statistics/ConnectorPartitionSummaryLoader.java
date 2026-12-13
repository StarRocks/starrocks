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
import java.util.List;
import java.util.Map;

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

    // The most analyzed partitions of a column whose rows and value ranges are kept; a column with more plans from the
    // whole-table aggregate.
    @VisibleForTesting
    static long maxPartitions = 200_000L;

    // Rows one load reads at most, over all its columns (a row per partition and column): room for two columns at
    // the default partition limit.
    static final long MAX_ROWS_PER_LOAD = 400_000L;

    /**
     * The summary of each of {@code columns} that has statistics rows; a column with more partitions than
     * {@link #maxPartitions} or whose rows cannot be read is left out: the
     * aggregate alone still plans the table.
     *
     * <p>Each column is read by its own query, so one column with too many partitions costs only its own summary
     * instead of every column of the load. The rows one load reads in total stay within {@link #MAX_ROWS_PER_LOAD}:
     * a column that would take more than what is left is left out.
     */
    public static Map<String, ConnectorPartitionSummary> load(ConnectContext context, Table table, String tableUUID,
                                                              List<String> columns) {
        return load(context, table, tableUUID, columns, MAX_ROWS_PER_LOAD);
    }

    @VisibleForTesting
    static Map<String, ConnectorPartitionSummary> load(ConnectContext context, Table table, String tableUUID,
                                                       List<String> columns, long maxRowsPerLoad) {
        if (columns.isEmpty()) {
            return Map.of();
        }
        Map<String, ConnectorPartitionSummary> result = new HashMap<>();
        long remainingRows = maxRowsPerLoad;
        for (String column : columns) {
            long columnLimit = Math.min(maxPartitions, remainingRows);
            if (columnLimit <= 0) {
                break;
            }
            try {
                // one row past the limit tells a column that is over it from one that is exactly at it
                String sql = StatisticSQLBuilder.buildQueryExternalPartitionSummarySQL(tableUUID, List.of(column),
                        columnLimit + 1);
                List<Row> rows = new ArrayList<>();
                List<TResultBatch> batches = SimpleExecutor.getRepoExecutor().executeDQL(sql, context);
                for (TResultBatch batch : ListUtils.emptyIfNull(batches)) {
                    for (ByteBuffer buffer : batch.getRows()) {
                        String json = Unpooled.copiedBuffer(buffer).toString(StandardCharsets.UTF_8);
                        JsonArray data = JsonParser.parseString(json).getAsJsonObject().get("data").getAsJsonArray();
                        rows.add(new Row(string(data, 0), string(data, 1), number(data, 2), number(data, 3),
                                number(data, 4), string(data, 5), string(data, 6)));
                    }
                }
                remainingRows -= rows.size();
                result.putAll(build(table, rows, columnLimit));
            } catch (Exception e) {
                LOG.warn("Failed to load the per-partition statistics of {}.{}", table.getName(), column, e);
            }
        }
        return result;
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
        // a double tells wide decimals apart no better than it does big integers
        if (type.isDecimalOfAnyVersion() && type.getPrecision() > 15) {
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
                boolean knownBounds = row.rowCount() > row.nullCount() && row.min() != null
                        && row.max() != null && !row.max().isEmpty();
                stringMins[i] = knownBounds ? row.min() : null;
                stringMaxs[i] = knownBounds ? row.max() : null;
            } else {
                mins[i] = toDouble(type, row.min());
                maxs[i] = toDouble(type, row.max());
            }
        }
        long[] nameHashes = new long[n];
        for (int i = 0; i < n; i++) {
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
