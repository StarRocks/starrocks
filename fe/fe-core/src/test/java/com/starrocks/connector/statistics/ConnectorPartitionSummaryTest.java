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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.statistic.ColumnStatsMeta;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ConnectorPartitionSummaryTest {
    private static ConnectorTableColumnStats stats(long collectedPartitions) {
        return new ConnectorTableColumnStats(ColumnStatistic.unknown(), 100, "", collectedPartitions, 0);
    }

    @Test
    public void testPartitionLimit() {
        assertTrue(ConnectorColumnStatsCacheLoader.isWithinPartitionLimit(stats(100000), 100000));
        assertFalse(ConnectorColumnStatsCacheLoader.isWithinPartitionLimit(stats(100001), 100000));
        // a backend that did not report the partition count leaves the query's LIMIT to bound it
        assertTrue(ConnectorColumnStatsCacheLoader.isWithinPartitionLimit(stats(0), 100000));
        // 0 turns the per-partition estimate off
        assertFalse(ConnectorColumnStatsCacheLoader.isWithinPartitionLimit(stats(10), 0));
    }

    // a column whose NDV is well over the limit is not merged per value: the groups would not fit
    @Test
    public void testGroupedNdvGate() {
        ConnectorTableColumnStats wide = new ConnectorTableColumnStats(
                ColumnStatistic.builder().setDistinctValuesCount(1_000_000).build(), 100, "", 300000, 0);
        ConnectorTableColumnStats narrow = new ConnectorTableColumnStats(
                ColumnStatistic.builder().setDistinctValuesCount(20_500).build(), 100, "", 300000, 0);
        assertFalse(ConnectorColumnStatsCacheLoader.mayFitWhenGrouped(wide, 20000));
        // an HLL estimate a little over the limit is still tried
        assertTrue(ConnectorColumnStatsCacheLoader.mayFitWhenGrouped(narrow, 20000));
        // unknown NDV: tried
        assertTrue(ConnectorColumnStatsCacheLoader.mayFitWhenGrouped(stats(300000), 20000));
    }

    // a merged string entry keeps its value once, and is weighed once
    @Test
    public void testGroupedStringKeptOnce() {
        String value = "x".repeat(120);
        List<ConnectorPartitionSummaryLoader.Row> rows = List.of(
                new ConnectorPartitionSummaryLoader.Row(value, "t", 10, 0, 1, value, new String(value)),
                new ConnectorPartitionSummaryLoader.Row("", "t", 10, 0, 1, "", ""),
                new ConnectorPartitionSummaryLoader.Row("\u0000", "t", 5, 5, 0, null, null));
        ConnectorPartitionSummary grouped = ConnectorPartitionSummaryLoader.buildColumn(VarcharType.VARCHAR, rows, "t");
        ConnectorPartitionSummary perPartition = ConnectorPartitionSummaryLoader.buildColumn(VarcharType.VARCHAR, rows);
        assertTrue(grouped.stringMin(0) == grouped.stringMax(0));
        assertEquals("", grouped.stringMax(1));
        assertNull(grouped.stringMax(2));
        // 16 + 3 entries * 24 + 3 * 80 + the 120 chars once (2 bytes each) + the point index of the two values
        assertEquals(16 + 3 * 24 + 3 * 80 + 240 + 2 * 64, grouped.estimatedBytes());
        // one partition per row, the min and max are each kept (and the partition name hashes)
        assertEquals(16 + 3 * 32 + 3 * 80 + 2 * 240, perPartition.estimatedBytes());
    }

    private static Table mergeableTable(Column column) {
        return new Table(1, "t", Table.TableType.ICEBERG, List.of(column)) {
            @Override
            public java.util.Set<String> getPartitionSummaryMergeableColumnNames() {
                return java.util.Set.of(column.getName());
            }
        };
    }

    // Merged columns share one read budget: the one with the fewest values goes first
    @Test
    public void testFewestValuesMergedFirst() {
        Map<String, ConnectorTableColumnStats> stats = new HashMap<>();
        for (Map.Entry<String, Integer> entry : Map.of("a_wide", 19_999, "b_wide", 19_999, "z_tenant", 10).entrySet()) {
            stats.put(entry.getKey(), new ConnectorTableColumnStats(
                    ColumnStatistic.builder().setDistinctValuesCount(entry.getValue()).build(), 100, "", 300000, 0));
        }
        stats.put("unknown", stats(300000));
        assertEquals(List.of("z_tenant", "a_wide", "b_wide", "unknown"), ConnectorColumnStatsCacheLoader
                .fewestValuesFirst(List.of("unknown", "b_wide", "a_wide", "z_tenant"), stats));
    }

    // A column left out of the per-partition load for its row budget alone is retried merged too, but after the
    // columns over the limit, which have no other way: the one with a single value must not take the budget the
    // two wide ones need, as it would sorted among them by values.
    @Test
    public void testBudgetLeftOutRetriedAfterOverLimit() {
        Map<String, ConnectorTableColumnStats> stats = new HashMap<>();
        for (Map.Entry<String, Integer> entry : Map.of("a_wide", 100, "b_wide", 100, "tenant", 1, "region", 3,
                "loaded", 1, "other", 1).entrySet()) {
            stats.put(entry.getKey(), new ConnectorTableColumnStats(
                    ColumnStatistic.builder().setDistinctValuesCount(entry.getValue()).build(), 100, "", 100, 0));
        }
        java.util.Set<String> mergeable = java.util.Set.of("a_wide", "b_wide", "tenant", "region", "loaded");
        // "loaded" got a summary after all, "other" cannot be merged, "b_wide" is listed in both
        List<String> overBudget = List.of("region", "loaded", "other", "b_wide", "tenant");
        assertEquals(List.of("a_wide", "b_wide", "tenant", "region"), ConnectorColumnStatsCacheLoader
                .groupedCandidates(List.of("b_wide", "a_wide"), overBudget, java.util.Set.of("loaded"), mergeable,
                        stats, 100));
        // nothing left out: the columns over the limit as before
        assertEquals(List.of("a_wide", "b_wide"), ConnectorColumnStatsCacheLoader.groupedCandidates(
                List.of("b_wide", "a_wide"), List.of(), java.util.Set.of(), mergeable, stats, 100));
    }

    // A column whose partition count the backend did not report was loaded as if under the limit: when no summary
    // came back it is retried merged, like a column known to be over the limit
    @Test
    public void testUnreportedCountRetriedMerged() {
        Map<String, ConnectorTableColumnStats> stats = Map.of("unreported", stats(0), "reported", stats(10),
                "loaded", stats(0));
        ConnectorPartitionSummary summary = ConnectorPartitionSummaryLoader.buildColumn(IntegerType.INT,
                List.of(new ConnectorPartitionSummaryLoader.Row("p1", "loaded", 1, 0, 1, "1", "1")));
        assertEquals(List.of("unreported"), ConnectorColumnStatsCacheLoader.unreportedOverLimit(
                List.of("unreported", "reported", "loaded"), stats, Map.of("loaded", summary)));
    }

    // A table that can merge a partition column per value takes the lower limit; one that cannot keeps the higher
    @Test
    public void testPartitionLimitFollowsMergeability() {
        Table mergeable = mergeableTable(new Column("tenant", IntegerType.BIGINT));
        // a column no summary is built for does not stand in for the partitions over the limit
        Table wideDecimal = mergeableTable(new Column("tenant", com.starrocks.type.TypeFactory.createDecimalV3Type(
                com.starrocks.type.PrimitiveType.DECIMAL128, 20, 2)));
        // nor does a type ANALYZE keeps no bounds for
        Table binary = mergeableTable(new Column("tenant", com.starrocks.type.VarbinaryType.VARBINARY));
        Table plain = new Table(Table.TableType.HIVE);
        long savedMax = Config.connector_partition_summary_max_partitions;
        long savedMergeable = Config.connector_partition_summary_mergeable_max_partitions;
        try {
            assertEquals(200_000, ConnectorPartitionSummaryLoader.maxPartitions(plain));
            assertEquals(20_000, ConnectorPartitionSummaryLoader.maxPartitions(mergeable));
            assertEquals(200_000, ConnectorPartitionSummaryLoader.maxPartitions(wideDecimal));
            assertEquals(200_000, ConnectorPartitionSummaryLoader.maxPartitions(binary));
            Config.connector_partition_summary_max_partitions = 9;
            Config.connector_partition_summary_mergeable_max_partitions = 7;
            assertEquals(9, ConnectorPartitionSummaryLoader.maxPartitions(plain));
            assertEquals(18, ConnectorPartitionSummaryLoader.maxRowsPerLoad(plain));
            assertEquals(7, ConnectorPartitionSummaryLoader.maxPartitions(mergeable));
            assertEquals(14, ConnectorPartitionSummaryLoader.maxRowsPerLoad(mergeable));
            // nothing to merge by default
            assertTrue(new Table(Table.TableType.ICEBERG).getPartitionSummaryMergeableColumnNames().isEmpty());
        } finally {
            Config.connector_partition_summary_max_partitions = savedMax;
            Config.connector_partition_summary_mergeable_max_partitions = savedMergeable;
        }
    }

    @Test
    public void testSampledColumnIsSkipped() {
        LocalDateTime now = LocalDateTime.now();
        assertTrue(ConnectorColumnStatsCacheLoader.isSampled(
                new ColumnStatsMeta("c", StatsConstants.AnalyzeType.SAMPLE, now)));
        assertFalse(ConnectorColumnStatsCacheLoader.isSampled(
                new ColumnStatsMeta("c", StatsConstants.AnalyzeType.FULL, now)));
        // metadata not committed yet: not a reason to skip
        assertFalse(ConnectorColumnStatsCacheLoader.isSampled(null));
    }

    @Test
    public void testMinMaxDomain() {
        assertEquals(42, ConnectorPartitionSummaryLoader.toDouble(IntegerType.BIGINT, "42"));
        assertEquals(Utils.getLongFromDateTime(LocalDateTime.of(2026, 10, 28, 1, 2, 3)),
                ConnectorPartitionSummaryLoader.toDouble(DateType.DATETIME, "2026-10-28 01:02:03"));
        assertEquals(Utils.getLongFromDateTime(LocalDateTime.of(2026, 10, 28, 0, 0, 0)),
                ConnectorPartitionSummaryLoader.toDouble(DateType.DATE, "2026-10-28"));
        assertTrue(Double.isNaN(ConnectorPartitionSummaryLoader.toDouble(IntegerType.BIGINT, "")));
        assertTrue(Double.isNaN(ConnectorPartitionSummaryLoader.toDouble(IntegerType.BIGINT, null)));
        assertTrue(Double.isNaN(ConnectorPartitionSummaryLoader.toDouble(IntegerType.BIGINT, "not a number")));
    }

    // Each column is loaded by its own bounded query: a column that fails to load, or has too many partitions,
    // leaves the other columns' summaries in place.
    @Test
    public void testLoadIsPerColumn() {
        List<String> queries = new ArrayList<>();
        new MockUp<SimpleExecutor>() {
            @Mock
            public List<TResultBatch> executeDQL(String sql, ConnectContext context) {
                queries.add(sql);
                if (sql.contains("'bad'")) {
                    throw new RuntimeException("query failed");
                }
                return List.of();
            }
        };
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(new long[] {1}, new long[] {0},
                new double[] {1}, new double[] {1}, new double[] {1}, null, null, 1);
        new MockUp<ConnectorPartitionSummaryLoader>() {
            @Mock
            Map<String, ConnectorPartitionSummary> build(Table table, List<ConnectorPartitionSummaryLoader.Row> rows,
                                                         long maxPartitions) {
                String sql = queries.get(queries.size() - 1);
                Map<String, ConnectorPartitionSummary> result = new HashMap<>();
                if (sql.contains("'good'")) {
                    result.put("good", summary);
                }
                return result;
            }
        };
        long saved = Config.connector_partition_summary_max_partitions;
        Config.connector_partition_summary_max_partitions = 7;
        try {
            Map<String, ConnectorPartitionSummary> result = ConnectorPartitionSummaryLoader.load(null,
                    new Table(Table.TableType.ICEBERG), "uuid", List.of("bad", "good"), new ArrayList<>());
            assertEquals(Map.of("good", summary), result);
            assertEquals(2, queries.size());
            assertTrue(queries.get(1).endsWith("LIMIT 8"), queries.get(1));
            assertNull(result.get("bad"));
        } finally {
            Config.connector_partition_summary_max_partitions = saved;
        }
    }

    // The rows of one load stay within its budget: a column is read up to what is left of it, and a column cut
    // short by the budget is built against that bound, so it is left out instead of summarized from part of its rows.
    @Test
    public void testLoadRowBudget() {
        List<String> queries = new ArrayList<>();
        new MockUp<SimpleExecutor>() {
            @Mock
            public List<TResultBatch> executeDQL(String sql, ConnectContext context) {
                queries.add(sql);
                List<java.nio.ByteBuffer> rows = new ArrayList<>();
                for (int i = 0; i < 6; i++) {
                    rows.add(java.nio.ByteBuffer.wrap(("{\"data\": [\"p" + i + "\", \"c\", 1, 0, 1, \"1\", \"1\"]}")
                            .getBytes(java.nio.charset.StandardCharsets.UTF_8)));
                }
                TResultBatch batch = new TResultBatch();
                batch.setRows(rows);
                return List.of(batch);
            }
        };
        List<Long> limits = new ArrayList<>();
        new MockUp<ConnectorPartitionSummaryLoader>() {
            @Mock
            Map<String, ConnectorPartitionSummary> build(Table table, List<ConnectorPartitionSummaryLoader.Row> rows,
                                                         long maxPartitions) {
                limits.add(maxPartitions);
                return Map.of();
            }
        };
        long saved = Config.connector_partition_summary_max_partitions;
        Config.connector_partition_summary_max_partitions = 7;
        try {
            List<String> overBudget = new ArrayList<>();
            ConnectorPartitionSummaryLoader.load(null, new Table(Table.TableType.ICEBERG), "uuid",
                    List.of("a", "b", "c"), 10, overBudget);
            // a reads up to 7 and gets 6 rows, b reads up to the 4 left, c is not read at all
            assertEquals(2, queries.size());
            assertTrue(queries.get(0).endsWith("LIMIT 8"), queries.get(0));
            assertTrue(queries.get(1).endsWith("LIMIT 5"), queries.get(1));
            assertEquals(List.of(7L, 4L), limits);
            // b and c fit the partition limit and are left out for the budget alone: the caller retries them
            assertEquals(List.of("b", "c"), overBudget);

            // a column over the partition limit itself is not left out for the budget
            Config.connector_partition_summary_max_partitions = 5;
            overBudget.clear();
            ConnectorPartitionSummaryLoader.load(null, new Table(Table.TableType.ICEBERG), "uuid",
                    List.of("a"), 100, overBudget);
            assertTrue(overBudget.isEmpty());
        } finally {
            Config.connector_partition_summary_max_partitions = saved;
        }
    }

    // Over the partition limit an identity column is read merged per its own value: one query per column, no other
    // column joined in, all-NULL partitions a group of their own, and no partition name hashes kept. Two columns
    // carrying the same values in the same order do not line up.
    @Test
    public void testLoadGroupedMergesPerOwnValue() {
        List<String> queries = new ArrayList<>();
        new MockUp<SimpleExecutor>() {
            @Mock
            public List<TResultBatch> executeDQL(String sql, ConnectContext context) {
                queries.add(sql);
                String column = sql.contains("'a'") ? "a" : "b";
                List<java.nio.ByteBuffer> rows = new ArrayList<>();
                rows.add(java.nio.ByteBuffer.wrap(("{\"data\": [null, \"" + column + "\", 5, 5, 0, null, null]}")
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8)));
                for (String key : new String[] {"1", "2"}) {
                    rows.add(java.nio.ByteBuffer.wrap(("{\"data\": [\"" + key + "\", \"" + column + "\", 100, 0, 1, \""
                            + key + "\", \"" + key + "\"]}").getBytes(java.nio.charset.StandardCharsets.UTF_8)));
                }
                TResultBatch batch = new TResultBatch();
                batch.setRows(rows);
                return List.of(batch);
            }
        };
        new MockUp<com.starrocks.statistic.StatisticUtils>() {
            @Mock
            public com.starrocks.type.Type getQueryStatisticsColumnType(Table table, String column) {
                return com.starrocks.type.IntegerType.INT;
            }
        };
        long saved = Config.connector_partition_summary_max_partitions;
        Config.connector_partition_summary_max_partitions = 7;
        try {
            Map<String, ConnectorPartitionSummary> result = ConnectorPartitionSummaryLoader.loadGrouped(null,
                    new Table(Table.TableType.ICEBERG), "uuid", List.of("a", "b"));
            assertEquals(2, queries.size());
            for (String sql : queries) {
                assertTrue(sql.contains("if(row_count > null_count, min, NULL) AS v"), sql);
                assertTrue(sql.contains("GROUP BY v, column_name"), sql);
                assertFalse(sql.contains("JOIN"), sql);
                assertTrue(sql.endsWith("LIMIT 8"), sql);
                // a partition analyzed with no rows is no group
                assertTrue(sql.contains("WHERE rn = 1 and row_count > 0"), sql);
                // the value comes back once
                assertTrue(sql.startsWith("SELECT v, column_name, sum(row_count), sum(null_count), "
                        + "cast(hll_union_agg(ndv) as bigint) FROM"), sql);
            }
            ConnectorPartitionSummary a = result.get("a");
            ConnectorPartitionSummary b = result.get("b");
            assertEquals(3, a.size());
            assertNull(a.getPartitionNameHashes());
            assertEquals(5, a.nullCount(0));
            assertEquals(2.0, a.min(2), 0);
            assertEquals(205, a.totalRowCount());
            assertTrue(a.getFingerprint() != b.getFingerprint());
        } finally {
            Config.connector_partition_summary_max_partitions = saved;
        }
    }

    // More values than the limit: no summary rather than part of one
    @Test
    public void testLoadGroupedOverTheLimit() {
        new MockUp<SimpleExecutor>() {
            @Mock
            public List<TResultBatch> executeDQL(String sql, ConnectContext context) {
                List<java.nio.ByteBuffer> rows = new ArrayList<>();
                for (int i = 0; i < 3; i++) {
                    rows.add(java.nio.ByteBuffer.wrap(("{\"data\": [\"" + i + "\", \"k\", 1, 0, 1, \"" + i
                            + "\", \"" + i + "\"]}").getBytes(java.nio.charset.StandardCharsets.UTF_8)));
                }
                TResultBatch batch = new TResultBatch();
                batch.setRows(rows);
                return List.of(batch);
            }
        };
        new MockUp<com.starrocks.statistic.StatisticUtils>() {
            @Mock
            public com.starrocks.type.Type getQueryStatisticsColumnType(Table table, String column) {
                return com.starrocks.type.IntegerType.INT;
            }
        };
        long saved = Config.connector_partition_summary_max_partitions;
        Config.connector_partition_summary_max_partitions = 2;
        try {
            assertTrue(ConnectorPartitionSummaryLoader.loadGrouped(null, new Table(Table.TableType.ICEBERG), "uuid",
                    List.of("k")).isEmpty());
        } finally {
            Config.connector_partition_summary_max_partitions = saved;
        }
    }

    @Test
    public void testEmptyStringBoundKeepsTheColumn() {
        List<ConnectorPartitionSummaryLoader.Row> rows = List.of(
                // the empty string partition: both bounds empty, its bounds are unknown
                new ConnectorPartitionSummaryLoader.Row("p=", "p", 10, 0, 1, "", ""),
                // an empty min under a non-empty max is the empty string value itself
                new ConnectorPartitionSummaryLoader.Row("p=a", "p", 10, 0, 2, "", "a"),
                new ConnectorPartitionSummaryLoader.Row("p=b", "p", 10, 0, 1, "b", "b"),
                // all rows null: no bounds
                new ConnectorPartitionSummaryLoader.Row("p=null", "p", 5, 5, 0, "", ""));
        ConnectorPartitionSummary summary = ConnectorPartitionSummaryLoader.buildColumn(VarcharType.VARCHAR, rows);
        assertTrue(summary != null && summary.isString());
        assertNull(summary.stringMin(0));
        assertNull(summary.stringMax(0));
        assertEquals("", summary.stringMin(1));
        assertEquals("a", summary.stringMax(1));
        assertEquals("b", summary.stringMin(2));
        assertNull(summary.stringMin(3));
    }

    // A summary keeps a hash of each partition's name, in the order of its other arrays
    @Test
    public void testPartitionNameHashes() {
        Table table = new Table(1, "t", Table.TableType.HIVE, List.of(new Column("c", IntegerType.BIGINT)));
        List<ConnectorPartitionSummaryLoader.Row> rows = List.of(
                new ConnectorPartitionSummaryLoader.Row("c=1", "c", 10, 0, 1, "1", "1"),
                new ConnectorPartitionSummaryLoader.Row("c=2", "c", 20, 0, 1, "2", "2"));
        ConnectorPartitionSummary summary = ConnectorPartitionSummaryLoader.build(table, rows, 10).get("c");
        assertArrayEquals(new long[] {ConnectorPartitionSummary.hashPartitionName("c=1"),
                ConnectorPartitionSummary.hashPartitionName("c=2")}, summary.getPartitionNameHashes());
        assertEquals(20, summary.rowCount(1));
    }
}
