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
        long saved = ConnectorPartitionSummaryLoader.maxPartitions;
        ConnectorPartitionSummaryLoader.maxPartitions = 7;
        try {
            Map<String, ConnectorPartitionSummary> result = ConnectorPartitionSummaryLoader.load(null,
                    new Table(Table.TableType.ICEBERG), "uuid", List.of("bad", "good"));
            assertEquals(Map.of("good", summary), result);
            assertEquals(2, queries.size());
            assertTrue(queries.get(1).endsWith("LIMIT 8"), queries.get(1));
            assertNull(result.get("bad"));
        } finally {
            ConnectorPartitionSummaryLoader.maxPartitions = saved;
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
        long saved = ConnectorPartitionSummaryLoader.maxPartitions;
        ConnectorPartitionSummaryLoader.maxPartitions = 7;
        try {
            ConnectorPartitionSummaryLoader.load(null, new Table(Table.TableType.ICEBERG), "uuid",
                    List.of("a", "b", "c"), 10);
            // a reads up to 7 and gets 6 rows, b reads up to the 4 left, c is not read at all
            assertEquals(2, queries.size());
            assertTrue(queries.get(0).endsWith("LIMIT 8"), queries.get(0));
            assertTrue(queries.get(1).endsWith("LIMIT 5"), queries.get(1));
            assertEquals(List.of(7L, 4L), limits);
        } finally {
            ConnectorPartitionSummaryLoader.maxPartitions = saved;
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
