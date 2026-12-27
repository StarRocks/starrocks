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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.Config;
import com.starrocks.connector.iceberg.IcebergApiConverter;
import com.starrocks.connector.iceberg.TableTestBase;
import com.starrocks.connector.partitiontraits.IcebergPartitionTraits;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.type.Type;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.starrocks.type.IntegerType.INT;
import static com.starrocks.type.StringType.STRING;

// Direct-value partition columns of a large Iceberg table are collected from partition metadata over a constant
// VALUES list instead of scanning every partition (see ExternalSampleStatisticsCollectJob#buildDirectValueTasks).
public class ExternalSampleDirectValueMetadataTest extends TableTestBase {
    private static final String SCAN_MARKER = "SCAN ";
    private static final List<String> ICEBERG_NULLS = List.of(IcebergApiConverter.PARTITION_NULL_VALUE);

    private int savedSampleSize;
    // Partitions handed to the scan path, per column.
    private final Map<String, List<String>> scanned = new HashMap<>();

    @BeforeEach
    public void setUpMocks() {
        savedSampleSize = Config.statistic_sample_collect_partition_size;
        Config.statistic_sample_collect_partition_size = 3;
        new MockUp<ExternalFullStatisticsCollectJob>() {
            @Mock
            protected List<ExternalFullStatisticsCollectJob.CollectTask> buildCollectSQLListForColumns(
                    List<String> partitions, List<String> columns, List<Type> types, int parallelism) {
                List<ExternalFullStatisticsCollectJob.CollectTask> tasks = new ArrayList<>();
                for (String column : columns) {
                    scanned.computeIfAbsent(column, k -> new ArrayList<>()).addAll(partitions);
                    tasks.add(new ExternalFullStatisticsCollectJob.CollectTask(partitions, List.of(column),
                            SCAN_MARKER + column));
                }
                return tasks;
            }
        };
    }

    @AfterEach
    public void restore() {
        Config.statistic_sample_collect_partition_size = savedSampleSize;
    }

    private static void mockRowCounts(Map<String, Long> rowCounts) {
        new MockUp<IcebergPartitionTraits>() {
            @Mock
            public Map<String, Long> getExactPartitionRowCounts(List<String> partitionNames) {
                return rowCounts;
            }
        };
    }

    // mockedNativeTableB: (k1 int, k2 int), identity(k2)
    private ExternalSampleStatisticsCollectJob job(List<String> all) {
        IcebergTable table = new IcebergTable(1, mockedNativeTableB.name(), "iceberg_catalog", "resource",
                "iceberg_db", mockedNativeTableB.name(), "",
                Lists.newArrayList(new Column("k1", INT), new Column("k2", INT)), mockedNativeTableB,
                Maps.newHashMap());
        return new ExternalSampleStatisticsCollectJob("iceberg_catalog", new Database(1, "iceberg_db"), table,
                all.subList(0, 1), List.of("k1", "k2"), List.of(INT, INT), StatsConstants.AnalyzeType.SAMPLE,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(), all);
    }

    private static List<String> partitions(int n) {
        List<String> names = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            names.add("k2=" + i);
        }
        return names;
    }

    @Test
    public void testEveryPartitionFromMetadata() {
        int n = ExternalSampleStatisticsCollectJob.METADATA_PARTITIONS_PER_QUERY * 2 + 5;
        List<String> all = partitions(n);
        Map<String, Long> rows = new HashMap<>();
        all.forEach(p -> rows.put(p, 7L));
        mockRowCounts(rows);

        List<ExternalFullStatisticsCollectJob.CollectTask> tasks =
                job(all).buildDirectValueTasks(List.of("k2"), List.of(INT), 4, 1L);
        Assertions.assertEquals(3, tasks.size());
        Assertions.assertTrue(scanned.isEmpty(), scanned.toString());
        int covered = 0;
        for (ExternalFullStatisticsCollectJob.CollectTask task : tasks) {
            Assertions.assertEquals(List.of("k2"), task.getColumnNames());
            covered += task.getPartitionNames().size();
            String sql = task.getSql();
            // the rows are written by the query itself, in the columns of the statistics table
            Assertions.assertTrue(sql.startsWith("INSERT INTO _statistics_.external_column_statistics("), sql);
            Assertions.assertTrue(sql.contains("hll_raw(v)"), sql);
            Assertions.assertTrue(sql.contains("('k2=1', cast(1 as INT), 7)") || !task.getPartitionNames()
                    .contains("k2=1"), sql);
            // The query must parse: it is run as is by the collection loop.
            Assertions.assertDoesNotThrow(() -> SqlParser.parse(sql, new SessionVariable()));
        }
        Assertions.assertEquals(n, covered);
    }

    @Test
    public void testPartitionsWithoutRowCountsAreScanned() {
        List<String> all = partitions(10);
        Map<String, Long> rows = new HashMap<>();
        all.subList(0, 8).forEach(p -> rows.put(p, 3L));
        mockRowCounts(rows);

        List<ExternalFullStatisticsCollectJob.CollectTask> tasks =
                job(all).buildDirectValueTasks(List.of("k2"), List.of(INT), 4, 1L);
        Assertions.assertEquals(2, tasks.size());
        Assertions.assertEquals(all.subList(0, 8), tasks.get(0).getPartitionNames());
        Assertions.assertEquals(all.subList(8, 10), scanned.get("k2"));
    }

    @Test
    public void testNoRowCountsScansEverything() {
        List<String> all = partitions(10);
        mockRowCounts(Map.of());
        List<ExternalFullStatisticsCollectJob.CollectTask> tasks =
                job(all).buildDirectValueTasks(List.of("k2"), List.of(INT), 4, 1L);
        Assertions.assertEquals(1, tasks.size());
        Assertions.assertEquals(all, scanned.get("k2"));
    }

    @Test
    public void testSmallTableKeepsTheScan() {
        List<String> all = partitions(3);
        Map<String, Long> rows = new HashMap<>();
        all.forEach(p -> rows.put(p, 7L));
        mockRowCounts(rows);
        job(all).buildDirectValueTasks(List.of("k2"), List.of(INT), 4, 1L);
        Assertions.assertEquals(all, scanned.get("k2"));
    }

    @Test
    public void testValuesRow() {
        Assertions.assertEquals("('k2=17', cast(17 as INT), 5)",
                ExternalSampleStatisticsCollectJob.metadataValuesRow("k2=17", 5L, 0, 1, ICEBERG_NULLS, INT));
        Assertions.assertEquals("('k2=null', cast(NULL as INT), 5)",
                ExternalSampleStatisticsCollectJob.metadataValuesRow("k2=null", 5L, 0, 1, ICEBERG_NULLS, INT));
        Assertions.assertEquals("('a=x/b=it''s', 'it''s', 5)",
                ExternalSampleStatisticsCollectJob.metadataValuesRow("a=x/b=it's", 5L, 1, 2, ICEBERG_NULLS,
                        STRING));
        // '/' and '%' are escaped in an Iceberg partition name and decoded back; '=' inside a value stays
        Assertions.assertEquals("('a=x/b=p%2Fq=r%25', 'p/q=r%', 5)",
                ExternalSampleStatisticsCollectJob.metadataValuesRow("a=x/b=p%2Fq=r%25", 5L, 1, 2, ICEBERG_NULLS,
                        STRING));
        // a backslash in a name or value is escaped too, so the parsed literal is the name itself
        Assertions.assertEquals("('a=x/b=c\\\\n', 'c\\\\n', 5)",
                ExternalSampleStatisticsCollectJob.metadataValuesRow("a=x/b=c\\n", 5L, 1, 2, ICEBERG_NULLS,
                        STRING));
        // a partition name too long for the statistics key is written hashed, its value still read from the name
        String longName = "a=" + "x".repeat(StatisticUtils.EXTERNAL_PARTITION_NAME_PK_MAX_BYTES) + "/b=v";
        Assertions.assertEquals("('" + StatisticUtils.toStoredPartitionName(longName) + "', 'v', 5)",
                ExternalSampleStatisticsCollectJob.metadataValuesRow(longName, 5L, 1, 2, ICEBERG_NULLS,
                        STRING));
        // unknown or empty row count, a value that is not the column's type, a name that does not match the spec
        Assertions.assertNull(ExternalSampleStatisticsCollectJob.metadataValuesRow("k2=17", null, 0, 1, ICEBERG_NULLS,
                INT));
        Assertions.assertNull(ExternalSampleStatisticsCollectJob.metadataValuesRow("k2=17", 0L, 0, 1, ICEBERG_NULLS,
                INT));
        Assertions.assertNull(ExternalSampleStatisticsCollectJob.metadataValuesRow("k2=1.5", 5L, 0, 1, ICEBERG_NULLS,
                INT));
        Assertions.assertNull(ExternalSampleStatisticsCollectJob.metadataValuesRow("k2=17", 5L, 0, 2, ICEBERG_NULLS,
                INT));
    }
}
