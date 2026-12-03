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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.common.FeConstants;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.dump.DumpInfo;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.statistic.BasicStatsMeta;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * Test for StatisticsCalcUtils, especially the fix for NPE when partitions are
 * dropped concurrently during query planning.
 */
public class StatisticsCalcUtilsTest {
    private static ConnectContext connectContext;
    private static OptimizerContext optimizerContext;
    private static ColumnRefFactory columnRefFactory;
    private static StarRocksAssert starRocksAssert;
    private static boolean originalRunningUnitTest;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        columnRefFactory = new ColumnRefFactory();
        optimizerContext = OptimizerFactory.mockContext(connectContext, columnRefFactory);

        starRocksAssert = new StarRocksAssert(connectContext);

        String dbName = "statistics_calc_utils_test";
        starRocksAssert.withDatabase(dbName).useDatabase(dbName);
        // Save the original value so we can restore it after the test class finishes,
        // to avoid leaking state into other tests.
        originalRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = false;
    }

    @AfterAll
    public static void afterClass() {
        // Restore the original value to avoid polluting global state for other tests.
        FeConstants.runningUnitTest = originalRunningUnitTest;
    }

    @BeforeEach
    public void before() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `test_partition_table` (\n" +
                "  `k1` int(11) NULL COMMENT \"\",\n" +
                "  `k2` varchar(20) NULL COMMENT \"\",\n" +
                "  `v1` bigint(20) NULL COMMENT \"\"\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "PARTITION BY RANGE (k1)\n" +
                "(\n" +
                "PARTITION p1 VALUES LESS THAN (\"10\"),\n" +
                "PARTITION p2 VALUES LESS THAN (\"20\"),\n" +
                "PARTITION p3 VALUES LESS THAN (\"30\")\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");
    }

    @AfterEach
    public void after() throws Exception {
        starRocksAssert.dropTable("test_partition_table");
    }

    /**
     * Test that getTableRowCount does not throw NPE when selectedPartitionIds
     * contains a partition ID that no longer exists in the table (simulating
     * concurrent partition drop).
     */
    @Test
    public void testGetTableRowCountWithDroppedPartition() throws Exception {
        OlapTable table = (OlapTable) connectContext.getGlobalStateMgr()
                .getLocalMetastore().getDb("statistics_calc_utils_test")
                .getTable("test_partition_table");

        Collection<Partition> partitions = table.getPartitions();
        // Get real partition IDs and add a non-existent one to simulate concurrent drop
        List<Long> partitionIds = partitions.stream()
                .mapToLong(Partition::getId).boxed().collect(Collectors.toList());
        // Derive an id guaranteed to be absent from the current table, instead of hard-coding
        // a magic number that could theoretically collide with a real partition id.
        long nonExistentPartitionId = partitions.stream()
                .mapToLong(Partition::getId).max().orElse(0L) + 1L;
        Assertions.assertFalse(partitionIds.contains(nonExistentPartitionId),
                "derived partition id should not exist in current table");
        partitionIds.add(nonExistentPartitionId);

        for (Partition partition : partitions) {
            partition.getDefaultPhysicalPartition().getLatestBaseIndex().setRowCount(1000);
        }

        List<Column> columns = table.getColumns();
        Column column = columns.get(0);
        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        ColumnRefOperator ref = new ColumnRefOperator(0, column.getType(), column.getName(), true);
        refToColumn.put(ref, column);
        columnToRef.put(column, ref);

        LogicalOlapScanOperator olapScanOperator = new LogicalOlapScanOperator(table,
                refToColumn, columnToRef,
                null, -1, null,
                table.getBaseIndexMetaId(),
                partitionIds,
                null,
                false,
                Lists.newArrayList(),
                Lists.newArrayList(),
                Lists.newArrayList(),
                false);

        // This should NOT throw NPE even though one partition ID doesn't exist
        long rowCount = StatisticsCalcUtils.getTableRowCount(table, olapScanOperator, optimizerContext);

        // Row count should only include existing partitions (3 partitions * 1000 rows each)
        Assertions.assertEquals(3000, rowCount);
    }

    /**
     * Test that getTableRowCount works correctly when all partitions exist.
     */
    @Test
    public void testGetTableRowCountWithAllPartitionsExist() throws Exception {
        OlapTable table = (OlapTable) connectContext.getGlobalStateMgr()
                .getLocalMetastore().getDb("statistics_calc_utils_test")
                .getTable("test_partition_table");

        Collection<Partition> partitions = table.getPartitions();
        List<Long> partitionIds = partitions.stream()
                .mapToLong(Partition::getId).boxed().collect(Collectors.toList());

        for (Partition partition : partitions) {
            partition.getDefaultPhysicalPartition().getLatestBaseIndex().setRowCount(500);
        }

        List<Column> columns = table.getColumns();
        Column column = columns.get(0);
        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        ColumnRefOperator ref = new ColumnRefOperator(0, column.getType(), column.getName(), true);
        refToColumn.put(ref, column);
        columnToRef.put(column, ref);

        LogicalOlapScanOperator olapScanOperator = new LogicalOlapScanOperator(table,
                refToColumn, columnToRef,
                null, -1, null,
                table.getBaseIndexMetaId(),
                partitionIds,
                null,
                false,
                Lists.newArrayList(),
                Lists.newArrayList(),
                Lists.newArrayList(),
                false);

        long rowCount = StatisticsCalcUtils.getTableRowCount(table, olapScanOperator, optimizerContext);

        // Row count should be 3 partitions * 500 rows each = 1500
        Assertions.assertEquals(1500, rowCount);
    }

    /**
     * Test that getTableRowCount does not throw NPE when ALL selected partitions
     * have been dropped (edge case).
     */
    @Test
    public void testGetTableRowCountWithAllPartitionsDropped() throws Exception {
        OlapTable table = (OlapTable) connectContext.getGlobalStateMgr()
                .getLocalMetastore().getDb("statistics_calc_utils_test")
                .getTable("test_partition_table");

        // Derive ids guaranteed to be absent from the current table, instead of hard-coding
        // magic numbers that could theoretically collide with real partition ids.
        long maxExistingId = table.getPartitions().stream()
                .mapToLong(Partition::getId).max().orElse(0L);
        long nonExistentId1 = maxExistingId + 1L;
        long nonExistentId2 = maxExistingId + 2L;
        List<Long> existingIds = table.getPartitions().stream()
                .mapToLong(Partition::getId).boxed().collect(Collectors.toList());
        Assertions.assertFalse(existingIds.contains(nonExistentId1),
                "derived partition id should not exist in current table");
        Assertions.assertFalse(existingIds.contains(nonExistentId2),
                "derived partition id should not exist in current table");
        List<Long> partitionIds = Lists.newArrayList(nonExistentId1, nonExistentId2);

        List<Column> columns = table.getColumns();
        Column column = columns.get(0);
        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        ColumnRefOperator ref = new ColumnRefOperator(0, column.getType(), column.getName(), true);
        refToColumn.put(ref, column);
        columnToRef.put(column, ref);

        LogicalOlapScanOperator olapScanOperator = new LogicalOlapScanOperator(table,
                refToColumn, columnToRef,
                null, -1, null,
                table.getBaseIndexMetaId(),
                partitionIds,
                null,
                false,
                Lists.newArrayList(),
                Lists.newArrayList(),
                Lists.newArrayList(),
                false);

        // Should not throw NPE, should return minimum row count (1)
        long rowCount = StatisticsCalcUtils.getTableRowCount(table, olapScanOperator, optimizerContext);

        // When all partitions are dropped, selectedPartitions is empty, row count should be 1 (minimum)
        Assertions.assertEquals(1, rowCount);
    }

<<<<<<< HEAD
    /**
     * The row count should come from the base index only and not from the sum of the base index and its rollups,
     */
    @Test
    public void testGetTableRowCountUsesBaseIndex() throws Exception {
        // the rollup job only waits for the replicas to be created when not running as a unit test
        FeConstants.runningUnitTest = true;
        try {
            starRocksAssert.withRollup("ALTER TABLE test_partition_table ADD ROLLUP r1 (k1, v1)");
        } finally {
            FeConstants.runningUnitTest = false;
        }
        OlapTable table = (OlapTable) connectContext.getGlobalStateMgr()
                .getLocalMetastore().getDb("statistics_calc_utils_test")
                .getTable("test_partition_table");
        long baseMetaId = table.getBaseIndexMetaId();
        long rollupMetaId = table.getIndexMetaIdByName("r1");
        for (Partition partition : table.getPartitions()) {
            partition.getDefaultPhysicalPartition().getLatestIndex(baseMetaId).setRowCount(1000);
            partition.getDefaultPhysicalPartition().getLatestIndex(rollupMetaId).setRowCount(10);
        }

        Assertions.assertEquals(3000, StatisticsCalcUtils.getTableRowCount(
                table, scan(table, baseMetaId), optimizerContext));
        Assertions.assertEquals(3000, StatisticsCalcUtils.getTableRowCount(
                table, scan(table, rollupMetaId), optimizerContext));
    }

    private static LogicalOlapScanOperator scan(OlapTable table, long indexMetaId) {
        Column column = table.getColumns().get(0);
        ColumnRefOperator ref = new ColumnRefOperator(0, column.getType(), column.getName(), true);
        List<Long> partitionIds = table.getPartitions().stream().map(Partition::getId).collect(Collectors.toList());
        return new LogicalOlapScanOperator(table, Map.of(ref, column), Map.of(column, ref), null, -1, null,
                indexMetaId, partitionIds, null, false, Lists.newArrayList(), Lists.newArrayList(),
                Lists.newArrayList(), false);
=======
    @Test
    public void testUnknownColumnsProbeIgnoresSyntheticColumns() {
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable("statistics_calc_utils_test", "test_partition_table");
        ColumnRefOperator real = columnRefFactory.create("k1", IntegerType.INT, true);
        ColumnRefOperator path = columnRefFactory.create("k2.a", VarcharType.VARCHAR, true);
        Map<ColumnRefOperator, Column> columns = Map.of(real, table.getColumn("k1"),
                path, new Column("k2.a", VarcharType.VARCHAR, true));
        LogicalOlapScanOperator scan = new LogicalOlapScanOperator(table, columns, Map.of(), null, -1, null);
        StatisticStorage storage = Mockito.mock(StatisticStorage.class);
        AtomicBoolean unknown = new AtomicBoolean(false);
        Mockito.when(storage.getColumnStatistics(Mockito.eq(table), Mockito.anyList())).thenAnswer(invocation -> {
            List<String> names = invocation.getArgument(1);
            Assertions.assertEquals(List.of("k1"), names);
            return List.of(unknown.get() ? ColumnStatistic.unknown() : new ColumnStatistic(0, 30, 0, 4, 30));
        });
        StatisticStorage original = GlobalStateMgr.getCurrentState().getStatisticStorage();
        GlobalStateMgr.getCurrentState().setStatisticStorage(storage);
        try {
            Assertions.assertFalse(Utils.hasUnknownColumnsStats(OptExpression.create(scan)));
            unknown.set(true);
            Assertions.assertTrue(Utils.hasUnknownColumnsStats(OptExpression.create(scan)));
        } finally {
            GlobalStateMgr.getCurrentState().setStatisticStorage(original);
        }
    }

    @Test
    public void testPartitionStatisticsExcludeSyntheticColumns() {
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable("statistics_calc_utils_test", "test_partition_table");
        ColumnRefOperator real = columnRefFactory.create("k1", IntegerType.INT, true);
        ColumnRefOperator path = columnRefFactory.create("k2.a", VarcharType.VARCHAR, true);
        Map<ColumnRefOperator, Column> columns = Map.of(real, table.getColumn("k1"),
                path, new Column("k2.a", VarcharType.VARCHAR, true));
        LogicalOlapScanOperator scan = new LogicalOlapScanOperator(table, columns, Map.of(), null, -1, null);
        ColumnStatistic realStat = new ColumnStatistic(0, 30, 0, 4, 30);
        Statistics.Builder tableStats = Statistics.builder().addColumnStatistic(real, realStat)
                .addColumnStatistic(path, ColumnStatistic.unknown());
        Map<Long, Optional<Long>> rows = new LinkedHashMap<>();
        Map<Long, List<ColumnStatistic>> partitionStats = new LinkedHashMap<>();
        table.getPartitions().forEach(partition -> {
            rows.put(partition.getId(), Optional.of(100L));
            partitionStats.put(partition.getId(), List.of(realStat));
        });
        StatisticStorage storage = Mockito.mock(StatisticStorage.class);
        Mockito.when(storage.getColumnStatisticsOfPartitionLevel(Mockito.eq(table), Mockito.anyList(), Mockito.anyList()))
                .thenAnswer(invocation -> {
                    Assertions.assertEquals(List.of("k1"), invocation.getArgument(2));
                    return partitionStats;
                });
        Mockito.when(storage.getTableStatistics(Mockito.eq(table.getId()), Mockito.anyCollection())).thenReturn(rows);
        Map<Long, BasicStatsMeta> metas = GlobalStateMgr.getCurrentState().getAnalyzeMgr().getBasicStatsMetaMap();
        long dbId = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("statistics_calc_utils_test").getId();
        BasicStatsMeta previousMeta = metas.put(table.getId(), new BasicStatsMeta(dbId, table.getId(),
                List.of("k1"), StatsConstants.AnalyzeType.FULL, LocalDateTime.now().plusDays(1), Map.of()));
        StatisticStorage original = GlobalStateMgr.getCurrentState().getStatisticStorage();
        GlobalStateMgr.getCurrentState().setStatisticStorage(storage);
        try {
            Map<Long, Statistics> result = StatisticsCalcUtils.getPartitionStatistics(scan, table, columns, tableStats);
            Assertions.assertEquals(partitionStats.size(), result.size());
            result.values().forEach(statistics -> {
                Assertions.assertSame(realStat, statistics.getColumnStatistic(real));
                Assertions.assertTrue(statistics.getColumnStatistic(path).isUnknown());
                Assertions.assertEquals(100, statistics.getOutputRowCount());
            });
        } finally {
            GlobalStateMgr.getCurrentState().setStatisticStorage(original);
            if (previousMeta == null) {
                metas.remove(table.getId());
            } else {
                metas.put(table.getId(), previousMeta);
            }
        }
    }

    @Test
    public void testEstimateScanColumnsOnlyAsksStorageForTableColumns() throws Exception {
        // GIVEN
        // A scan that reads k1, v1 and a JSON path read as its own column (cbo_json_v2_rewrite does this), which is
        // not a column of the table. The storage behaves like the cache loader: a name it cannot resolve fails the
        // whole batch.
        OlapTable table = (OlapTable) connectContext.getGlobalStateMgr()
                .getLocalMetastore().getDb("statistics_calc_utils_test")
                .getTable("test_partition_table");
        ColumnRefOperator k1 = columnRefFactory.create("k1", IntegerType.INT, true);
        ColumnRefOperator v1 = columnRefFactory.create("v1", IntegerType.BIGINT, true);
        ColumnRefOperator path = columnRefFactory.create("k2.a", VarcharType.VARCHAR, true);
        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new LinkedHashMap<>();
        colRefToColumnMetaMap.put(k1, table.getColumn("k1"));
        colRefToColumnMetaMap.put(path, new Column("k2.a", VarcharType.VARCHAR, true));
        colRefToColumnMetaMap.put(v1, table.getColumn("v1"));

        ColumnStatistic k1Stat = new ColumnStatistic(0, 30, 0, 4, 30);
        ColumnStatistic v1Stat = new ColumnStatistic(1, 1000, 0, 8, 500);
        List<List<String>> requested = new ArrayList<>();
        StatisticStorage storage = Mockito.mock(StatisticStorage.class);
        Mockito.when(storage.getColumnStatistics(Mockito.any(), Mockito.anyList())).thenAnswer(invocation -> {
            List<String> names = invocation.getArgument(1);
            requested.add(names);
            List<ColumnStatistic> result = new ArrayList<>();
            for (String name : names) {
                if (table.getColumn(name) == null) {
                    throw new IllegalStateException("Unknown column '" + name + "'");
                }
                result.add(name.equals("k1") ? k1Stat : v1Stat);
            }
            return result;
        });
        Histogram histogram = new Histogram(List.of(new Bucket(0, 30, 100L, 1L)), Map.of());
        Mockito.when(storage.getHistogramStatistics(Mockito.any(), Mockito.anyList())).thenReturn(Map.of("k1", histogram));
        DumpInfo originalDump = connectContext.getDumpInfo();
        DumpInfo dump = Mockito.mock(DumpInfo.class);
        connectContext.setDumpInfo(dump);
        StatisticStorage original = GlobalStateMgr.getCurrentState().getStatisticStorage();
        GlobalStateMgr.getCurrentState().setStatisticStorage(storage);
        try {
            // WHEN
            Statistics statistics =
                    StatisticsCalcUtils.estimateScanColumns(table, colRefToColumnMetaMap, optimizerContext).build();

            // THEN
            // Only the table's columns are asked for; they keep their statistics and the JSON path is unknown.
            Assertions.assertEquals(List.of(List.of("k1", "v1")), requested);
            Assertions.assertEquals(k1Stat.getDistinctValuesCount(),
                    statistics.getColumnStatistic(k1).getDistinctValuesCount());
            Assertions.assertSame(histogram, statistics.getColumnStatistic(k1).getHistogram());
            Mockito.verify(dump).addTableStatistics(Mockito.eq(table), Mockito.eq("k1"),
                    Mockito.argThat(stat -> stat.getHistogram() == histogram));
            Assertions.assertSame(v1Stat, statistics.getColumnStatistic(v1));
            Assertions.assertTrue(statistics.getColumnStatistic(path).isUnknown());
        } finally {
            GlobalStateMgr.getCurrentState().setStatisticStorage(original);
            connectContext.setDumpInfo(originalDump);
        }
>>>>>>> f6030c02f75... [BugFix][RB-701] Keep table-column statistics for JSON path scans (#65578)
    }
}
