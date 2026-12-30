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

package com.starrocks.connector.hive;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.common.Config;
import com.starrocks.connector.ConnectorProperties;
import com.starrocks.connector.ConnectorType;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.statistics.ConnectorMetadataSummary;
import com.starrocks.connector.statistics.ConnectorMetadataSummaryStore;
import com.starrocks.connector.statistics.IdentityPartitionSummary;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.type.BooleanType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

// The partition summary of a Hive table: what a refresh reads from the metastore, and the count over it.
public class HivePartitionSummaryTest {
    private static final long NOW = TimeUnit.DAYS.toMillis(1000);
    private static final long HOUR = TimeUnit.HOURS.toMillis(1);
    private static final long DAY = TimeUnit.DAYS.toMillis(1);
    private static final Column DT_COLUMN = new Column("dt", VarcharType.VARCHAR);
    private static final ColumnRefOperator DT = new ColumnRefOperator(1, VarcharType.VARCHAR, "dt", true);
    private static final ConnectorMetadataSummaryStore STORE = ConnectorMetadataSummaryStore.get();

    private final boolean savedEnable = Config.enable_hive_partition_summary;
    private final long savedInterval = Config.hive_partition_summary_refresh_interval_sec;
    private final long savedMaxPartitions = Config.connector_metadata_summary_max_partitions_per_table;
    private final Map<String, Partition> partitions = new LinkedHashMap<>();
    // the partition names each metastore call asked for
    private final List<List<String>> reads = new ArrayList<>();
    private HiveMetastoreOperations hmsOps;
    private HiveTable table;

    @BeforeEach
    public void setUp() {
        STORE.clear();
        hmsOps = Mockito.mock(HiveMetastoreOperations.class);
        table = Mockito.mock(HiveTable.class);
        Mockito.when(table.getUUID()).thenReturn("hive0.db.tbl.1");
        Mockito.when(table.getCatalogDBName()).thenReturn("db");
        Mockito.when(table.getCatalogTableName()).thenReturn("tbl");
        Mockito.when(table.getPartitionColumns()).thenReturn(List.of(DT_COLUMN));
        Mockito.when(table.getPartitionColumnNames()).thenReturn(List.of("dt"));
        Mockito.when(hmsOps.listPartitionNamesUncached(table)).thenAnswer(inv -> new ArrayList<>(partitions.keySet()));
        Mockito.when(hmsOps.getPartitionsUncached(Mockito.eq(table), Mockito.anyList())).thenAnswer(inv -> {
            List<String> names = List.copyOf(inv.<List<String>>getArgument(1));
            reads.add(names);
            Map<String, Partition> read = new HashMap<>();
            names.forEach(name -> read.put(name, partitions.get(name)));
            return read;
        });
    }

    @AfterEach
    public void tearDown() throws Exception {
        STORE.awaitBuilds(10_000);
        STORE.clear();
        Config.enable_hive_partition_summary = savedEnable;
        Config.hive_partition_summary_refresh_interval_sec = savedInterval;
        Config.connector_metadata_summary_max_partitions_per_table = savedMaxPartitions;
    }

    private void partition(String name, long createdMillis, Map<String, String> params) {
        partitions.put(name, Partition.builder().setParams(params)
                .setCreateTime(TimeUnit.MILLISECONDS.toSeconds(createdMillis)).build());
    }

    private void partition(String name, long createdMillis, long rows) {
        partition(name, createdMillis, Map.of("numRows", String.valueOf(rows), "totalSize", String.valueOf(rows * 10)));
    }

    private HivePartitionSummary build(ConnectorMetadataSummary kept, long version, long now) {
        reads.clear();
        return HivePartitionSummary.build(hmsOps, table, version, kept, now);
    }

    @Test
    public void testRefreshReadsNewAndYoungPartitions() {
        partition("dt=1", NOW - 10 * DAY, 10);
        partition("dt=2", NOW - HOUR, 20);
        HivePartitionSummary first = build(null, 1, NOW);
        Assertions.assertEquals(List.of(List.of("dt=1", "dt=2")), reads);
        Assertions.assertEquals(30, first.identityPartitions().totalRows());

        // dt=1 is old and known: its change waits for the full read. dt=2 may still be loaded into. dt=3 is new
        partition("dt=1", NOW - 10 * DAY, 1000);
        partition("dt=2", NOW - HOUR, 25);
        partition("dt=3", NOW - 5 * DAY, 30);
        HivePartitionSummary second = build(first, 2, NOW + HOUR);
        Assertions.assertEquals(List.of(List.of("dt=3", "dt=2")), reads);
        Assertions.assertEquals(2, second.version());
        // a partition of a name of 4 characters more
        Assertions.assertEquals(164 + second.identityPartitions().estimatedBytes() - first.identityPartitions()
                .estimatedBytes(), second.estimatedBytes() - first.estimatedBytes());
        Assertions.assertEquals(10 + 25 + 30, second.identityPartitions().totalRows());

        // a dropped partition is left out without reading any
        partitions.remove("dt=3");
        partitions.remove("dt=2");
        HivePartitionSummary third = build(second, 3, NOW + 2 * HOUR);
        Assertions.assertTrue(reads.isEmpty());
        Assertions.assertEquals(10, third.identityPartitions().totalRows());

        // a day after the last full read every partition is read again
        HivePartitionSummary fourth = build(third, 4, NOW + DAY);
        Assertions.assertEquals(List.of(List.of("dt=1")), reads);
        Assertions.assertEquals(1000, fourth.identityPartitions().totalRows());
    }

    @Test
    public void testRefreshReadsTheLatestYoungPartitionsOnly() {
        int young = HivePartitionSummary.MAX_YOUNG_PARTITIONS + 5;
        for (int i = 0; i < young; i++) {
            partition("dt=" + i, NOW - TimeUnit.SECONDS.toMillis(i), 1);
        }
        HivePartitionSummary first = build(null, 1, NOW);
        Assertions.assertEquals(2, reads.size());
        build(first, 2, NOW + HOUR);
        Assertions.assertEquals(1, reads.size());
        Assertions.assertEquals(HivePartitionSummary.MAX_YOUNG_PARTITIONS, reads.get(0).size());
        Assertions.assertFalse(reads.get(0).contains("dt=" + (young - 1)));
    }

    @Test
    public void testPartitionWithoutRowCount() {
        for (int i = 0; i < 2 * HivePartitionSummary.BATCH_SIZE; i++) {
            partition("dt=" + i, NOW - 10 * DAY, 1);
        }
        partition("dt=5", NOW - 10 * DAY, Map.of("totalSize", "100"));
        // the read stops at the batch of the partition
        HivePartitionSummary first = build(null, 1, NOW);
        Assertions.assertNull(first.identityPartitions());
        Assertions.assertEquals(1, reads.size());
        // and is not taken up again within the hour
        HivePartitionSummary second = build(first, 2, NOW + HOUR / 2);
        Assertions.assertTrue(reads.isEmpty());
        Assertions.assertNull(second.identityPartitions());
        Assertions.assertEquals(2, second.version());
        // after it, from where it stopped
        partition("dt=5", NOW - 10 * DAY, 1);
        HivePartitionSummary third = build(second, 3, NOW + HOUR);
        Assertions.assertEquals(HivePartitionSummary.BATCH_SIZE + 1, reads.stream().mapToInt(List::size).sum());
        Assertions.assertEquals(2 * HivePartitionSummary.BATCH_SIZE, third.identityPartitions().totalRows());
    }

    @Test
    public void testZeroRows() {
        // recorded 0 rows for a partition with bytes: written past the metastore
        partition("dt=1", NOW - 10 * DAY, Map.of("numRows", "0", "totalSize", "100"));
        Assertions.assertNull(build(null, 1, NOW).identityPartitions());
        partition("dt=1", NOW - 10 * DAY, Map.of("numRows", "0", "totalSize", "0"));
        Assertions.assertEquals(0, build(null, 1, NOW).identityPartitions().totalRows());
    }

    @Test
    public void testLargeTableKeepsTheGreatestPartitions() {
        for (int i = 8; i <= 11; i++) {
            partition("dt=" + i, NOW, i);
        }
        Config.connector_metadata_summary_max_partitions_per_table = 2;
        HivePartitionSummary first = build(null, 1, NOW);
        Assertions.assertEquals(List.of("dt=9", "dt=8"), reads.get(0));
        Assertions.assertEquals(2, first.identityPartitions().unreadPartitions());
        // integers by value, not as text
        Mockito.when(table.getPartitionColumns()).thenReturn(List.of(new Column("dt", IntegerType.INT)));
        first = build(null, 1, NOW);
        Assertions.assertEquals(List.of("dt=11", "dt=10"), reads.get(0));
        // with the two others, few enough to be sampled whole
        Assertions.assertEquals(38, first.identityPartitions().totalRows());

        // the metastore is not asked again within the hour
        partition("dt=12", NOW, 12);
        Mockito.clearInvocations(hmsOps);
        HivePartitionSummary second = build(first, 2, NOW + HOUR / 2);
        Mockito.verifyNoInteractions(hmsOps);
        Assertions.assertEquals(2, second.version());
        HivePartitionSummary third = build(second, 3, NOW + HOUR);
        Assertions.assertEquals(List.of("dt=12", "dt=11"), reads.get(0));
        Assertions.assertEquals(3, third.identityPartitions().unreadPartitions());
    }

    @Test
    public void testLargeTableOfNegativeIntegers() {
        Mockito.when(table.getPartitionColumns()).thenReturn(List.of(new Column("dt", IntegerType.INT)));
        for (String value : List.of("-10", "8", "__HIVE_DEFAULT_PARTITION__", "-9", "1", "-1")) {
            partition("dt=" + value, NOW, 1);
        }
        Config.connector_metadata_summary_max_partitions_per_table = 4;
        build(null, 1, NOW);
        Assertions.assertEquals(List.of("dt=8", "dt=1", "dt=-1", "dt=-9"), reads.get(0));
    }

    @Test
    public void testCountOfLargeTable() throws Exception {
        Config.enable_hive_partition_summary = true;
        Config.hive_partition_summary_refresh_interval_sec = 1_000_000_000L;
        Config.connector_metadata_summary_max_partitions_per_table = 2;
        partition("dt=a", NOW, 1000);
        partition("dt=b", NOW, 1000);
        partition("dt=c", NOW, 10);
        partition("dt=d", NOW, 30);
        // the two kept, and the others few enough to be sampled whole
        Statistics all = countOnceBuilt(null, 4);
        Assertions.assertEquals(40 + 2000, all.getOutputRowCount(), 0.1);
        Assertions.assertTrue(all.getVersionDistinctValues().isEmpty());
        ScalarOperator onD = BinaryPredicateOperator.eq(DT, ConstantOperator.createVarchar("d"));
        Assertions.assertEquals(30, metadata().metadataCount(request(onD, 1, -1)).getOutputRowCount(), 0.1);
        ScalarOperator onA = BinaryPredicateOperator.eq(DT, ConstantOperator.createVarchar("a"));
        Statistics omitted = metadata().metadataCount(request(onA, 1, -1));
        Assertions.assertEquals(1000, omitted.getOutputRowCount(), 0.1);
        Assertions.assertEquals(List.of(onA), omitted.getAppliedConjuncts());
        ScalarOperator fromB = BinaryPredicateOperator.ge(DT, ConstantOperator.createVarchar("b"));
        Assertions.assertEquals(40 + 1000, metadata().metadataCount(request(fromB, 3, -1)).getOutputRowCount(), 0.1);
        Assertions.assertEquals(List.of(onA), omitted.getEstimatedConjuncts());
        // few enough partitions for the statistics of each to be read, unless the summary has them all
        OptimizerContext session = Mockito.mock(OptimizerContext.class);
        SessionVariable variable = Mockito.spy(new SessionVariable());
        Mockito.when(variable.getHivePartitionStatsSampleSize()).thenReturn(2);
        Mockito.when(session.getSessionVariable()).thenReturn(variable);
        Assertions.assertNull(metadata().metadataCount(request(onA, 1, -1, session)));
        Assertions.assertEquals(30, metadata().metadataCount(request(onD, 1, -1, session)).getOutputRowCount(), 0.1);
        Assertions.assertEquals(1040, metadata().metadataCount(request(fromB, 3, -1, session)).getOutputRowCount(), 0.1);
        // the count does not depend on the partitions the pruner kept
        Assertions.assertEquals(30, metadata().metadataCount(request(onD, 4, -1)).getOutputRowCount(), 0.1);
        Assertions.assertEquals(1040, metadata().metadataCount(request(fromB, 1, -1)).getOutputRowCount(), 0.1);
        // a conjunct the count does not decide
        ScalarOperator undecided = new CallOperator("no_such_function", BooleanType.BOOLEAN, List.of(DT));
        Assertions.assertNull(metadata().metadataCount(request(undecided, 3, -1)));
    }

    @Test
    public void testOlderPartitionsAreSampled() {
        Config.connector_metadata_summary_max_partitions_per_table = 100;
        int older = 4 * HivePartitionSummary.BATCH_SIZE;
        for (int i = 0; i < older; i++) {
            // the older half of them ten times the newer; now and then one without a row count
            partition("dt=" + (10_000 + i), NOW - 10 * DAY, i % 100 == 0 ? Map.of() :
                    Map.of("numRows", i < older / 2 ? "10000" : "1000", "totalSize", "1"));
        }
        for (int i = 0; i < 100; i++) {
            partition("dt=" + (20_000 + i), NOW - 10 * DAY, 1);
        }
        IdentityPartitionSummary counts = build(null, 1, NOW).identityPartitions();
        // a batch of the kept ones, and one of the others
        Assertions.assertEquals(List.of(100, HivePartitionSummary.BATCH_SIZE), reads.stream().map(List::size).toList());
        Assertions.assertEquals(older, counts.unreadPartitions());
        Assertions.assertEquals(100 + 2000 * 10_000L + 2000 * 1000L, counts.totalRows(), 100);
    }

    // a sampled partition dropped since the names were listed fails the read of the sample, not the build
    @Test
    public void testFailedSampleOfOlderPartitions() {
        Config.connector_metadata_summary_max_partitions_per_table = 2;
        for (int i = 0; i < 5; i++) {
            partition("dt=" + i, NOW - 10 * DAY, 10);
        }
        Mockito.doAnswer(inv -> {
            List<String> names = inv.getArgument(1);
            if (names.contains("dt=0")) {
                throw new StarRocksConnectorException("Hive metastore did not return partition");
            }
            Map<String, Partition> read = new HashMap<>();
            names.forEach(name -> read.put(name, partitions.get(name)));
            return read;
        }).when(hmsOps).getPartitionsUncached(Mockito.eq(table), Mockito.anyList());
        IdentityPartitionSummary counts = build(null, 1, NOW).identityPartitions();
        Assertions.assertEquals(3, counts.unreadPartitions());
        Assertions.assertEquals(50, counts.totalRows());

        // a cancelled build ends with it
        Thread.currentThread().interrupt();
        try {
            Assertions.assertThrows(RuntimeException.class, () -> build(null, 1, NOW));
        } finally {
            Thread.interrupted();
        }
    }

    private HiveMetadata metadata() {
        return new HiveMetadata("hive0", new HdfsEnvironment(), hmsOps, null, null, Optional.empty(), null,
                new ConnectorProperties(ConnectorType.HIVE));
    }

    // keptPartitions: how many partitions the pruner kept
    private ScanStatsRequest request(ScalarOperator predicate, int keptPartitions, long limit) {
        return request(predicate, keptPartitions, limit, null);
    }

    private ScanStatsRequest request(ScalarOperator predicate, int keptPartitions, long limit,
                                     OptimizerContext session) {
        List<PartitionKey> keys = new ArrayList<>();
        for (int i = 0; i < keptPartitions; i++) {
            keys.add(new PartitionKey());
        }
        return new ScanStatsRequest(session, "hive0", table, Map.of(DT, DT_COLUMN), keys, predicate, limit, null);
    }

    private Statistics countOnceBuilt(ScalarOperator predicate, int keptPartitions) throws Exception {
        metadata().metadataCount(request(predicate, keptPartitions, -1));
        STORE.awaitBuilds(10_000);
        return metadata().metadataCount(request(predicate, keptPartitions, -1));
    }

    @Test
    public void testOffByDefault() {
        Assertions.assertFalse(savedEnable);
        partition("dt=1", NOW, 10);
        Assertions.assertNull(metadata().metadataCount(request(null, 1, -1)));
        Mockito.verifyNoInteractions(hmsOps);
    }

    @Test
    public void testMetadataCount() throws Exception {
        // long enough for the test to stay within one interval
        Config.enable_hive_partition_summary = true;
        Config.hive_partition_summary_refresh_interval_sec = 1_000_000_000L;
        partition("dt=a", NOW, 10);
        partition("dt=b", NOW, 20);
        partition("dt=__HIVE_DEFAULT_PARTITION__", NOW, 5);
        partition("dt=null", NOW, 7);

        Assertions.assertNull(metadata().metadataCount(request(null, 4, -1)));
        STORE.awaitBuilds(10_000);
        Assertions.assertEquals(42, metadata().metadataCount(request(null, 4, -1)).getOutputRowCount(), 0.1);
        ScalarOperator onA = BinaryPredicateOperator.eq(DT, ConstantOperator.createVarchar("a"));
        Statistics count = metadata().metadataCount(request(onA, 1, -1));
        Assertions.assertEquals(10, count.getOutputRowCount(), 0.1);
        Assertions.assertEquals(List.of(onA), count.getAppliedConjuncts());
        Assertions.assertEquals(Statistics.RowCountGranularity.PARTITION, count.getRowCountGranularity());
        // the NULL partition is not the one of the string 'null'
        Assertions.assertEquals(5, metadata().metadataCount(request(new IsNullPredicateOperator(DT), 1, -1))
                .getOutputRowCount(), 0.1);
        Assertions.assertEquals(7, metadata().metadataCount(request(
                BinaryPredicateOperator.eq(DT, ConstantOperator.createVarchar("null")), 1, -1))
                .getOutputRowCount(), 0.1);
        // no partition kept, a scan with a limit
        Assertions.assertNull(metadata().metadataCount(request(
                BinaryPredicateOperator.eq(DT, ConstantOperator.createVarchar("z")), 0, -1)));
        Assertions.assertNull(metadata().metadataCount(request(null, 4, 10)));
        // built once
        Assertions.assertEquals(1, reads.size());
    }

    @Test
    public void testPrunedByConjunctNotCounted() throws Exception {
        Config.enable_hive_partition_summary = true;
        Config.hive_partition_summary_refresh_interval_sec = 1_000_000_000L;
        partition("dt=a", NOW, 10);
        partition("dt=b", NOW, 20);
        // the pruner kept one partition by a conjunct the count leaves to the optimizer
        ScalarOperator undecided = new CallOperator("no_such_function", BooleanType.BOOLEAN, List.of(DT));
        Assertions.assertNull(countOnceBuilt(undecided, 1));
        Assertions.assertEquals(30, metadata().metadataCount(request(undecided, 2, -1)).getOutputRowCount(), 0.1);
        // without a partition conjunct none was pruned: the cached partition names of the scan miss a new partition
        Assertions.assertEquals(30, metadata().metadataCount(request(null, 1, -1)).getOutputRowCount(), 0.1);
    }

    @Test
    public void testStaleSummaryIsCountedWhileRefreshed() throws Exception {
        partition("dt=a", NOW, 10);
        Config.enable_hive_partition_summary = true;
        Config.hive_partition_summary_refresh_interval_sec = 1_000_000_000L;
        long version = System.currentTimeMillis() / TimeUnit.SECONDS.toMillis(1_000_000_000L);
        STORE.buildNow("hive:hive0.db.tbl.1", "t", previous -> build(previous, version - 1, NOW));
        partition("dt=b", NOW, 20);
        Assertions.assertEquals(10, metadata().metadataCount(request(null, 2, -1)).getOutputRowCount(), 0.1);
        STORE.awaitBuilds(10_000);
        Assertions.assertEquals(30, metadata().metadataCount(request(null, 2, -1)).getOutputRowCount(), 0.1);
        // too far behind
        STORE.clear();
        STORE.buildNow("hive:hive0.db.tbl.1", "t", previous -> build(previous, version - 7, NOW));
        Assertions.assertNull(metadata().metadataCount(request(null, 2, -1)));
    }

    @Test
    public void testTablesWithoutSummary() {
        Config.enable_hive_partition_summary = true;
        Config.hive_partition_summary_refresh_interval_sec = 1_000_000_000L;
        Mockito.when(hmsOps.isPartitionProjected(table)).thenReturn(true);
        Assertions.assertNull(metadata().metadataCount(request(null, 1, -1)));
        Mockito.when(hmsOps.isPartitionProjected(table)).thenReturn(false);
        Mockito.when(table.isUnPartitioned()).thenReturn(true);
        Assertions.assertNull(metadata().metadataCount(request(null, 1, -1)));
        Mockito.verify(hmsOps, Mockito.never()).listPartitionNamesUncached(Mockito.any());
    }

    @Test
    public void testUnbindableValue() {
        Mockito.when(table.getPartitionColumns()).thenReturn(List.of(new Column("dt", IntegerType.INT)));
        partition("dt=x", NOW, 10);
        IdentityPartitionSummary counts = build(null, 1, NOW).identityPartitions();
        Assertions.assertEquals(10, counts.totalRows());
    }
}
