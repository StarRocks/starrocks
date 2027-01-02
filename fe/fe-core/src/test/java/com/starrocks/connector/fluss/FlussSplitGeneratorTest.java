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

package com.starrocks.connector.fluss;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.FlussTable;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import com.starrocks.type.VarcharType;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import mockit.Verifications;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.ListOffsetsResult;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.initializer.OffsetsInitializer;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.flink.lake.LakeSplitGenerator;
import org.apache.fluss.flink.lake.split.LakeSnapshotSplit;
import org.apache.fluss.flink.source.split.KvBatchSplit;
import org.apache.fluss.flink.source.split.LogSplit;
import org.apache.fluss.flink.source.split.SourceSplitBase;
import org.apache.fluss.flink.utils.LakeSourceUtils;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

public class FlussSplitGeneratorTest {
    private static final TablePath PATH = TablePath.of("db1", "orders");
    private static final long TABLE_ID = 42L;
    private static final Schema LOG_SCHEMA =
            Schema.newBuilder().column("id", DataTypes.INT()).column("dt", DataTypes.STRING()).build();
    private static final Schema PK_SCHEMA = Schema.newBuilder().column("id", DataTypes.INT())
            .column("dt", DataTypes.STRING()).primaryKey("id", "dt").build();
    private static final TableInfo PK_TABLE = tableInfo(PK_SCHEMA, null, false);
    private static final TableInfo LOG_TABLE = tableInfo(LOG_SCHEMA, null, false);
    private static final TableInfo LAKE_LOG_TABLE = tableInfo(LOG_SCHEMA, "paimon", false);
    private static final TableInfo LAKE_PK_TABLE = tableInfo(PK_SCHEMA, "paimon", false);
    private static final TableInfo PARTITIONED_PK_TABLE = tableInfo(PK_SCHEMA, null, true);
    private static final TableInfo PARTITIONED_LAKE_PK_TABLE = tableInfo(PK_SCHEMA, "paimon", true);
    private static final TableInfo PARTITIONED_LAKE_LOG_TABLE = tableInfo(LOG_SCHEMA, "paimon", true);
    // A partition has its own bucket count, which differs from the table's 3.
    private static final PartitionInfo P1 = partition(1001L, "2026-07-01");
    private static final PartitionInfo P2 = partition(1002L, "2026-07-02");

    @Mocked
    private Admin admin;
    @Mocked
    private LakeSource<LakeSplit> lakeSource;
    @Mocked
    private LakeSplitGenerator lakeSplitGenerator;
    @Mocked
    private LakeSplit lakeSplit;

    @Test
    public void testPrimaryKeyTableGetsOneKvBatchSplitPerBucket() throws Exception {
        List<SourceSplitBase> splits = generator(PK_TABLE, "", List.of()).generate(null).getFlussSplits();

        Assertions.assertEquals(3, splits.size());
        assertKvBatchSplit(splits.get(0), null, 0);
        assertKvBatchSplit(splits.get(1), null, 1);
        assertKvBatchSplit(splits.get(2), null, 2);
        // The scan runs on the tablet server, so there is no KV snapshot to look up or lease and no offset to bound.
        new Verifications() {
            {
                admin.getLatestKvSnapshots((TablePath) any);
                times = 0;
                admin.listOffsets((TablePath) any, (Collection<Integer>) any, (OffsetSpec) any);
                times = 0;
            }
        };
    }

    @Test
    public void testPrimaryKeyTableGetsKvBatchSplitsForEachSelectedPartition() throws Exception {
        List<SourceSplitBase> splits =
                generator(PARTITIONED_PK_TABLE, "", List.of(P1, P2)).generate(null).getFlussSplits();

        // Each partition has its own bucket count.
        Assertions.assertEquals(4, splits.size());
        assertKvBatchSplit(splits.get(0), 1001L, 0);
        assertKvBatchSplit(splits.get(1), 1001L, 1);
        assertKvBatchSplit(splits.get(2), 1002L, 0);
        assertKvBatchSplit(splits.get(3), 1002L, 1);
        Assertions.assertEquals(P1.getPartitionName(), splits.get(0).getPartitionName());
        Assertions.assertEquals(P2.getPartitionName(), splits.get(3).getPartitionName());
    }

    @Test
    public void testLogTableStartsAtTheEarliestRetainedOffset() throws Exception {
        new Expectations() {
            {
                admin.getReadableLakeSnapshot(PATH);
                result = CompletableFuture.failedFuture(new LakeTableSnapshotNotExistException("no snapshot"));
                // Bucket 0 has expired up to offset 3, and all of bucket 2 has expired, with no writes since.
                admin.listOffsets(PATH, (Collection<Integer>) any, withInstanceOf(OffsetSpec.EarliestSpec.class));
                result = offsets(3L, 0L, 7L);
                admin.listOffsets(PATH, (Collection<Integer>) any, withInstanceOf(OffsetSpec.LatestSpec.class));
                result = offsets(5L, 4L, 7L);
            }
        };

        List<SourceSplitBase> splits = generator(LAKE_LOG_TABLE, "$rt", List.of()).generate(null).getFlussSplits();

        // A split that starts before the retained log would wait forever for records that no longer exist.
        Assertions.assertEquals(2, splits.size());
        assertLogSplit(splits.get(0), null, 0, 3L, 5L);
        assertLogSplit(splits.get(1), null, 1, 0L, 4L);
    }

    @Test
    public void testLogTableWithoutDataLakeStartsAtTheEarliestRetainedOffsetWithoutAskingForALakeSnapshot()
            throws Exception {
        new Expectations() {
            {
                admin.listOffsets(PATH, (Collection<Integer>) any, withInstanceOf(OffsetSpec.EarliestSpec.class));
                result = offsets(3L, 0L, 7L);
                admin.listOffsets(PATH, (Collection<Integer>) any, withInstanceOf(OffsetSpec.LatestSpec.class));
                result = offsets(5L, 4L, 7L);
            }
        };

        List<SourceSplitBase> splits = generator(LOG_TABLE, "", List.of()).generate(null).getFlussSplits();

        Assertions.assertEquals(2, splits.size());
        assertLogSplit(splits.get(0), null, 0, 3L, 5L);
        assertLogSplit(splits.get(1), null, 1, 0L, 4L);
        new Verifications() {
            {
                admin.getReadableLakeSnapshot(PATH);
                times = 0;
            }
        };
    }

    @Test
    public void testLogTableStartsAtTheLakeSnapshotOffsets() throws Exception {
        Map<TableBucket, Long> lakeOffsets = Map.of(bucket(null, 0), 3L, bucket(null, 1), 4L);
        new Expectations() {
            {
                admin.getReadableLakeSnapshot(PATH);
                result = CompletableFuture.completedFuture(new LakeSnapshot(9L, lakeOffsets));
                admin.listOffsets(PATH, (Collection<Integer>) any, withInstanceOf(OffsetSpec.EarliestSpec.class));
                result = offsets(0L, 0L, 1L);
                admin.listOffsets(PATH, (Collection<Integer>) any, withInstanceOf(OffsetSpec.LatestSpec.class));
                result = offsets(5L, 4L, 7L);
            }
        };

        List<SourceSplitBase> splits = generator(LAKE_LOG_TABLE, "$rt", List.of()).generate(null).getFlussSplits();

        // Bucket 1 is fully tiered, and bucket 2, which has no lake offset, starts at its earliest offset.
        Assertions.assertEquals(2, splits.size());
        assertLogSplit(splits.get(0), null, 0, 3L, 5L);
        assertLogSplit(splits.get(1), null, 2, 1L, 7L);
    }

    @Test
    public void testRtReadFailsWhenTheLakeSnapshotOffsetIsBeforeTheEarliestRetainedOffset() {
        Map<TableBucket, Long> lakeOffsets = Map.of(bucket(null, 0), 3L, bucket(null, 1), 1L);
        new Expectations() {
            {
                admin.getReadableLakeSnapshot(PATH);
                result = CompletableFuture.completedFuture(new LakeSnapshot(9L, lakeOffsets));
                admin.listOffsets(PATH, (Collection<Integer>) any, withInstanceOf(OffsetSpec.EarliestSpec.class));
                result = offsets(0L, 2L, 0L);
                admin.listOffsets(PATH, (Collection<Integer>) any, withInstanceOf(OffsetSpec.LatestSpec.class));
                result = offsets(5L, 4L, 7L);
            }
        };

        StarRocksConnectorException error = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> generator(LAKE_LOG_TABLE, "$rt", List.of()).generate(null));
        Assertions.assertEquals("Cannot read the Fluss log of fluss0.db1.orders for bucket " + bucket(null, 1) +
                " from the lake snapshot offset 1, because Fluss no longer retains the log before offset 2.",
                error.getMessage());
    }

    @Test
    public void testRtReadStartsAtTheLakeSnapshotOffsetWhenItIsTheEarliestRetainedOffset() throws Exception {
        Map<TableBucket, Long> lakeOffsets = Map.of(bucket(null, 0), 3L, bucket(null, 1), 4L, bucket(null, 2), 6L);
        new Expectations() {
            {
                admin.getReadableLakeSnapshot(PATH);
                result = CompletableFuture.completedFuture(new LakeSnapshot(9L, lakeOffsets));
                admin.listOffsets(PATH, (Collection<Integer>) any, withInstanceOf(OffsetSpec.EarliestSpec.class));
                result = offsets(3L, 2L, 0L);
                admin.listOffsets(PATH, (Collection<Integer>) any, withInstanceOf(OffsetSpec.LatestSpec.class));
                result = offsets(5L, 4L, 7L);
            }
        };

        List<SourceSplitBase> splits = generator(LAKE_LOG_TABLE, "$rt", List.of()).generate(null).getFlussSplits();

        Assertions.assertEquals(2, splits.size());
        assertLogSplit(splits.get(0), null, 0, 3L, 5L);
        assertLogSplit(splits.get(1), null, 2, 6L, 7L);
    }

    @Test
    public void testLogTableReadsEachSelectedPartition() throws Exception {
        new Expectations() {
            {
                admin.getReadableLakeSnapshot(PATH);
                result = CompletableFuture.failedFuture(new LakeTableSnapshotNotExistException("no snapshot"));
                admin.listOffsets(PATH, P1.getPartitionName(), (Collection<Integer>) any,
                        withInstanceOf(OffsetSpec.EarliestSpec.class));
                result = offsets(0L, 0L, 0L);
                admin.listOffsets(PATH, P1.getPartitionName(), (Collection<Integer>) any,
                        withInstanceOf(OffsetSpec.LatestSpec.class));
                result = offsets(2L, 1L, 5L);
            }
        };

        List<SourceSplitBase> splits =
                generator(PARTITIONED_LAKE_LOG_TABLE, "$rt", List.of(P1)).generate(null).getFlussSplits();

        // The partition has 2 buckets, so the table's third bucket is not read.
        Assertions.assertEquals(2, splits.size());
        assertLogSplit(splits.get(0), 1001L, 0, 0L, 2L);
        assertLogSplit(splits.get(1), 1001L, 1, 0L, 1L);
        Assertions.assertEquals(P1.getPartitionName(), splits.get(0).getPartitionName());
    }

    @Test
    public void testUnionReadPlansTheLakeSnapshotPlusTheFlussLogAndPushesFiltersDown() throws Exception {
        mockLakeSource();
        List<SourceSplitBase> planned = List.of(lakeSnapshotSplit(), logSplit());
        new Expectations() {
            {
                lakeSplitGenerator.generateHybridLakeFlussSplits();
                result = planned;
            }
        };

        FlussSplitsInfo info = generator(PARTITIONED_LAKE_PK_TABLE, "", List.of(P1))
                .generate(and(idEquals(1), dtEquals("2026-07-01")));

        Assertions.assertEquals(planned, info.getFlussSplits());
        Assertions.assertEquals(2, info.getPredicates().size());
        List<Supplier<Set<PartitionInfo>>> partitionSuppliers = new ArrayList<>();
        new Verifications() {
            {
                lakeSource.withFilters(info.getPredicates());
                times = 1;
                new LakeSplitGenerator((TableInfo) any, (Admin) any, (LakeSource<LakeSplit>) any,
                        (OffsetsInitializer.BucketOffsetsRetriever) any, (OffsetsInitializer) any, anyInt,
                        withCapture(partitionSuppliers));
            }
        };
        Assertions.assertEquals(Set.of(P1), partitionSuppliers.get(0).get());
    }

    @Test
    public void testLakeReadKeepsOnlyTheLakeSplits() throws Exception {
        mockLakeSource();
        SourceSplitBase lake = lakeSnapshotSplit();
        new Expectations() {
            {
                lakeSplitGenerator.generateHybridLakeFlussSplits();
                result = List.of(lake, logSplit());
            }
        };

        Assertions.assertEquals(List.of(lake),
                generator(LAKE_LOG_TABLE, "$lake", List.of()).generate(null).getFlussSplits());
        List<Supplier<Set<PartitionInfo>>> partitionSuppliers = new ArrayList<>();
        new Verifications() {
            {
                new LakeSplitGenerator((TableInfo) any, (Admin) any, (LakeSource<LakeSplit>) any,
                        (OffsetsInitializer.BucketOffsetsRetriever) any, (OffsetsInitializer) any, anyInt,
                        withCapture(partitionSuppliers));
            }
        };
        Assertions.assertTrue(partitionSuppliers.get(0).get().isEmpty());
    }

    @Test
    public void testUnionReadIgnoresFiltersTheLakeSourceRejects() throws Exception {
        mockLakeSource();
        new Expectations() {
            {
                lakeSource.withFilters((List<org.apache.fluss.predicate.Predicate>) any);
                result = new IllegalStateException("filters rejected");
                lakeSplitGenerator.generateHybridLakeFlussSplits();
                result = List.of(lakeSnapshotSplit());
            }
        };

        FlussSplitsInfo info = generator(LAKE_LOG_TABLE, "", List.of()).generate(idEquals(1));

        Assertions.assertEquals(1, info.getFlussSplits().size());
        Assertions.assertTrue(info.getPredicates().isEmpty());
    }

    @Test
    public void testLakeReadFailsWithoutALakeSnapshot() throws Exception {
        mockLakeSource();
        new Expectations() {
            {
                lakeSplitGenerator.generateHybridLakeFlussSplits();
                result = null;
            }
        };

        StarRocksConnectorException error = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> generator(LAKE_LOG_TABLE, "$lake", List.of()).generate(null));
        Assertions.assertEquals("No readable Fluss lake snapshot exists for table fluss0.db1.orders. " +
                "Query orders$rt to read the Fluss log.", error.getMessage());
    }

    @Test
    public void testLogTableFallsBackToFlussWhenTheLakeHasNoSnapshot() throws Exception {
        mockLakeSource();
        new Expectations() {
            {
                lakeSplitGenerator.generateHybridLakeFlussSplits();
                result = null;
                admin.listOffsets(PATH, (Collection<Integer>) any, withInstanceOf(OffsetSpec.EarliestSpec.class));
                result = offsets(0L, 0L, 0L);
                admin.listOffsets(PATH, (Collection<Integer>) any, withInstanceOf(OffsetSpec.LatestSpec.class));
                result = offsets(2L, 0L, 1L);
            }
        };

        List<SourceSplitBase> splits = generator(LAKE_LOG_TABLE, "", List.of()).generate(null).getFlussSplits();

        Assertions.assertEquals(2, splits.size());
        assertLogSplit(splits.get(0), null, 0, 0L, 2L);
        assertLogSplit(splits.get(1), null, 2, 0L, 1L);
    }

    @Test
    public void testRtReadFailsWhenTheLakeSnapshotCannotBeRead() {
        new Expectations() {
            {
                admin.getReadableLakeSnapshot(PATH);
                result = CompletableFuture.failedFuture(new IllegalStateException("lake unavailable"));
            }
        };

        Exception error = Assertions.assertThrows(Exception.class,
                () -> generator(LAKE_LOG_TABLE, "$rt", List.of()).generate(null));
        Assertions.assertTrue(error.getMessage().contains("lake unavailable"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "$lake"})
    public void testLogTableOnAnotherLakeIsRejectedOnceTheLakeHasASnapshot(String suffix) {
        new Expectations() {
            {
                admin.getReadableLakeSnapshot(PATH);
                result = CompletableFuture.completedFuture(new LakeSnapshot(9L, Map.of(bucket(null, 0), 3L)));
            }
        };

        StarRocksConnectorException error = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> generator(tableInfo(LOG_SCHEMA, "iceberg", false), suffix, List.of()).generate(null));
        Assertions.assertEquals("A plain or $lake read of log table fluss0.db1.orders is not supported because " +
                "its lake storage is not Paimon and already holds a snapshot. " +
                "Query orders$rt to read the Fluss log.", error.getMessage());
    }

    @Test
    public void testLogTableOnAnotherLakeReadsFlussUntilTheLakeHasASnapshot() throws Exception {
        new Expectations() {
            {
                admin.getReadableLakeSnapshot(PATH);
                result = CompletableFuture.failedFuture(new LakeTableSnapshotNotExistException("no snapshot"));
                admin.listOffsets(PATH, (Collection<Integer>) any, withInstanceOf(OffsetSpec.EarliestSpec.class));
                result = offsets(0L, 0L, 0L);
                admin.listOffsets(PATH, (Collection<Integer>) any, withInstanceOf(OffsetSpec.LatestSpec.class));
                result = offsets(2L, 0L, 1L);
            }
        };

        List<SourceSplitBase> splits = generator(tableInfo(LOG_SCHEMA, "iceberg", false), "", List.of())
                .generate(null).getFlussSplits();

        Assertions.assertEquals(2, splits.size());
        assertLogSplit(splits.get(0), null, 0, 0L, 2L);
        assertLogSplit(splits.get(1), null, 2, 0L, 1L);
    }

    @Test
    public void testLakeReadOfALogTableOnAnotherLakeWithoutASnapshotHasNothingToRead() {
        new Expectations() {
            {
                admin.getReadableLakeSnapshot(PATH);
                result = CompletableFuture.failedFuture(new LakeTableSnapshotNotExistException("no snapshot"));
            }
        };

        StarRocksConnectorException error = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> generator(tableInfo(LOG_SCHEMA, "iceberg", false), "$lake", List.of()).generate(null));
        Assertions.assertEquals("No readable Fluss lake snapshot exists for table fluss0.db1.orders. " +
                "Query orders$rt to read the Fluss log.", error.getMessage());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "iceberg", "paimon"})
    public void testPrimaryKeyTableIsReadFromFlussWhenItsLakeHasNoSnapshotToUnionRead(String lakeFormat)
            throws Exception {
        mockLakeSource();
        new Expectations() {
            {
                // Paimon has no snapshot, and the other lakes are not asked.
                lakeSplitGenerator.generateHybridLakeFlussSplits();
                result = null;
                minTimes = 0;
            }
        };
        TableInfo table = tableInfo(PK_SCHEMA, lakeFormat.isEmpty() ? null : lakeFormat, false);

        List<SourceSplitBase> splits = generator(table, "", List.of()).generate(null).getFlussSplits();

        Assertions.assertEquals(3, splits.size());
        assertKvBatchSplit(splits.get(0), null, 0);
        new Verifications() {
            {
                admin.getReadableLakeSnapshot(PATH);
                times = 0;
            }
        };
    }

    private void mockLakeSource() {
        new MockUp<LakeSourceUtils>() {
            @Mock
            public LakeSource<LakeSplit> createLakeSource(TablePath tablePath, Map<String, String> options) {
                return lakeSource;
            }
        };
    }

    private SourceSplitBase lakeSnapshotSplit() {
        return new LakeSnapshotSplit(bucket(null, 0), null, lakeSplit, 0);
    }

    private static SourceSplitBase logSplit() {
        return new LogSplit(bucket(null, 0), null, 3L, 5L);
    }

    private static ScalarOperator dtEquals(String value) {
        return new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, VarcharType.VARCHAR, "dt", true, false), ConstantOperator.createVarchar(value));
    }

    private static ScalarOperator and(ScalarOperator left, ScalarOperator right) {
        return new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, left, right);
    }

    private static ScalarOperator idEquals(int value) {
        return new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(0, IntegerType.INT, "id", true, false), ConstantOperator.createInt(value));
    }

    private FlussSplitGenerator generator(TableInfo tableInfo, String suffix, List<PartitionInfo> partitions) {
        FlussTable table = new FlussTable("fluss0", "db1", "orders",
                List.of(new Column("id", IntegerType.INT, true), new Column("dt", StringType.STRING, true)),
                tableInfo, new Configuration());
        table.setTableNameSuffix(suffix);
        return new FlussSplitGenerator(admin, table, partitions);
    }

    private static TableInfo tableInfo(Schema schema, String dataLakeFormat, boolean partitioned) {
        TableDescriptor.Builder descriptor = TableDescriptor.builder().schema(schema).distributedBy(3, "id")
                .property("table.datalake.enabled", Boolean.toString(dataLakeFormat != null));
        if (dataLakeFormat != null) {
            descriptor.property("table.datalake.format", dataLakeFormat);
        }
        if (partitioned) {
            descriptor.partitionedBy("dt");
        }
        return TableInfo.of(PATH, TABLE_ID, 1, descriptor.build(), null, 1000L, 2000L);
    }

    private static ListOffsetsResult offsets(Long... offsets) {
        Map<Integer, CompletableFuture<Long>> futures = new HashMap<>();
        for (int bucket = 0; bucket < offsets.length; bucket++) {
            futures.put(bucket, CompletableFuture.completedFuture(offsets[bucket]));
        }
        return new ListOffsetsResult(futures);
    }

    private static TableBucket bucket(Long partitionId, int bucket) {
        return new TableBucket(TABLE_ID, partitionId, bucket);
    }

    private static PartitionInfo partition(long partitionId, String dt) {
        return new PartitionInfo(partitionId,
                new ResolvedPartitionSpec(Lists.newArrayList("dt"), Lists.newArrayList(dt)), null, 2);
    }

    private static void assertKvBatchSplit(SourceSplitBase split, Long partitionId, int bucket) {
        Assertions.assertTrue(split instanceof KvBatchSplit, split.toString());
        Assertions.assertEquals(bucket(partitionId, bucket), split.getTableBucket());
    }

    private static void assertLogSplit(SourceSplitBase split, Long partitionId, int bucket,
                                       long startingOffset, long stoppingOffset) {
        LogSplit logSplit = split.asLogSplit();
        Assertions.assertEquals(bucket(partitionId, bucket), logSplit.getTableBucket());
        Assertions.assertEquals(startingOffset, logSplit.getStartingOffset());
        Assertions.assertEquals(stoppingOffset, logSplit.getStoppingOffset().orElse(-1L));
    }
}
