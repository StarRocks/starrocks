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

package com.starrocks.connector.iceberg;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.IcebergTable;
import mockit.Mock;
import mockit.MockUp;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DataTask;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionsTable;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructProjection;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

public class IcebergCatalogTest {
    private static final Schema EVOLVED_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "ts", Types.TimestampType.withoutZone()),
            Types.NestedField.optional(3, "region", Types.StringType.get()));

    private static Table createTable(InMemoryCatalog catalog, PartitionSpec spec) {
        catalog.initialize("test", ImmutableMap.of());
        catalog.createNamespace(Namespace.of("db"));
        return catalog.createTable(TableIdentifier.of("db", "tbl"), EVOLVED_SCHEMA, spec);
    }

    // appends a file to the partition of a timestamp in the current spec, in its own snapshot
    private static void append(Table table, String timestamp) {
        append(table, timestamp, 1);
    }

    private static void append(Table table, String timestamp, long recordCount) {
        long micros = (long) Literal.of(timestamp).to(Types.TimestampType.withoutZone()).value();
        PartitionKey partition = new PartitionKey(table.spec(), EVOLVED_SCHEMA);
        GenericRecord row = GenericRecord.create(EVOLVED_SCHEMA);
        row.set(0, 1L);
        row.set(1, micros);
        partition.partition(row);
        DataFile file = DataFiles.builder(table.spec())
                .withPath("/data/" + timestamp + ".parquet")
                .withFileSizeInBytes(10)
                .withRecordCount(recordCount)
                .withPartition(partition)
                .build();
        table.newAppend().appendFile(file).commit();
    }

    private static void expireAllButLastSnapshot(Table table) {
        table.expireSnapshots()
                .expireOlderThan(Long.MAX_VALUE)
                .retainLast(1)
                .cleanExpiredFiles(false)
                .cleanExpiredMetadata(true)
                .commit();
        table.refresh();
    }

    private static Map<String, Partition> getPartitions(Table table) {
        IcebergCatalog catalog = Mockito.mock(IcebergCatalog.class, Mockito.CALLS_REAL_METHODS);
        IcebergTable icebergTable = new IcebergTable(1, "srTable", "iceberg_catalog",
                "resource", "db", "tbl", "", Lists.newArrayList(), table, Maps.newHashMap());
        return catalog.getPartitions(icebergTable, -1, null);
    }

    private static Map<String, Integer> partitionToSpecId(Table table) {
        Map<String, Integer> result = new TreeMap<>();
        getPartitions(table).forEach((name, p) -> result.put(name, p.getSpecId()));
        return result;
    }

    @Test
    public void testGetPartitionsOfExpiredSnapshotsWithSingleSpec() {
        Table table = createTable(new InMemoryCatalog(), PartitionSpec.unpartitioned());
        table.updateSpec().addField(Expressions.day("ts")).commit();
        append(table, "2026-01-01T00:00:00");
        append(table, "2026-01-02T00:00:00");
        Map<String, Integer> expected = ImmutableMap.of("ts_day=2026-01-01", 1, "ts_day=2026-01-02", 1);
        Assertions.assertEquals(expected, partitionToSpecId(table));

        expireAllButLastSnapshot(table);
        Assertions.assertEquals(Set.of(1), table.specs().keySet());
        Assertions.assertEquals(expected, partitionToSpecId(table));
    }

    @Test
    public void testGetPartitionsOfExpiredSnapshotsWithInitialSpecRemoved() {
        Table table = createTable(new InMemoryCatalog(), PartitionSpec.unpartitioned());
        table.updateSpec().addField(Expressions.day("ts")).commit();
        append(table, "2026-01-01T00:00:00");
        table.updateSpec().removeField(Expressions.day("ts")).addField(Expressions.hour("ts")).commit();
        append(table, "2026-01-02T03:00:00");
        append(table, "2026-01-02T04:00:00");
        Map<String, Integer> expected = ImmutableMap.of(
                "ts_day=2026-01-01", 1, "ts_hour=2026-01-02-03", 2, "ts_hour=2026-01-02-04", 2);
        Assertions.assertEquals(expected, partitionToSpecId(table));

        expireAllButLastSnapshot(table);
        Assertions.assertEquals(Set.of(1, 2), table.specs().keySet());
        Assertions.assertEquals(expected, partitionToSpecId(table));
    }

    @Test
    public void testGetPartitionsOfExpiredSnapshotsWithInitialSpecInUse() {
        Table table = createTable(new InMemoryCatalog(),
                PartitionSpec.builderFor(EVOLVED_SCHEMA).day("ts").build());
        append(table, "2026-01-01T00:00:00");
        table.updateSpec().removeField(Expressions.day("ts")).addField(Expressions.hour("ts")).commit();
        append(table, "2026-01-02T03:00:00");
        append(table, "2026-01-02T04:00:00");
        Map<String, Integer> expected = ImmutableMap.of(
                "ts_day=2026-01-01", 0, "ts_hour=2026-01-02-03", 1, "ts_hour=2026-01-02-04", 1);
        Assertions.assertEquals(expected, partitionToSpecId(table));

        expireAllButLastSnapshot(table);
        Assertions.assertEquals(Set.of(0, 1), table.specs().keySet());
        Assertions.assertEquals(expected, partitionToSpecId(table));

        // every live file is in the later spec now, while spec 0 stays in the metadata
        table.newDelete().deleteFile("/data/2026-01-01T00:00:00.parquet").commit();
        table.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1).cleanExpiredFiles(false).commit();
        table.refresh();
        Assertions.assertEquals(Set.of(0, 1), table.specs().keySet());
        Assertions.assertEquals(ImmutableMap.of("ts_hour=2026-01-02-03", 1, "ts_hour=2026-01-02-04", 1),
                partitionToSpecId(table));
    }

    @Test
    public void testGetPartitionsOfExpiredSnapshotsWithNullOfAddedField() {
        Table table = createTable(new InMemoryCatalog(),
                PartitionSpec.builderFor(EVOLVED_SCHEMA).day("ts").build());
        append(table, "2026-01-01T00:00:00");
        table.updateSpec().addField("region").commit();
        // the same day with a null region: equal to the partition of spec 0, which has no region
        append(table, "2026-01-01T01:00:00");
        Map<String, Integer> expected = ImmutableMap.of("ts_day=2026-01-01", 0, "ts_day=2026-01-01/region=null", 1);
        Assertions.assertEquals(expected, partitionToSpecId(table));

        expireAllButLastSnapshot(table);
        Assertions.assertEquals(expected, partitionToSpecId(table));
    }

    @Test
    public void testGetPartitionsOfExpiredSnapshotsKeepsEqualPartitionOfTaggedSnapshot() {
        Table table = createTable(new InMemoryCatalog(), PartitionSpec.unpartitioned());
        table.updateSpec().addField(Expressions.day("ts")).commit();
        append(table, "2026-01-01T00:00:00", 3);
        table.manageSnapshots().createTag("keep", table.currentSnapshot().snapshotId()).commit();
        table.updateSpec().addField("region").commit();
        append(table, "2026-01-01T01:00:00", 7);
        append(table, "2026-01-02T00:00:00", 1);

        // the snapshot of the later spec expires, the one of the earlier spec does not
        expireAllButLastSnapshot(table);
        Assertions.assertEquals(Set.of(1, 2), table.specs().keySet());
        Map<String, Partition> partitions = getPartitions(table);
        Assertions.assertEquals(Set.of("ts_day=2026-01-01", "ts_day=2026-01-02/region=null"), partitions.keySet());
        Assertions.assertEquals(3, partitions.get("ts_day=2026-01-01").getRecordCount());
    }

    @Test
    public void testGetPartitionsSkipsMissingSpecId() {
        IcebergCatalog catalog = Mockito.mock(IcebergCatalog.class, Mockito.CALLS_REAL_METHODS);
        Table nativeTable = Mockito.mock(Table.class);
        PartitionSpec currentSpec = Mockito.mock(PartitionSpec.class);
        Mockito.when(currentSpec.isUnpartitioned()).thenReturn(false);
        Mockito.when(nativeTable.spec()).thenReturn(currentSpec);
        Mockito.when(nativeTable.specs()).thenReturn(ImmutableMap.of(1, currentSpec));
        Mockito.when(nativeTable.name()).thenReturn("db.tbl");

        IcebergTable icebergTable = new IcebergTable(1, "srTable", "iceberg_catalog",
                "resource", "db", "tbl", "", Lists.newArrayList(), nativeTable, Maps.newHashMap());

        PartitionsTable partitionsTable = Mockito.mock(PartitionsTable.class);
        TableScan scan = Mockito.mock(TableScan.class);
        Mockito.when(partitionsTable.newScan()).thenReturn(scan);

        FileScanTask task = Mockito.mock(FileScanTask.class);
        DataTask dataTask = Mockito.mock(DataTask.class);
        StructLike row = Mockito.mock(StructLike.class);
        StructProjection partitionData = Mockito.mock(StructProjection.class);
        Mockito.when(task.asDataTask()).thenReturn(dataTask);
        Mockito.when(row.get(0, StructProjection.class)).thenReturn(partitionData);
        Mockito.when(row.get(1, Integer.class)).thenReturn(99);
        CloseableIterable<StructLike> rowIterable = CloseableIterable.withNoopClose(Lists.newArrayList(row));
        Mockito.when(dataTask.rows()).thenReturn(rowIterable);

        CloseableIterable<FileScanTask> taskIterable = CloseableIterable.withNoopClose(Lists.newArrayList(task));
        Mockito.when(scan.planFiles()).thenReturn(taskIterable);

        new MockUp<MetadataTableUtils>() {
            @Mock
            public Table createMetadataTableInstance(Table table, MetadataTableType type) {
                return partitionsTable;
            }
        };

        Map<String, Partition> partitions = catalog.getPartitions(icebergTable, -1, null);
        Assertions.assertTrue(partitions.isEmpty());
    }

    @Test
    public void testGetPartitionsAcceptsIntegerStatsColumns() {
        IcebergCatalog catalog = Mockito.mock(IcebergCatalog.class, Mockito.CALLS_REAL_METHODS);
        Table nativeTable = Mockito.mock(Table.class);
        PartitionSpec currentSpec = Mockito.mock(PartitionSpec.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);
        Mockito.when(currentSpec.isUnpartitioned()).thenReturn(false);
        Mockito.when(nativeTable.spec()).thenReturn(currentSpec);
        Mockito.when(nativeTable.specs()).thenReturn(ImmutableMap.of(1, currentSpec));
        Mockito.when(nativeTable.name()).thenReturn("db.tbl");
        Mockito.when(nativeTable.currentSnapshot()).thenReturn(snapshot);
        Mockito.when(snapshot.snapshotId()).thenReturn(10L);

        IcebergTable icebergTable = new IcebergTable(1, "srTable", "iceberg_catalog",
                "resource", "db", "tbl", "", Lists.newArrayList(), nativeTable, Maps.newHashMap());

        PartitionsTable partitionsTable = Mockito.mock(PartitionsTable.class);
        TableScan scan = Mockito.mock(TableScan.class);
        Mockito.when(partitionsTable.newScan()).thenReturn(scan);

        FileScanTask task = Mockito.mock(FileScanTask.class);
        DataTask dataTask = Mockito.mock(DataTask.class);
        StructLike row = Mockito.mock(StructLike.class);
        StructProjection partitionData = Mockito.mock(StructProjection.class);
        Mockito.when(task.asDataTask()).thenReturn(dataTask);
        Mockito.when(row.get(IcebergCatalog.PARTITION_DATA_COLUMN_INDEX, StructProjection.class)).thenReturn(partitionData);
        Mockito.when(row.get(IcebergCatalog.SPEC_ID_COLUMN_INDEX, Integer.class)).thenReturn(1);
        Mockito.when(row.get(IcebergCatalog.PARTITION_LAST_UPDATED_AT_COLUMN_INDEX, Long.class)).thenReturn(123L);
        Mockito.when(row.get(IcebergCatalog.PARTITION_RECORD_COUNT_COLUMN_INDEX, Number.class)).thenReturn(7);
        Mockito.when(row.get(IcebergCatalog.PARTITION_FILE_COUNT_COLUMN_INDEX, Number.class)).thenReturn(2);
        Mockito.when(row.get(IcebergCatalog.PARTITION_TOTAL_DATA_FILE_SIZE_COLUMN_INDEX, Number.class)).thenReturn(99L);
        Mockito.when(row.get(IcebergCatalog.PARTITION_POSITION_DELETE_RECORD_COUNT_COLUMN_INDEX, Number.class)).thenReturn(0);
        Mockito.when(row.get(IcebergCatalog.PARTITION_POSITION_DELETE_FILE_COUNT_COLUMN_INDEX, Number.class)).thenReturn(0);
        Mockito.when(row.get(IcebergCatalog.PARTITION_EQUALITY_DELETE_RECORD_COUNT_COLUMN_INDEX, Number.class)).thenReturn(0);
        Mockito.when(row.get(IcebergCatalog.PARTITION_EQUALITY_DELETE_FILE_COUNT_COLUMN_INDEX, Number.class)).thenReturn(0);

        CloseableIterable<StructLike> rowIterable = CloseableIterable.withNoopClose(Lists.newArrayList(row));
        Mockito.when(dataTask.rows()).thenReturn(rowIterable);

        CloseableIterable<FileScanTask> taskIterable = CloseableIterable.withNoopClose(Lists.newArrayList(task));
        Mockito.when(scan.planFiles()).thenReturn(taskIterable);

        new MockUp<MetadataTableUtils>() {
            @Mock
            public Table createMetadataTableInstance(Table table, MetadataTableType type) {
                return partitionsTable;
            }
        };

        new MockUp<com.starrocks.connector.PartitionUtil>() {
            @Mock
            public String convertIcebergPartitionToPartitionName(Table table, PartitionSpec spec,
                                                                 StructProjection partition) {
                return "dt=2023-12-04";
            }
        };

        Map<String, Partition> partitions = catalog.getPartitions(icebergTable, -1, null);
        Partition partition = partitions.get("dt=2023-12-04");
        Assertions.assertNotNull(partition);
        Assertions.assertTrue(partition.getVersion() >= 0);
    }

    @Test
    public void testGetPartitionsUsesSingleSpecForInitialSpecId() {
        // Iceberg 1.10+ reports spec id 0 for a partition whose writer snapshots expired; the table's only spec is 1
        IcebergCatalog catalog = Mockito.mock(IcebergCatalog.class, Mockito.CALLS_REAL_METHODS);
        Table nativeTable = Mockito.mock(Table.class);
        PartitionSpec currentSpec = Mockito.mock(PartitionSpec.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);
        Mockito.when(currentSpec.isUnpartitioned()).thenReturn(false);
        Mockito.when(currentSpec.specId()).thenReturn(1);
        Mockito.when(nativeTable.spec()).thenReturn(currentSpec);
        Mockito.when(nativeTable.specs()).thenReturn(ImmutableMap.of(1, currentSpec));
        Mockito.when(nativeTable.name()).thenReturn("db.tbl");
        Mockito.when(nativeTable.currentSnapshot()).thenReturn(snapshot);
        Mockito.when(snapshot.snapshotId()).thenReturn(10L);

        IcebergTable icebergTable = new IcebergTable(1, "srTable", "iceberg_catalog",
                "resource", "db", "tbl", "", Lists.newArrayList(), nativeTable, Maps.newHashMap());

        PartitionsTable partitionsTable = Mockito.mock(PartitionsTable.class);
        TableScan scan = Mockito.mock(TableScan.class);
        Mockito.when(partitionsTable.newScan()).thenReturn(scan);

        FileScanTask task = Mockito.mock(FileScanTask.class);
        DataTask dataTask = Mockito.mock(DataTask.class);
        StructLike row = Mockito.mock(StructLike.class);
        StructProjection partitionData = Mockito.mock(StructProjection.class);
        Mockito.when(task.asDataTask()).thenReturn(dataTask);
        Mockito.when(row.get(IcebergCatalog.PARTITION_DATA_COLUMN_INDEX, StructProjection.class)).thenReturn(partitionData);
        Mockito.when(row.get(IcebergCatalog.SPEC_ID_COLUMN_INDEX, Integer.class)).thenReturn(0);
        Mockito.when(row.get(IcebergCatalog.PARTITION_LAST_UPDATED_AT_COLUMN_INDEX, Long.class)).thenReturn(null);
        Mockito.when(row.get(IcebergCatalog.PARTITION_RECORD_COUNT_COLUMN_INDEX, Number.class)).thenReturn(7);
        Mockito.when(row.get(IcebergCatalog.PARTITION_FILE_COUNT_COLUMN_INDEX, Number.class)).thenReturn(2);
        Mockito.when(row.get(IcebergCatalog.PARTITION_TOTAL_DATA_FILE_SIZE_COLUMN_INDEX, Number.class)).thenReturn(99L);
        Mockito.when(row.get(IcebergCatalog.PARTITION_POSITION_DELETE_RECORD_COUNT_COLUMN_INDEX, Number.class)).thenReturn(0);
        Mockito.when(row.get(IcebergCatalog.PARTITION_POSITION_DELETE_FILE_COUNT_COLUMN_INDEX, Number.class)).thenReturn(0);
        Mockito.when(row.get(IcebergCatalog.PARTITION_EQUALITY_DELETE_RECORD_COUNT_COLUMN_INDEX, Number.class)).thenReturn(0);
        Mockito.when(row.get(IcebergCatalog.PARTITION_EQUALITY_DELETE_FILE_COUNT_COLUMN_INDEX, Number.class)).thenReturn(0);

        CloseableIterable<StructLike> rowIterable = CloseableIterable.withNoopClose(Lists.newArrayList(row));
        Mockito.when(dataTask.rows()).thenReturn(rowIterable);

        CloseableIterable<FileScanTask> taskIterable = CloseableIterable.withNoopClose(Lists.newArrayList(task));
        Mockito.when(scan.planFiles()).thenReturn(taskIterable);

        new MockUp<MetadataTableUtils>() {
            @Mock
            public Table createMetadataTableInstance(Table table, MetadataTableType type) {
                return partitionsTable;
            }
        };

        new MockUp<com.starrocks.connector.PartitionUtil>() {
            @Mock
            public String convertIcebergPartitionToPartitionName(Table table, PartitionSpec spec,
                                                                 StructProjection partition) {
                return "dt=2023-12-04";
            }
        };

        Map<String, Partition> partitions = catalog.getPartitions(icebergTable, -1, null);
        Partition partition = partitions.get("dt=2023-12-04");
        Assertions.assertNotNull(partition);
        Assertions.assertEquals(1, partition.getSpecId());
    }
}
