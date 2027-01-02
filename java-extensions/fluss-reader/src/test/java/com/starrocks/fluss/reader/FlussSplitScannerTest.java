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

package com.starrocks.fluss.reader;

import com.starrocks.jni.connector.ColumnType;
import com.starrocks.jni.connector.ColumnValue;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.Scan;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.lake.split.LakeSnapshotAndFlussLogSplit;
import org.apache.fluss.flink.lake.split.LakeSnapshotSplit;
import org.apache.fluss.flink.source.split.HybridSnapshotLogSplit;
import org.apache.fluss.flink.source.split.KvBatchSplit;
import org.apache.fluss.flink.source.split.LogSplit;
import org.apache.fluss.flink.source.split.SourceSplitBase;
import org.apache.fluss.flink.source.split.SourceSplitSerializer;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.paimon.utils.InstantiationUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class FlussSplitScannerTest {

    @Test
    public void testOpen() throws Exception {
        TableBucket bucket = new TableBucket(1, 0);
        LogScanner logScanner = mock(LogScanner.class);
        InternalRow row = GenericRow.of(
                7,
                null,
                GenericRow.of(42, BinaryString.fromString("hello")));
        when(logScanner.poll(any(Duration.class))).thenReturn(new ScanRecords(
                Collections.singletonMap(
                        bucket,
                        Collections.singletonList(
                                new ScanRecord(0, 0, ChangeType.INSERT, row)))));

        TablePath tablePath = TablePath.of("db", "table");
        TableInfo tableInfo = TableInfo.of(
                tablePath,
                1,
                1,
                TableDescriptor.builder()
                        .schema(Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .column("name", DataTypes.STRING())
                                .column("info", DataTypes.ROW(
                                        DataTypes.FIELD("f1", DataTypes.INT()),
                                        DataTypes.FIELD("f2", DataTypes.STRING())))
                                .build())
                        .distributedBy(1)
                        .build(),
                null,
                0,
                0);
        Scan scan = mock(Scan.class);
        when(scan.project(any(int[].class))).thenReturn(scan);
        when(scan.createLogScanner()).thenReturn(logScanner);
        Table table = mock(Table.class);
        when(table.getTableInfo()).thenReturn(tableInfo);
        when(table.newScan()).thenReturn(scan);
        Connection connection = mock(Connection.class);
        when(connection.getTable(tablePath)).thenReturn(table);

        Configuration conf = new Configuration();
        String runtimeConf = encode(conf);
        String catalogName = "test-catalog";
        String cacheKey = catalogName + ":" + Integer.toHexString(runtimeConf.hashCode());
        connectionCache().put(cacheKey, connection);
        ColumnType[][] capturedTypes = new ColumnType[1][];
        ColumnValue[] values = new ColumnValue[3];
        FlussSplitScanner scanner = new FlussSplitScanner(
                1,
                params(
                        "id,name,info",
                        "info.f2",
                        encodeSplit(new LogSplit(bucket, null, 0, 1)),
                        runtimeConf,
                        catalogName)) {
            @Override
            protected void initOffHeapTableWriter(
                    ColumnType[] requiredTypes, String[] requiredFields, int fetchSize) {
                capturedTypes[0] = requiredTypes;
                super.initOffHeapTableWriter(requiredTypes, requiredFields, fetchSize);
            }

            @Override
            protected void appendData(int index, ColumnValue value) {
                values[index] = value;
            }
        };

        try {
            scanner.open();
            Assertions.assertEquals(1, scanner.getNext());
            Assertions.assertEquals(7, values[0].getInt());
            Assertions.assertNull(values[1]);
            Assertions.assertEquals(List.of("f2"), capturedTypes[0][2].getChildNames());
            Assertions.assertEquals(List.of(1), capturedTypes[0][2].getFieldIndex());
        } finally {
            scanner.close();
            connectionCache().remove(cacheKey);
        }

        verify(logScanner).subscribe(0, 0);
        verify(logScanner).close();
        verify(table).close();
    }

    private static CloseableIterator<InternalRow> batch(AtomicInteger closeCount, InternalRow... rows) {
        return new CloseableIterator<InternalRow>() {
            private final Iterator<InternalRow> iterator = Arrays.asList(rows).iterator();

            @Override
            public boolean hasNext() {
                return iterator.hasNext();
            }

            @Override
            public InternalRow next() {
                return iterator.next();
            }

            @Override
            public void close() {
                closeCount.incrementAndGet();
            }
        };
    }

    @Test
    public void testBatchIsClosedWhenTheNextBatchIsRead() throws Exception {
        InternalRow first = GenericRow.of(1);
        InternalRow second = GenericRow.of(2);
        AtomicInteger firstClosed = new AtomicInteger();
        AtomicInteger secondClosed = new AtomicInteger();
        CloseableIterator<InternalRow> firstBatch = batch(firstClosed, first);
        CloseableIterator<InternalRow> secondBatch = batch(secondClosed, second);
        BatchScanner batchScanner = mock(BatchScanner.class);
        when(batchScanner.pollBatch(any(Duration.class))).thenReturn(firstBatch).thenReturn(secondBatch).thenReturn(null);
        FlussBatchScanner scanner = new FlussBatchScanner(batchScanner);

        Assertions.assertTrue(scanner.hasNext());
        Assertions.assertSame(first, scanner.getNext());
        Assertions.assertEquals(0, firstClosed.get());
        Assertions.assertTrue(scanner.hasNext());
        Assertions.assertEquals(1, firstClosed.get());
        Assertions.assertSame(second, scanner.getNext());
        Assertions.assertFalse(scanner.hasNext());
        Assertions.assertEquals(1, secondClosed.get());
        scanner.close();

        Assertions.assertEquals(1, firstClosed.get());
        Assertions.assertEquals(1, secondClosed.get());
        verify(batchScanner).close();
    }

    @Test
    public void testCloseClosesTheCurrentBatchAndTheScanner() throws Exception {
        InternalRow row = GenericRow.of(1);
        AtomicInteger closed = new AtomicInteger();
        CloseableIterator<InternalRow> currentBatch = batch(closed, row);
        BatchScanner batchScanner = mock(BatchScanner.class);
        when(batchScanner.pollBatch(any(Duration.class))).thenReturn(currentBatch);
        FlussBatchScanner scanner = new FlussBatchScanner(batchScanner);

        Assertions.assertTrue(scanner.hasNext());
        scanner.close();
        Assertions.assertEquals(1, closed.get());
        verify(batchScanner).close();

        // Closing again must not close the batch twice.
        scanner.close();
        Assertions.assertEquals(1, closed.get());
    }

    @Test
    public void testCloseClosesTheScannerWhenClosingTheCurrentBatchFails() throws Exception {
        CloseableIterator<InternalRow> currentBatch = new CloseableIterator<InternalRow>() {
            @Override
            public boolean hasNext() {
                return true;
            }

            @Override
            public InternalRow next() {
                return GenericRow.of(1);
            }

            @Override
            public void close() {
                throw new RuntimeException("batch close failed");
            }
        };
        BatchScanner batchScanner = mock(BatchScanner.class);
        when(batchScanner.pollBatch(any(Duration.class))).thenReturn(currentBatch);
        FlussBatchScanner scanner = new FlussBatchScanner(batchScanner);

        Assertions.assertTrue(scanner.hasNext());
        Assertions.assertThrows(RuntimeException.class, scanner::close);
        verify(batchScanner).close();
    }

    @Test
    public void testEmptyBatch() throws Exception {
        InternalRow row = GenericRow.of(7);
        BatchScanner batchScanner = mock(BatchScanner.class);
        when(batchScanner.pollBatch(any(Duration.class)))
                .thenReturn(CloseableIterator.emptyIterator())
                .thenReturn(CloseableIterator.wrap(Collections.singletonList(row).iterator()))
                .thenReturn(null);
        FlussBatchScanner scanner = new FlussBatchScanner(batchScanner);
        scanner.open();

        Assertions.assertTrue(scanner.hasNext());
        Assertions.assertSame(row, scanner.getNext());
        Assertions.assertFalse(scanner.hasNext());
        scanner.close();

        verify(batchScanner, times(3)).pollBatch(any(Duration.class));
        verify(batchScanner).close();
    }

    @Test
    public void testOpenPrimaryKeyBucketScansItsLiveKvState() throws Exception {
        TableBucket bucket = new TableBucket(1, 0);
        BatchScanner kvScanner = mock(BatchScanner.class);
        when(kvScanner.pollBatch(any(Duration.class)))
                .thenReturn(CloseableIterator.wrap(List.<InternalRow>of(
                        GenericRow.of(7, BinaryString.fromString("seven"))).iterator()))
                .thenReturn(null);
        Scan scan = mock(Scan.class);
        when(scan.project(any(int[].class))).thenReturn(scan);
        when(scan.createBatchScanner(bucket)).thenReturn(kvScanner);
        Table table = primaryKeyTable(scan);
        Connection connection = mock(Connection.class);
        when(connection.getTable(TablePath.of("db", "table"))).thenReturn(table);

        String runtimeConf = encode(new Configuration());
        String catalogName = "test-catalog-pk";
        String cacheKey = catalogName + ":" + Integer.toHexString(runtimeConf.hashCode());
        connectionCache().put(cacheKey, connection);
        ColumnValue[] values = new ColumnValue[2];
        FlussSplitScanner scanner = new FlussSplitScanner(
                2, params("id,name", "", encodeSplit(new KvBatchSplit(bucket, null)), runtimeConf, catalogName)) {
            @Override
            protected void appendData(int index, ColumnValue value) {
                values[index] = value;
            }
        };

        try {
            scanner.open();
            Assertions.assertEquals(1, scanner.getNext());
            Assertions.assertEquals(7, values[0].getInt());
            Assertions.assertEquals("seven", values[1].getString(ColumnType.TypeValue.STRING));
            Assertions.assertEquals(0, scanner.getNext());
        } finally {
            scanner.close();
            connectionCache().remove(cacheKey);
        }

        verify(scan).project(new int[] {0, 1});
        verify(scan).createBatchScanner(bucket);
        verify(kvScanner).close();
    }

    @Test
    public void testCountWithoutAnyRequiredFieldStillReadsOneColumnAndCountsTheRows() throws Exception {
        TableBucket bucket = new TableBucket(1, 0);
        LogScanner logScanner = mock(LogScanner.class);
        when(logScanner.poll(any(Duration.class))).thenReturn(new ScanRecords(Collections.singletonMap(bucket,
                List.of(new ScanRecord(0, 0, ChangeType.INSERT, GenericRow.of(7, BinaryString.fromString("seven"))),
                        new ScanRecord(1, 0, ChangeType.INSERT, GenericRow.of(8, BinaryString.fromString("eight")))))));
        Scan scan = mock(Scan.class);
        when(scan.project(any(int[].class))).thenReturn(scan);
        when(scan.createLogScanner()).thenReturn(logScanner);
        Table table = primaryKeyTable(scan);
        Connection connection = mock(Connection.class);
        when(connection.getTable(TablePath.of("db", "table"))).thenReturn(table);
        String runtimeConf = encode(new Configuration());
        String cacheKey = "test-catalog-count:" + Integer.toHexString(runtimeConf.hashCode());
        connectionCache().put(cacheKey, connection);
        FlussSplitScanner scanner = new FlussSplitScanner(2,
                params("", "", encodeSplit(new LogSplit(bucket, null, 0, 2)), runtimeConf, "test-catalog-count")) {
            @Override
            protected void appendData(int index, ColumnValue value) {
                Assertions.fail("count(*) has no column to append");
            }
        };

        try {
            scanner.open();
            Assertions.assertEquals(2, scanner.getNext());
        } finally {
            scanner.close();
            connectionCache().remove(cacheKey);
        }

        verify(scan).project(new int[] {0});
    }

    @Test
    public void testKvBatchSplitOfAPartitionIsScannedByItsBucket() throws Exception {
        TableBucket bucket = new TableBucket(1, 1001L, 2);
        BatchScanner kvScanner = mock(BatchScanner.class);
        when(kvScanner.pollBatch(any(Duration.class)))
                .thenReturn(CloseableIterator.wrap(List.<InternalRow>of(
                        GenericRow.of(1, BinaryString.fromString("one")),
                        GenericRow.of(2, BinaryString.fromString("two"))).iterator()))
                .thenReturn(null);
        Scan scan = mock(Scan.class);
        when(scan.project(any(int[].class))).thenReturn(scan);
        when(scan.createBatchScanner(bucket)).thenReturn(kvScanner);
        Table table = primaryKeyTable(scan);

        ConnectorScannerProxy scanner = FlussSplitScanner.createScanner(table, null,
                new KvBatchSplit(bucket, "2026-07-01"), new int[] {0, 1});
        List<String> rows = new ArrayList<>();
        try {
            scanner.open();
            while (scanner.hasNext()) {
                InternalRow row = scanner.getNext();
                rows.add(row.getInt(0) + ":" + row.getString(1));
            }
        } finally {
            scanner.close();
        }

        Assertions.assertEquals(List.of("1:one", "2:two"), rows);
        verify(scan).project(new int[] {0, 1});
        verify(scan).createBatchScanner(bucket);
        verify(kvScanner).close();
    }

    @Test
    public void testLakeAndLogSplitRequiresStoppingOffset() {
        TableBucket bucket = new TableBucket(1, 0);
        SourceSplitBase split = new LakeSnapshotAndFlussLogSplit(bucket, null, null, 3, -1);
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> FlussSplitScanner.createScanner(null, null, split, null));
        Assertions.assertTrue(error.getMessage().contains("Stopping offset is required"), error.getMessage());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLakeSnapshotSplitIsReadThroughTheProjectedLakeSource() {
        LakeSource<LakeSplit> lakeSource = mock(LakeSource.class);
        LakeSnapshotSplit split = new LakeSnapshotSplit(new TableBucket(1, 0), null, mock(LakeSplit.class), 0);

        ConnectorScannerProxy scanner = FlussSplitScanner.createScanner(null, lakeSource, split, new int[] {1});

        Assertions.assertTrue(scanner instanceof FlussBatchScanner);
        verify(lakeSource).withProject(argThat(fields -> Arrays.deepEquals(new int[][] { {1} }, fields)));
    }

    @Test
    public void testUnsupportedSplitTypeIsRejected() {
        UnsupportedOperationException error = Assertions.assertThrows(UnsupportedOperationException.class,
                () -> FlussSplitScanner.createScanner(null, null, mock(SourceSplitBase.class), null));
        Assertions.assertTrue(error.getMessage().contains("Unsupported split type"), error.getMessage());
    }

    @Test
    public void testKvSnapshotSplitIsRejectedBecauseItWouldLoadRocksDbInTheBe() {
        // KvSnapshotAndLogBatchScanner loads frocksdbjni in the BE process, which crashes the BE.
        SourceSplitBase split = new HybridSnapshotLogSplit(new TableBucket(1, 0), null, 5L, 0, false, 3L, 4L, true);
        UnsupportedOperationException error = Assertions.assertThrows(UnsupportedOperationException.class,
                () -> FlussSplitScanner.createScanner(null, null, split, new int[] {0}));
        Assertions.assertTrue(error.getMessage().contains("HybridSnapshotLogSplit"), error.getMessage());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testOpenSnapshotAndLog() throws Exception {
        TableBucket bucket = new TableBucket(1, 0);
        LogScanner logScanner = mock(LogScanner.class);
        Scan scan = mock(Scan.class);
        when(scan.project(any(int[].class))).thenReturn(scan);
        when(scan.createLogScanner()).thenReturn(logScanner);
        Table table = mock(Table.class);
        Schema schema = Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("name", DataTypes.STRING())
                .primaryKey("id")
                .build();
        when(table.getTableInfo()).thenReturn(TableInfo.of(
                TablePath.of("db", "table"), 1, 1,
                TableDescriptor.builder().schema(schema).distributedBy(1).build(), null, 0, 0));
        when(table.newScan()).thenReturn(scan);
        LakeSource<LakeSplit> lakeSource = mock(LakeSource.class);
        LakeSnapshotAndFlussLogSplit split = new LakeSnapshotAndFlussLogSplit(bucket, null, null, 3, 4);
        ConnectorScannerProxy scanner = FlussSplitScanner.createScanner(table, lakeSource, split, new int[] {1});
        try {
            scanner.open();
        } finally {
            scanner.close();
        }

        verify(scan).project(new int[] {1, 0});
        verify(lakeSource).withProject(argThat(fields -> Arrays.deepEquals(new int[][] { {1}, {0} }, fields)));
        verify(logScanner).subscribe(0, 3L);
        verify(logScanner).close();
    }

    private static Table primaryKeyTable(Scan scan) {
        Schema schema = Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("name", DataTypes.STRING())
                .primaryKey("id")
                .build();
        Table table = mock(Table.class);
        when(table.getTableInfo()).thenReturn(TableInfo.of(TablePath.of("db", "table"), 1, 1,
                TableDescriptor.builder().schema(schema).distributedBy(1).build(), null, 0, 0));
        when(table.newScan()).thenReturn(scan);
        return table;
    }

    @SuppressWarnings("unchecked")
    private static ConcurrentHashMap<String, Connection> connectionCache() throws Exception {
        Field field = FlussSplitScanner.class.getDeclaredField("CONNECTION_CACHE");
        field.setAccessible(true);
        return (ConcurrentHashMap<String, Connection>) field.get(null);
    }

    private static Map<String, String> params(
            String requiredFields, String nestedFields, String splitInfo, String runtimeConf, String catalogName) {
        return Map.of(
                "required_fields", requiredFields,
                "nested_fields", nestedFields,
                "split_info", splitInfo,
                "predicate_info", "",
                "runtime_conf", runtimeConf,
                "catalog_name", catalogName,
                "db_name", "db",
                "table_name", "table",
                "time_zone", "UTC");
    }

    private static String encode(Object value) throws IOException {
        return Base64.getUrlEncoder().encodeToString(InstantiationUtil.serializeObject(value));
    }

    private static String encodeSplit(SourceSplitBase split) throws IOException {
        return Base64.getUrlEncoder().encodeToString(
                new SourceSplitSerializer(null).serialize(split));
    }
}
