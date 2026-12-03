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

package com.starrocks.connector.delta;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.common.util.LogUtil;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.ConnectorProperties;
import com.starrocks.connector.ConnectorTableVersion;
import com.starrocks.connector.ConnectorType;
import com.starrocks.connector.DatabaseTableName;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.MetaPreparationItem;
import com.starrocks.connector.MetastoreType;
import com.starrocks.connector.PredicateSearchKey;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.RemoteFileInfoSource;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.HiveMetaClient;
import com.starrocks.connector.hive.HiveMetastore;
import com.starrocks.connector.hive.HiveMetastoreTest;
import com.starrocks.connector.hive.IHiveMetastore;
import com.starrocks.connector.metastore.MetastoreTable;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import io.delta.kernel.Scan;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.defaults.internal.data.vector.DefaultBinaryVector;
import io.delta.kernel.defaults.internal.data.vector.DefaultMapVector;
import io.delta.kernel.defaults.internal.data.vector.DefaultStructVector;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.internal.InternalScanFileUtils;
import io.delta.kernel.internal.ScanBuilderImpl;
import io.delta.kernel.internal.ScanImpl;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.data.GenericRow;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.types.BasePrimitiveType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

public class DeltaLakeMetadataTest {
    private HiveMetaClient client;
    private DeltaLakeMetadata deltaLakeMetadata;

    @BeforeEach
    public void setUp() throws Exception {
        HdfsEnvironment hdfsEnvironment = new HdfsEnvironment(Maps.newHashMap());

        client = new HiveMetastoreTest.MockedHiveMetaClient();
        IHiveMetastore hiveMetastore = new HiveMetastore(client, "delta0", MetastoreType.HMS);

        HMSBackedDeltaMetastore hmsBackedDeltaMetastore = new HMSBackedDeltaMetastore("delta0", hiveMetastore,
                new Configuration(), new DeltaLakeCatalogProperties(Maps.newHashMap()));
        DeltaMetastoreOperations deltaOps = new DeltaMetastoreOperations(
                CachingDeltaLakeMetastore.createQueryLevelInstance(hmsBackedDeltaMetastore, 10000), false,
                MetastoreType.HMS);

        deltaLakeMetadata = new DeltaLakeMetadata(hdfsEnvironment, "delta0", deltaOps, null,
                new ConnectorProperties(ConnectorType.DELTALAKE));
    }

    @Test
    public void testListDbNames() {
        List<String> dbNames = deltaLakeMetadata.listDbNames(new ConnectContext());
        Assertions.assertEquals(2, dbNames.size());
        Assertions.assertEquals("db1", dbNames.get(0));
        Assertions.assertEquals("db2", dbNames.get(1));
    }

    @Test
    public void testListTableNames() {
        List<String> tableNames = deltaLakeMetadata.listTableNames(new ConnectContext(), "db1");
        Assertions.assertEquals(2, tableNames.size());
        Assertions.assertEquals("table1", tableNames.get(0));
        Assertions.assertEquals("table2", tableNames.get(1));
    }

    @Test
    public void testListPartitionNames(@Mocked SnapshotImpl snapshot, @Mocked ScanBuilder scanBuilder,
                                       @Mocked Scan scan) {
        new MockUp<DeltaLakeMetastore>() {
            @mockit.Mock
            public DeltaLakeSnapshot getLatestSnapshot(String dbName, String tableName) {
                return new DeltaLakeSnapshot("db1", "table1", null, null,
                        new MetastoreTable("db1", "table1", "s3://bucket/path/to/table",
                                123));
            }
        };

        new MockUp<DeltaUtils>() {
            @Mock
            public DeltaLakeTable convertDeltaSnapshotToSRTable(String catalog, DeltaLakeSnapshot deltaLakeSnapshot) {
                return new DeltaLakeTable(1, "delta0", "db1", "table1",
                        Lists.newArrayList(), Lists.newArrayList("ts"), snapshot,
                        DeltaLakeEngine.create(new Configuration(false),
                                new DeltaLakeCatalogProperties(Maps.newHashMap()), null, null),
                        new MetastoreTable("db1", "table1", "s3://bucket/path/to/table",
                                123));
            }
        };

        // mock schema:
        // struct<add:struct<path:string,partitionValues:map<string,string>>>
        List<FilteredColumnarBatch> filteredColumnarBatches = Lists.newArrayList();

        ColumnVector[] addFileCols = new ColumnVector[2];
        addFileCols[0] = new DefaultBinaryVector(BasePrimitiveType.createPrimitive("string"),
                3, new byte[][] {new byte[] {'0', '0', '0', '0'},
                    new byte[] {'0', '0', '0', '1'}, new byte[] {'0', '0', '0', '2'}});

        int[] offsets = new int[] {0, 1, 2, 3};
        DataType mapType = new MapType(StringType.STRING, StringType.STRING, true);
        addFileCols[1] = new DefaultMapVector(3, mapType, Optional.empty(), offsets,
                new DefaultBinaryVector(BasePrimitiveType.createPrimitive("string"),
                        3, new byte[][] {new byte[] {'t', 's'}, new byte[] {'t', 's'}, new byte[] {'t', 's'}}),
                new DefaultBinaryVector(BasePrimitiveType.createPrimitive("string"),
                        3, new byte[][] {new byte[] {'1', '9', '9', '9'}, new byte[] {'2', '0', '0', '0'},
                            new byte[] {'2', '0', '0', '1'}})
        );
        // addFile schema, here we only care about the partitionValues, so not use all fields
        StructType addFileSchema = new StructType(Lists.newArrayList(
                new StructField("path", BasePrimitiveType.createPrimitive("string"), true),
                new StructField("partitionValues", mapType, true)));
        DefaultStructVector addFile = new DefaultStructVector(3, addFileSchema, Optional.empty(), addFileCols);
        // construct a columnar batch which only contains addFile
        ColumnarBatch columnarBatch = new DefaultColumnarBatch(3,
                new StructType(Lists.newArrayList(new StructField("add", addFileSchema, true))),
                new DefaultStructVector[] {addFile});

        FilteredColumnarBatch filteredColumnarBatch = new FilteredColumnarBatch(columnarBatch, Optional.empty());
        filteredColumnarBatches.add(filteredColumnarBatch);
        CloseableIterator<FilteredColumnarBatch> scanFilesAsBatches = new CloseableIterator<FilteredColumnarBatch>() {
            private int index = 0;

            @Override
            public boolean hasNext() {
                return index < filteredColumnarBatches.size();
            }

            @Override
            public FilteredColumnarBatch next() {
                return filteredColumnarBatches.get(index++);
            }

            @Override
            public void close() {
            }
        };

        new Expectations() {
            {
                snapshot.getScanBuilder();
                result = scanBuilder;
                minTimes = 0;

                scanBuilder.build();
                result = scan;
                minTimes = 0;

                scan.getScanFiles((Engine) any);
                result = scanFilesAsBatches;
                minTimes = 0;
            }
        };
        List<String> partitionNames =
                deltaLakeMetadata.listPartitionNames("db1", "table1", ConnectorMetadataRequestContext.DEFAULT);
        Assertions.assertEquals(3, partitionNames.size());
        Assertions.assertEquals("ts=1999", partitionNames.get(0));
        Assertions.assertEquals("ts=2000", partitionNames.get(1));
        Assertions.assertEquals("ts=2001", partitionNames.get(2));
    }

    @Test
    public void testTableExists() {
        Assertions.assertTrue(deltaLakeMetadata.tableExists(new ConnectContext(), "db1", "table1"));
    }

    @Test
    public void testGetTable() {
        new MockUp<CachingDeltaLakeMetastore>() {
            @mockit.Mock
            public DeltaLakeSnapshot getCachedSnapshot(DatabaseTableName databaseTableName) {
                return new DeltaLakeSnapshot("db1", "table1", null, null,
                        new MetastoreTable("db1", "table1", "path/to/table",
                                123));
            }
        };

        new MockUp<DeltaUtils>() {
            @mockit.Mock
            public DeltaLakeTable convertDeltaSnapshotToSRTable(String catalog, DeltaLakeSnapshot snapshot) {
                return new DeltaLakeTable(1, "delta0", "db1", "table1", Lists.newArrayList(),
                        Lists.newArrayList("col1"), null, null,
                        new MetastoreTable("db1", "table1", "path/to/table", 123));
            }
        };
        DeltaLakeTable deltaTable = (DeltaLakeTable) deltaLakeMetadata.getTable(new ConnectContext(), "db1", "table1");
        Assertions.assertNotNull(deltaTable);
        Assertions.assertEquals("table1", deltaTable.getName());
        Assertions.assertEquals(Table.TableType.DELTALAKE, deltaTable.getType());
        Assertions.assertEquals("path/to/table", deltaTable.getTableLocation());
    }

    @Test
    public void testDeltaTableSupportsParallelMetadataPreparation() {
        Assertions.assertTrue(newTable().supportPreCollectMetadata());
    }

    @Test
    public void testGetTableVersionRangeResolvesOrdinaryScanToPinnedSnapshot(@Mocked SnapshotImpl snapshot) {
        new Expectations() {
            {
                snapshot.getVersion();
                result = 42L;
                minTimes = 0;
            }
        };
        DeltaLakeTable table = new DeltaLakeTable(1, "delta0", "db1", "table1", Lists.newArrayList(),
                Lists.newArrayList(), snapshot, null, new MetastoreTable("db1", "table1", "path/to/table", 123));

        TvrVersionRange versionRange = deltaLakeMetadata.getTableVersionRange("db1", table, Optional.empty(),
                Optional.empty());

        Assertions.assertFalse(versionRange.end().isEmpty());
        Assertions.assertEquals(42L, versionRange.end().get());
    }

    @Test
    public void testGetTableVersionRangeLeavesSnapshotlessTableUnpinned() {
        TvrVersionRange versionRange = deltaLakeMetadata.getTableVersionRange("db1", newTable(), Optional.empty(),
                Optional.empty());

        Assertions.assertTrue(versionRange.end().isEmpty());
    }

    @Test
    public void testGetTableVersionRangeLeavesExplicitVersionUnresolved(@Mocked ConnectorTableVersion startVersion) {
        TvrVersionRange versionRange = deltaLakeMetadata.getTableVersionRange("db1", newTable(),
                Optional.of(startVersion), Optional.empty());

        Assertions.assertTrue(versionRange.end().isEmpty());
    }

    @Test
    public void testPrepareMetadataSkipsNonDeltaTable() {
        MetaPreparationItem item = new MetaPreparationItem(null, null, -1, TvrTableSnapshot.of(1L));

        Assertions.assertTrue(deltaLakeMetadata.prepareMetadata(item, null, null));
    }

    @Test
    public void testGetTableStatisticsUsesDefaultWhenExternalMetadataStatsAreDisabled() {
        DeltaLakeMetadata metadata = new DeltaLakeMetadata(new HdfsEnvironment(Maps.newHashMap()), "delta0", null,
                null, new ConnectorProperties(ConnectorType.DELTALAKE,
                Map.of(ConnectorProperties.ENABLE_GET_STATS_FROM_EXTERNAL_METADATA, "false")));
        ColumnRefOperator columnRef = new ColumnRefOperator(1, com.starrocks.type.IntegerType.INT, "id", true);

        Assertions.assertTrue(metadata.getTableStatistics(null, null,
                Map.of(columnRef, new Column("id", com.starrocks.type.IntegerType.INT)), Lists.newArrayList(),
                null, -1, TvrTableSnapshot.empty()).getColumnStatistics().containsKey(columnRef));
    }

    @Test
    public void testPrepareMetadataCollectsFilesForOrdinaryScanWithResolvedVersion(@Mocked SnapshotImpl snapshot,
                                                                                   @Mocked ScanBuilderImpl scanBuilder,
                                                                                   @Mocked ScanImpl scan) {
        new Expectations() {
            {
                snapshot.getVersion();
                result = 42L;
                minTimes = 0;

                snapshot.getScanBuilder();
                result = scanBuilder;
                minTimes = 0;

                scanBuilder.withFilter((Predicate) any);
                result = scanBuilder;
                minTimes = 0;

                scanBuilder.build();
                result = scan;
                minTimes = 0;

                scan.getScanFiles((Engine) any, true);
                result = emptyScanFilesIterator();
                minTimes = 0;
            }
        };
        DeltaLakeTable table = new DeltaLakeTable(1, "delta0", "db1", "table1", Lists.newArrayList(),
                Lists.newArrayList(), snapshot, newEngine(), new MetastoreTable("db1", "table1", "path/to/table", 123));

        TvrVersionRange versionRange = deltaLakeMetadata.getTableVersionRange("db1", table, Optional.empty(),
                Optional.empty());
        Assertions.assertFalse(versionRange.end().isEmpty(), "ordinary scan must resolve to a real version");

        MetaPreparationItem item = new MetaPreparationItem(table, null, -1, versionRange);
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setEnableConnectorIncrementalScanRanges(false);
        boolean result = deltaLakeMetadata.prepareMetadata(item, null, context);
        Assertions.assertTrue(result);

        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder().setTableVersionRange(versionRange).build();
        PredicateSearchKey key = PredicateSearchKey.of("db1", "table1", params);
        List<FileScanTask> prepared =
                Deencapsulation.<Map<PredicateSearchKey, List<FileScanTask>>>getField(deltaLakeMetadata, "splitTasks")
                        .get(key);
        Assertions.assertNotNull(prepared, "prepareMetadata must not no-op once the version range is resolved");
    }

    private static CloseableIterator<FilteredColumnarBatch> emptyScanFilesIterator() {
        return new CloseableIterator<FilteredColumnarBatch>() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public FilteredColumnarBatch next() {
                throw new java.util.NoSuchElementException();
            }

            @Override
            public void close() {
            }
        };
    }

    @Test
    public void testGetTableWithSemanticRootCause(@Mocked DeltaMetastoreOperations deltaOps) throws Exception {
        new Expectations() {
            {
                deltaOps.getTable("db_sem", "tbl_sem");
                result = new RuntimeException(new SemanticException("semantic detail message"));
            }
        };

        DeltaLakeMetadata metadata = new DeltaLakeMetadata(
                new HdfsEnvironment(Maps.newHashMap()), "delta0", deltaOps, null,
                new ConnectorProperties(ConnectorType.DELTALAKE));

        StarRocksConnectorException ex = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.getTable(null, "db_sem", "tbl_sem"));
        Assertions.assertTrue(LogUtil.getUnwoundExceptionMessage(ex).contains("semantic detail message"));
    }

    @Test
    public void testGetTableWithOtherRootCause(@Mocked DeltaMetastoreOperations deltaOps) throws Exception {
        new Expectations() {
            {
                deltaOps.getTable("db_io", "tbl_io");
                result = new RuntimeException(new java.io.IOException("io failure"));
            }
        };

        DeltaLakeMetadata metadata = new DeltaLakeMetadata(
                new HdfsEnvironment(Maps.newHashMap()), "delta0", deltaOps, null,
                new ConnectorProperties(ConnectorType.DELTALAKE));

        StarRocksConnectorException ex = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.getTable(null, "db_io", "tbl_io"));
        String expectedPrefix = "Failed to get Delta Lake table delta0.db_io.tbl_io";
        Assertions.assertTrue(ex.getMessage().contains(expectedPrefix));
        Assertions.assertTrue(LogUtil.getUnwoundExceptionMessage(ex).contains("io failure"));
    }

    @Test
    public void testGetRemoteFilesAsyncUsesPreparedSplitTasks() {
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(TvrTableSnapshot.of(7L))
                .build();
        PredicateSearchKey key = PredicateSearchKey.of("db1", "table1", params);
        FileScanTask task = new FileScanTask(null, 0L, Map.of(), null);
        Deencapsulation.<Map<PredicateSearchKey, List<FileScanTask>>>getField(deltaLakeMetadata, "splitTasks")
                .put(key, List.of(task));

        RemoteFileInfoSource source = deltaLakeMetadata.getRemoteFilesAsync(newTable(), params);

        Assertions.assertTrue(source.hasMoreOutput());
        RemoteFileInfo file = source.getOutput();
        Assertions.assertSame(task, ((DeltaRemoteFileInfo) file).getFileScanTask());
        Assertions.assertFalse(source.hasMoreOutput());
    }

    @Test
    public void testTriggerPlanFilesDelegatesAndSkipsScannedTable() {
        PredicateSearchKey key = newSearchKey();
        Deencapsulation.<Set<PredicateSearchKey>>getField(deltaLakeMetadata, "scannedTables").add(key);
        Deencapsulation.<Map<PredicateSearchKey, List<FileScanTask>>>getField(deltaLakeMetadata, "splitTasks")
                .put(key, List.of());
        ColumnRefOperator columnRef = new ColumnRefOperator(1, com.starrocks.type.IntegerType.INT, "id", true);

        Deencapsulation.invoke(deltaLakeMetadata, "triggerDeltaLakePlanFilesIfNeeded", key, newTable(),
                ConstantOperator.TRUE,
                Map.of(columnRef, new Column("id", com.starrocks.type.IntegerType.INT)));
        Deencapsulation.invoke(deltaLakeMetadata, "triggerDeltaLakePlanFilesIfNeeded", key, newTable(),
                ConstantOperator.TRUE,
                List.of("id"));
    }

    @Test
    public void testFailedPrecollectionSurfacesToListingButAllowsAsyncFallback() {
        PredicateSearchKey key = newSearchKey();
        CompletableFuture<Void> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("expected failure"));
        scanTaskFutures().put(key, failedFuture);

        StarRocksConnectorException exception = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> Deencapsulation.invoke(deltaLakeMetadata, "triggerDeltaLakePlanFilesIfNeeded", key, newTable(),
                        ConstantOperator.TRUE, new ConnectContext(), List.of(), Tracers.get(), true));
        Assertions.assertEquals("expected failure", exception.getCause().getMessage());

        Assertions.assertNull(Deencapsulation.invoke(deltaLakeMetadata, "getPreparedScanTasks", key));
    }

    @Test
    public void testCompletedPrecollectionFutureIsSharedByOtherCallers() {
        PredicateSearchKey key = newSearchKey();
        CompletableFuture<Void> completedFuture = CompletableFuture.completedFuture(null);
        FileScanTask task = new FileScanTask(null, 0L, Map.of(), null);
        scanTaskFutures().put(key, completedFuture);
        Deencapsulation.<Map<PredicateSearchKey, List<FileScanTask>>>getField(deltaLakeMetadata, "splitTasks")
                .put(key, List.of(task));

        Deencapsulation.invoke(deltaLakeMetadata, "triggerDeltaLakePlanFilesIfNeeded", key, newTable(),
                ConstantOperator.TRUE, new ConnectContext(), List.of(), Tracers.get(), true);

        List<FileScanTask> prepared = Deencapsulation.invoke(deltaLakeMetadata, "getPreparedScanTasks", key);
        Assertions.assertEquals(List.of(task), prepared);
    }

    @Test
    public void testTriggerPlanFilesSkipsCollectorThatCompletedBetweenChecks() {
        PredicateSearchKey key = newSearchKey();
        Set<PredicateSearchKey> scannedTables = Deencapsulation.getField(deltaLakeMetadata, "scannedTables");
        ConcurrentHashMap<PredicateSearchKey, CompletableFuture<Void>> futures =
                new ScanCompletionRaceMap(scannedTables);
        Deencapsulation.setField(deltaLakeMetadata, "scanTaskFutures", futures);

        Deencapsulation.invoke(deltaLakeMetadata, "triggerDeltaLakePlanFilesIfNeeded", key, newTable(),
                ConstantOperator.TRUE, new ConnectContext(), List.of(), Tracers.get());

        Assertions.assertFalse(futures.containsKey(key));
    }

    @Test
    public void testTriggerPlanFilesCleansUpAfterCollectionFailure() {
        PredicateSearchKey key = newSearchKey();

        Assertions.assertThrows(RuntimeException.class,
                () -> Deencapsulation.invoke(deltaLakeMetadata, "triggerDeltaLakePlanFilesIfNeeded", key, newTable(),
                        ConstantOperator.TRUE, new ConnectContext(), List.of(), Tracers.get()));
        Assertions.assertFalse(scanTaskFutures().containsKey(key));
    }

    @Test
    public void testCollectPlanFilesUpdatesStatisticsForEachFile(@Mocked SnapshotImpl snapshot,
                                                                 @Mocked Metadata metadata,
                                                                 @Mocked ScanBuilderImpl scanBuilder,
                                                                 @Mocked ScanImpl scan,
                                                                 @Mocked FilteredColumnarBatch batch) {
        StructType schema = new StructType().add("id", io.delta.kernel.types.IntegerType.INTEGER);
        DeltaLakeEngine engine = newEngine();
        CloseableIterator<FilteredColumnarBatch> batches = singleElementIterator(batch);
        CloseableIterator<Row> rows = singleElementIterator(scanFileRow());
        new Expectations() {
            {
                snapshot.getMetadata();
                result = metadata;
                minTimes = 0;

                metadata.getSchema();
                result = schema;
                minTimes = 0;

                metadata.getPartitionColNames();
                result = Set.of();
                minTimes = 0;

                snapshot.getScanBuilder();
                result = scanBuilder;

                scanBuilder.withFilter((Predicate) any);
                result = scanBuilder;

                scanBuilder.build();
                result = scan;

                scan.getScanFiles(engine, true);
                result = batches;

                batch.getRows();
                result = rows;
            }
        };
        DeltaLakeTable table = new DeltaLakeTable(1, "delta0", "db1", "table1",
                List.of(new Column("id", com.starrocks.type.IntegerType.INT)), List.of(), snapshot, engine,
                new MetastoreTable("db1", "table1", "path/to/table", 123));

        Deencapsulation.invoke(deltaLakeMetadata, "collectDeltaLakePlanFiles", newSearchKey(), table,
                ConstantOperator.TRUE, new ConnectContext(), List.of("id"), Tracers.get(), true, true);
    }

    @Test
    public void testIdentityStringPartitionColumns() {
        // Only string-typed partition columns are identity string partition columns: a non-string partition column
        // and a string non-partition column are both excluded. (Delta partitioning is always identity.)
        List<Column> schema = Lists.newArrayList(
                new Column("c1", com.starrocks.type.IntegerType.INT, true),      // non-partition int
                new Column("c2", com.starrocks.type.StringType.STRING, true),    // partition string -> kept
                new Column("c3", com.starrocks.type.IntegerType.INT, true),      // partition int -> excluded
                new Column("c4", com.starrocks.type.StringType.STRING, true));   // non-partition string -> excluded
        DeltaLakeTable table = new DeltaLakeTable(1, "delta0", "db1", "table1", schema,
                Lists.newArrayList("c2", "c3"), null, null,
                new MetastoreTable("db1", "table1", "path/to/table", 123));

        Assertions.assertEquals(Sets.newHashSet("c2"),
                DeltaLakeMetadata.identityStringPartitionColumns(table, Sets.newHashSet("c2", "c3")));
    }

    private static DeltaLakeTable newTable() {
        return new DeltaLakeTable(1, "delta0", "db1", "table1", Lists.newArrayList(), Lists.newArrayList(),
                null, null, new MetastoreTable("db1", "table1", "path/to/table", 123));
    }

    private static DeltaLakeEngine newEngine() {
        return new DeltaLakeEngine(new Configuration(), new DeltaLakeCatalogProperties(Map.of()), null, null);
    }

    private static PredicateSearchKey newSearchKey() {
        return PredicateSearchKey.of("db1", "table1", GetRemoteFilesParams.newBuilder().build());
    }

    @SuppressWarnings("unchecked")
    private Map<PredicateSearchKey, CompletableFuture<Void>> scanTaskFutures() {
        return Deencapsulation.getField(deltaLakeMetadata, "scanTaskFutures");
    }

    private static Row scanFileRow() {
        StructType addFileSchema = (StructType) InternalScanFileUtils.SCAN_FILE_SCHEMA_WITH_STATS.get("add").getDataType();
        Map<Integer, Object> addValues = new HashMap<>();
        addValues.put(addFileSchema.indexOf("path"), "part-00000.parquet");
        addValues.put(addFileSchema.indexOf("size"), 100L);
        addValues.put(addFileSchema.indexOf("modificationTime"), 1L);
        addValues.put(addFileSchema.indexOf("partitionValues"), VectorUtils.stringStringMapValue(Map.of()));
        Row addFile = new GenericRow(addFileSchema, addValues);

        Map<Integer, Object> scanValues = new HashMap<>();
        scanValues.put(InternalScanFileUtils.ADD_FILE_ORDINAL, addFile);
        scanValues.put(InternalScanFileUtils.SCAN_FILE_SCHEMA.indexOf("tableRoot"), "s3://bucket/table");
        return new GenericRow(InternalScanFileUtils.SCAN_FILE_SCHEMA, scanValues);
    }

    private static <T> CloseableIterator<T> singleElementIterator(T element) {
        return new CloseableIterator<>() {
            private boolean available = true;

            @Override
            public boolean hasNext() {
                return available;
            }

            @Override
            public T next() {
                available = false;
                return element;
            }

            @Override
            public void close() {
            }
        };
    }

    private static class ScanCompletionRaceMap extends ConcurrentHashMap<PredicateSearchKey, CompletableFuture<Void>> {
        private final Set<PredicateSearchKey> scannedTables;

        private ScanCompletionRaceMap(Set<PredicateSearchKey> scannedTables) {
            this.scannedTables = scannedTables;
        }

        @Override
        public CompletableFuture<Void> putIfAbsent(PredicateSearchKey key, CompletableFuture<Void> future) {
            scannedTables.add(key);
            return super.putIfAbsent(key, future);
        }
    }

    @Test
    public void testInvalidateTableForReadDoesNoRemoteLoad() {
        AtomicInteger snapshotLoads = new AtomicInteger();
        new MockUp<DeltaLakeMetastore>() {
            @Mock
            public DeltaLakeSnapshot getLatestSnapshot(String dbName, String tableName) {
                snapshotLoads.incrementAndGet();
                return new DeltaLakeSnapshot(dbName, tableName, null, null,
                        new MetastoreTable(dbName, tableName, "s3://bucket/path/to/table", 123));
            }
        };
        new MockUp<DeltaUtils>() {
            @Mock
            public DeltaLakeTable convertDeltaSnapshotToSRTable(String catalog, DeltaLakeSnapshot snapshot) {
                return new DeltaLakeTable(1, "delta0", "db1", "table1", Lists.newArrayList(), Lists.newArrayList(),
                        null, null, new MetastoreTable("db1", "table1", "s3://bucket/path/to/table", 123));
            }
        };
        HMSBackedDeltaMetastore hmsBackedDeltaMetastore = new HMSBackedDeltaMetastore("delta0",
                new HiveMetastore(client, "delta0", MetastoreType.HMS), new Configuration(),
                new DeltaLakeCatalogProperties(Maps.newHashMap()));
        CachingDeltaLakeMetastore catalogLevel = CachingDeltaLakeMetastore.createCatalogLevelInstance(
                hmsBackedDeltaMetastore, Executors.newSingleThreadExecutor(), 3600, -1, 100);
        DeltaMetastoreOperations deltaOps = new DeltaMetastoreOperations(
                CachingDeltaLakeMetastore.createQueryLevelInstance(catalogLevel, 100), true, MetastoreType.HMS);
        DeltaLakeMetadata metadata = new DeltaLakeMetadata(new HdfsEnvironment(Maps.newHashMap()), "delta0",
                deltaOps, new DeltaLakeCacheUpdateProcessor(catalogLevel), new ConnectorProperties(ConnectorType.DELTALAKE));

        Table table = metadata.getTable(new ConnectContext(), "db1", "table1");
        Assertions.assertEquals(1, snapshotLoads.get());

        // Invalidating for a read only drops the cached snapshot, at both cache levels; it does not read the log.
        metadata.invalidateTableForRead("db1", table);
        Assertions.assertEquals(1, snapshotLoads.get());

        // The next read loads the latest snapshot, past the query-level cache too.
        metadata.getTable(new ConnectContext(), "db1", "table1");
        Assertions.assertEquals(2, snapshotLoads.get());
    }
}
