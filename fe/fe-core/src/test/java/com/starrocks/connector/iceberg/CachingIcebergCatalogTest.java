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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.Ticker;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.MoreExecutors;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.LogUtil;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.CachingIcebergCatalog.IcebergTableName;
import com.starrocks.connector.iceberg.rest.IcebergRESTCatalog;
import com.starrocks.mysql.MysqlCommand;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Delegate;
import mockit.Expectations;
import mockit.Mocked;
import mockit.Verifications;
import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionsTable;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.starrocks.connector.iceberg.IcebergCatalogProperties.HIVE_METASTORE_URIS;
import static com.starrocks.connector.iceberg.IcebergCatalogProperties.ICEBERG_CATALOG_TYPE;

public class CachingIcebergCatalogTest {
    private static final String CATALOG_NAME = "iceberg_catalog";
    public static final IcebergCatalogProperties DEFAULT_CATALOG_PROPERTIES;
    public static final Map<String, String> DEFAULT_CONFIG = new HashMap<>();
    public static ConnectContext connectContext;

    static {
        DEFAULT_CONFIG.put(HIVE_METASTORE_URIS, "thrift://188.122.12.1:8732"); // non-exist ip, prevent to connect local service
        DEFAULT_CONFIG.put(ICEBERG_CATALOG_TYPE, "hive");
        DEFAULT_CATALOG_PROPERTIES = new IcebergCatalogProperties(DEFAULT_CONFIG);
    }

    @BeforeAll
    public static void beforeClass() throws Exception {
        connectContext = UtFrameUtils.createDefaultCtx();
    }

    @Test
    public void testNormalCreateAndDropDBTable(@Mocked IcebergCatalog icebergCatalog)
            throws MetaNotFoundException {
        new Expectations() {
            {
                icebergCatalog.createDB(connectContext, "test", (Map<String, String>) any);
                result = null;
                minTimes = 0;

                icebergCatalog.dropDB(connectContext, "test");
                result = null;
                minTimes = 0;

                icebergCatalog.dropTable(connectContext, "test", "table", anyBoolean);
                result = true;
                minTimes = 0;
            }
        };
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        cachingIcebergCatalog.createDB(connectContext, "test", new HashMap<>());
        cachingIcebergCatalog.dropDB(connectContext, "test");
        cachingIcebergCatalog.dropTable(connectContext, "test", "table", true);
        cachingIcebergCatalog.invalidateCache("test", "table");
        cachingIcebergCatalog.invalidatePartitionCache("test", "table");
    }

    @Test
    public void testInvalidateDatabaseCacheDropsEverySpellingOfTheName() {
        IcebergCatalog metastore = Mockito.mock(IcebergCatalog.class);
        Mockito.when(metastore.getDB(Mockito.any(), Mockito.anyString()))
                .thenAnswer(invocation -> new Database(1, invocation.getArgument(1)));
        CachingIcebergCatalog catalog = new CachingIcebergCatalog(CATALOG_NAME, metastore,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        Database mixedCase = catalog.getDB(connectContext, "Db");
        Database other = catalog.getDB(connectContext, "db2");
        Assertions.assertSame(mixedCase, catalog.getDB(connectContext, "Db"));

        catalog.invalidateDatabaseCache("db");
        Assertions.assertNotSame(mixedCase, catalog.getDB(connectContext, "Db"));
        Assertions.assertSame(other, catalog.getDB(connectContext, "db2"));
    }

    @Test
    public void testInvalidateDatabaseCacheDropsADatabaseBeingLoaded() throws Exception {
        Database before = new Database(1, "db", "hdfs://nn/before");
        Database after = new Database(2, "db", "hdfs://nn/after");
        CountDownLatch read = new CountDownLatch(1);
        CountDownLatch answer = new CountDownLatch(1);
        IcebergCatalog metastore = Mockito.mock(IcebergCatalog.class);
        Mockito.when(metastore.getDB(Mockito.any(), Mockito.eq("db"))).thenAnswer(invocation -> {
            read.countDown();
            Assertions.assertTrue(answer.await(30, TimeUnit.SECONDS));
            return before;
        }).thenReturn(after);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            CachingIcebergCatalog catalog = new CachingIcebergCatalog(CATALOG_NAME, metastore,
                    DEFAULT_CATALOG_PROPERTIES, executor);
            Future<Database> query = executor.submit(() -> catalog.getDB(connectContext, "db"));
            Assertions.assertTrue(read.await(30, TimeUnit.SECONDS));

            // The query has read the old database but not cached it yet
            Future<?> invalidation = executor.submit(() -> catalog.invalidateDatabaseCache("db"));
            try {
                invalidation.get(500, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                // it waits for the load
            }
            answer.countDown();
            Assertions.assertSame(before, query.get(30, TimeUnit.SECONDS));
            invalidation.get(30, TimeUnit.SECONDS);

            Assertions.assertSame(after, catalog.getDB(connectContext, "db"));
        } finally {
            answer.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testAsyncListPartitionNamesAfterExecutorShutdown(@Mocked IcebergCatalog icebergCatalog) {
        PartitionSpec spec = Mockito.mock(PartitionSpec.class);
        Mockito.when(spec.isUnpartitioned()).thenReturn(false);
        Table nativeTable = createBaseTableWithManifests(1, 0, spec);
        new Expectations() {
            {
                icebergCatalog.getPartitions((IcebergTable) any, anyLong, null);
                result = new HashMap<String, Partition>();
                minTimes = 0;
            }
        };
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, executor);
        executor.shutdown();
        IcebergTable table = IcebergTable.builder().setSrTableName("test")
                .setCatalogDBName("db").setCatalogTableName("test").setNativeTable(nativeTable).build();
        ConnectorMetadataRequestContext requestContext = new ConnectorMetadataRequestContext();
        SessionVariable sv = ConnectContext.getSessionVariableOrDefault();
        boolean previous = sv.isEnableConnectorAsyncListPartitions();
        sv.setEnableConnectorAsyncListPartitions(true);
        requestContext.setQueryMVRewrite(true);
        try {
            // A rejected background refresh falls back to the synchronous path instead of failing the query.
            Assertions.assertEquals(0, cachingIcebergCatalog.listPartitionNames(table, requestContext, null).size());
        } finally {
            sv.setEnableConnectorAsyncListPartitions(previous);
        }
    }

    @Test
    public void testListPartitionNames(@Mocked IcebergCatalog icebergCatalog) {
        PartitionSpec spec = Mockito.mock(PartitionSpec.class);
        Mockito.when(spec.isUnpartitioned()).thenReturn(false);
        Table nativeTable = createBaseTableWithManifests(1, 0, spec);
        new Expectations() {
            {
                icebergCatalog.getTable((ConnectContext) any, "db", "test");
                result = nativeTable;
                minTimes = 0;
            }
        };
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        IcebergTable table =
                IcebergTable.builder().setSrTableName("test")
                .setCatalogDBName("db").setCatalogTableName("test").setNativeTable(nativeTable).build();

        Assertions.assertFalse(nativeTable.spec().isUnpartitioned());
        {
            ConnectorMetadataRequestContext requestContext = new ConnectorMetadataRequestContext();
            SessionVariable sv = ConnectContext.getSessionVariableOrDefault();
            sv.setEnableConnectorAsyncListPartitions(true);
            requestContext.setQueryMVRewrite(true);
            List<String> res = cachingIcebergCatalog.listPartitionNames(table, requestContext, null);
            Assertions.assertNull(res);
        }
        {
            ConnectorMetadataRequestContext requestContext = new ConnectorMetadataRequestContext();
            SessionVariable sv = ConnectContext.getSessionVariableOrDefault();
            sv.setEnableConnectorAsyncListPartitions(false);
            requestContext.setQueryMVRewrite(true);
            List<String> res = cachingIcebergCatalog.listPartitionNames(table, requestContext, null);
            Assertions.assertEquals(res.size(), 0);
        }
    }

    @Test
    public void testGetPartitionsUsesCurrentSnapshotMicrosForUnpartitionedFallback() {
        IcebergCatalog catalog = new IcebergCatalog() {
            @Override
            public IcebergCatalogType getIcebergCatalogType() {
                return IcebergCatalogType.HIVE_CATALOG;
            }

            @Override
            public List<String> listAllDatabases(ConnectContext context) {
                return List.of();
            }

            @Override
            public Database getDB(ConnectContext context, String dbName) {
                return null;
            }

            @Override
            public List<String> listTables(ConnectContext context, String dbName) {
                return List.of();
            }

            @Override
            public void renameTable(ConnectContext context, String dbName, String tblName, String newTblName) {
            }

            @Override
            public Table getTable(ConnectContext context, String dbName, String tableName) {
                throw new UnsupportedOperationException();
            }
        };

        Table nativeTable = Mockito.mock(Table.class);
        PartitionSpec spec = Mockito.mock(PartitionSpec.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);
        PartitionsTable partitionsTable = Mockito.mock(PartitionsTable.class);
        TableScan tableScan = Mockito.mock(TableScan.class);

        Mockito.when(nativeTable.spec()).thenReturn(spec);
        Mockito.when(spec.isUnpartitioned()).thenReturn(true);
        Mockito.when(nativeTable.currentSnapshot()).thenReturn(snapshot);
        Mockito.when(nativeTable.name()).thenReturn("db.test");
        Mockito.when(snapshot.timestampMillis()).thenReturn(1234L);
        Mockito.when(snapshot.sequenceNumber()).thenReturn(9L);
        Mockito.when(partitionsTable.newScan()).thenReturn(tableScan);
        Mockito.when(tableScan.planFiles()).thenReturn(CloseableIterable.empty());

        try (MockedStatic<MetadataTableUtils> metadataTableUtils = Mockito.mockStatic(MetadataTableUtils.class)) {
            metadataTableUtils.when(() -> MetadataTableUtils.createMetadataTableInstance(
                    nativeTable, MetadataTableType.PARTITIONS)).thenReturn(partitionsTable);

            IcebergTable table = IcebergTable.builder()
                    .setSrTableName("test")
                    .setCatalogDBName("db")
                    .setCatalogTableName("test")
                    .setNativeTable(nativeTable)
                    .build();

            Map<String, Partition> partitions = catalog.getPartitions(table, -1, null);
            Partition partition = partitions.get(IcebergCatalog.EMPTY_PARTITION_NAME);

            Assertions.assertNotNull(partition);
            Assertions.assertEquals(TimeUnit.MICROSECONDS, partition.getModifiedTimeUnit());
            Assertions.assertEquals(TimeUnit.MILLISECONDS.toMicros(1234L), partition.getModifiedTime());
            Assertions.assertEquals(9L, partition.getVersion());
        }
    }

    @Test
    public void testPartitionCacheCountedInEstimateSize(@Mocked IcebergCatalog icebergCatalog) {
        PartitionSpec spec = Mockito.mock(PartitionSpec.class);
        Mockito.when(spec.isUnpartitioned()).thenReturn(false);
        Table nativeTable = createBaseTableWithManifests(1, 0, spec);
        Map<String, Partition> partitionMap = new HashMap<>();
        for (int i = 0; i < 1000; i++) {
            partitionMap.put("dt=part-" + i, new Partition(1234L, 1L));
        }
        new Expectations() {
            {
                icebergCatalog.getTable((ConnectContext) any, "db", "test");
                result = nativeTable;
                minTimes = 0;
                icebergCatalog.getPartitions((IcebergTable) any, anyLong, null);
                result = partitionMap;
                minTimes = 0;
            }
        };
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        IcebergTable table = IcebergTable.builder().setSrTableName("test")
                .setCatalogDBName("db").setCatalogTableName("test").setNativeTable(nativeTable).build();

        long before = cachingIcebergCatalog.estimateSize();
        cachingIcebergCatalog.getPartitions(table, 1L, null);
        long after = cachingIcebergCatalog.estimateSize();
        // partitionCache used to be excluded from estimateSize, so a full partition map was invisible.
        Assertions.assertTrue(after > before,
                "partitionCache must be counted in estimateSize; before=" + before + " after=" + after);
    }

    /**
     * The partitions of a query's snapshot load from the query's own table. The cache may already hold a newer
     * version that lost the snapshot (expired, or the table was dropped and re-created), and loading from it
     * failed the query with "Cannot find snapshot".
     */
    @Test
    public void testPartitionsLoadFromTheCallersTable(@Mocked IcebergCatalog icebergCatalog) {
        Table queryTable = Mockito.mock(Table.class);
        Table newerTable = Mockito.mock(Table.class);
        AtomicReference<Table> loadedFrom = new AtomicReference<>();
        new Expectations() {
            {
                icebergCatalog.getTable((ConnectContext) any, "db", "test");
                result = newerTable;
                minTimes = 0;
                icebergCatalog.getPartitions((IcebergTable) any, 7L, null);
                result = new Delegate<Map<String, Partition>>() {
                    Map<String, Partition> getPartitions(IcebergTable table, long snapshotId,
                                                         ExecutorService executorService) {
                        loadedFrom.set(table.getNativeTable());
                        return Map.of("dt=1", new Partition(1L, 1L));
                    }
                };
            }
        };
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        IcebergTable table = IcebergTable.builder().setSrTableName("test")
                .setCatalogDBName("db").setCatalogTableName("test").setNativeTable(queryTable).build();

        Assertions.assertEquals(1, cachingIcebergCatalog.getPartitions(table, 7L, null).size());
        Assertions.assertSame(queryTable, loadedFrom.get());
    }

    @Test
    public void testGetDB(@Mocked IcebergCatalog icebergCatalog, @Mocked Database db) {
        new Expectations() {
            {
                icebergCatalog.getDB(connectContext, "test");
                result = db;
                minTimes = 1;
            }
        };
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        Assertions.assertEquals(db, cachingIcebergCatalog.getDB(connectContext, "test"));
        Assertions.assertEquals(db, cachingIcebergCatalog.getDB(connectContext, "test"));
    }


    @Test
    public void testGetTable(@Mocked IcebergCatalog icebergCatalog) {
        Table nativeTable = createBaseTableWithManifests(1, 1);
        new Expectations() {
            {
                icebergCatalog.getTable(connectContext, "test", "table");
                result = nativeTable;
                minTimes = 1;
            }
        };
        //test for cache
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        Assertions.assertEquals(nativeTable, cachingIcebergCatalog.getTable(connectContext, "test", "table"));
        Assertions.assertEquals(nativeTable, cachingIcebergCatalog.getTable(connectContext, "test", "table"));
        cachingIcebergCatalog.invalidateCache("test", "table");
    }

    @Test
    public void testReloadCachedTableThatLostItsMetadata(@Mocked IcebergCatalog icebergCatalog) {
        AtomicReference<String> location = new AtomicReference<>("hdfs://path/to/table/metadata/v1.metadata.json");
        BaseMetastoreTableOperations ops = Mockito.mock(BaseMetastoreTableOperations.class);
        Mockito.when(ops.currentMetadataLocation()).thenAnswer(invocation -> location.get());
        Table cached = new BaseTable(ops, "test.table");
        Table reloaded = createBaseTableWithManifests(1, 1);
        new Expectations() {
            {
                icebergCatalog.getTable(connectContext, "test", "table");
                returns(cached, reloaded);
                times = 2;
            }
        };
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        Assertions.assertSame(cached, cachingIcebergCatalog.getTable(connectContext, "test", "table"));
        Assertions.assertSame(cached, cachingIcebergCatalog.getTable(connectContext, "test", "table"));

        // A commit racing an external drop refreshes the shared operations into a table that is not found.
        location.set(null);
        Assertions.assertSame(reloaded, cachingIcebergCatalog.getTable(connectContext, "test", "table"));
        Assertions.assertSame(reloaded, cachingIcebergCatalog.getTable(connectContext, "test", "table"));
    }

    // A table whose metadata loads its snapshot history lazily, as a REST catalog does in snapshot-loading-mode=refs.
    // Its history load returns a list without the current snapshot.
    static Table createTableWithBrokenLazySnapshots() {
        TableOperations ops = Mockito.mock(TableOperations.class);
        Mockito.when(ops.current()).thenReturn(createBrokenLazyMetadata());
        return new BaseTable(ops, "db.t");
    }

    static TableMetadata createBrokenLazyMetadata() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("lazy", new HashMap<>());
        catalog.createNamespace(Namespace.of("db"));
        Table table = catalog.createTable(TableIdentifier.of("db", "t"),
                new Schema(Types.NestedField.required(1, "c1", Types.IntegerType.get())), PartitionSpec.unpartitioned());
        for (String path : List.of("/data/a.parquet", "/data/b.parquet")) {
            table.newFastAppend().appendFile(DataFiles.builder(PartitionSpec.unpartitioned())
                    .withPath(path).withFileSizeInBytes(10).withRecordCount(1).build()).commit();
        }
        TableMetadata full = ((HasTableOperations) table).operations().current();
        List<Snapshot> stale = List.of(full.snapshots().get(0));
        return TableMetadata.buildFrom(full)
                .setSnapshotsSupplier(() -> stale)
                .discardChanges()
                .build();
    }

    @Test
    public void testReloadCachedTableThatLostItsCurrentSnapshot(@Mocked IcebergCatalog icebergCatalog) {
        Table cached = createTableWithBrokenLazySnapshots();
        Table reloaded = createBaseTableWithManifests(1, 1);
        new Expectations() {
            {
                icebergCatalog.getTable(connectContext, "test", "table");
                returns(cached, reloaded);
                times = 2;
            }
        };
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        Assertions.assertSame(cached, cachingIcebergCatalog.getTable(connectContext, "test", "table"));
        Assertions.assertFalse(CachingIcebergCatalog.hasLostCurrentSnapshot(cached));

        // The memory tracker must not trigger the lazy history load.
        cachingIcebergCatalog.estimateCount();
        Assertions.assertNotNull(cached.currentSnapshot());

        // A failed history load replaces the snapshot map before its validation throws.
        Assertions.assertThrows(IllegalArgumentException.class, cached::snapshots);
        Assertions.assertNull(cached.currentSnapshot());
        Assertions.assertTrue(CachingIcebergCatalog.hasLostCurrentSnapshot(cached));

        Assertions.assertSame(reloaded, cachingIcebergCatalog.getTable(connectContext, "test", "table"));
        Assertions.assertSame(reloaded, cachingIcebergCatalog.getTable(connectContext, "test", "table"));
    }

    @Test
    public void testTableLoadedAtMs(@Mocked IcebergCatalog icebergCatalog) {
        Table nativeTable = createBaseTableWithManifests(1, 1);
        new Expectations() {
            {
                icebergCatalog.getTable(connectContext, "test", "table");
                result = nativeTable;
                minTimes = 1;
            }
        };
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        long before = System.currentTimeMillis();
        Table cached = cachingIcebergCatalog.getTable(connectContext, "test", "table");
        long now = System.currentTimeMillis();
        OptionalLong loadedAt = cachingIcebergCatalog.tableLoadedAtMs(connectContext, "test", "table", cached, now);
        Assertions.assertTrue(loadedAt.isPresent());
        Assertions.assertTrue(loadedAt.getAsLong() >= before - 1000 && loadedAt.getAsLong() <= now,
                before + " <= " + loadedAt + " <= " + now);

        // A table object the cache did not load: its age is unknown.
        Assertions.assertFalse(cachingIcebergCatalog.tableLoadedAtMs(connectContext, "test", "table",
                createBaseTableWithManifests(1, 1), now).isPresent());
        cachingIcebergCatalog.invalidateCache("test", "table");
    }

    @Test
    public void testGetTableIOError(@Mocked IcebergCatalog icebergCatalog) {
        new Expectations() {
            {
                icebergCatalog.getTable(connectContext, "test", "table");
                result = new RuntimeException(new java.io.IOException("io failure"));
            }
        };

        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        StarRocksConnectorException ex = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> cachingIcebergCatalog.getTable(connectContext, "test", "table"));
        String expectedPrefix = "Failed to get iceberg table iceberg_catalog.test.table";
        Assertions.assertTrue(ex.getMessage().contains(expectedPrefix));
        Assertions.assertTrue(LogUtil.getUnwoundExceptionMessage(ex).contains("io failure"));
    }

    private int getStaticIntField(String fieldName) {
        try {
            java.lang.reflect.Field f = CachingIcebergCatalog.class.getDeclaredField(fieldName);
            f.setAccessible(true);
            return f.getInt(null);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private Table createBaseTableWithManifests(int snapshotCount, int manifestCount) {
        return createBaseTableWithManifests(snapshotCount, manifestCount, null);
    }

    private Table createBaseTableWithManifests(int snapshotCount, int manifestCount, PartitionSpec spec) {
        TableOperations ops = Mockito.mock(TableOperations.class);
        TableMetadata meta = Mockito.mock(TableMetadata.class);
        Snapshot currentSnapshot = Mockito.mock(Snapshot.class);

        List<Snapshot> snapshots = new ArrayList<>();
        for (int i = 0; i < snapshotCount; i++) {
            snapshots.add(Mockito.mock(Snapshot.class));
        }
        List<ManifestFile> manifests = new ArrayList<>();
        for (int i = 0; i < manifestCount; i++) {
            manifests.add(Mockito.mock(ManifestFile.class));
        }
        String uuid = UUID.randomUUID().toString();
        Mockito.when(ops.current()).thenReturn(meta);
        Mockito.when(meta.snapshots()).thenReturn(snapshots);
        Mockito.when(meta.currentSnapshot()).thenReturn(currentSnapshot);
        Mockito.when(meta.metadataFileLocation()).thenReturn("metadata-" + uuid);
        Mockito.when(meta.uuid()).thenReturn(uuid);
        if (spec != null) {
            Mockito.when(meta.spec()).thenReturn(spec);
        }
        Mockito.when(currentSnapshot.allManifests(Mockito.any())).thenReturn(manifests);

        return new BaseTable(ops, "db.tbl");
    }

    @Test
    public void testFindCachedDataFilesOnlyFromCompleteEntries(@Mocked IcebergCatalog icebergCatalog) {
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        Cache<String, Set<DataFile>> dataFileCache = Deencapsulation.getField(cachingIcebergCatalog, "dataFileCache");
        DataFile fileA = DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath("/data/a.parquet").withFileSizeInBytes(10).withRecordCount(1).build();
        DataFile fileB = DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath("/data/b.parquet").withFileSizeInBytes(10).withRecordCount(1).build();
        Set<String> wanted = Set.of("/data/a.parquet");

        ManifestFile manifest = Mockito.mock(ManifestFile.class);
        Mockito.when(manifest.path()).thenReturn("/metadata/m1.avro");
        Mockito.when(manifest.firstRowId()).thenReturn(null);
        Mockito.when(manifest.partitionSpecId()).thenReturn(0);
        Mockito.when(manifest.addedFilesCount()).thenReturn(1);
        Mockito.when(manifest.existingFilesCount()).thenReturn(1);
        Assertions.assertNull(cachingIcebergCatalog.findCachedDataFiles(manifest, wanted));

        dataFileCache.put("/metadata/m1.avro", Sets.newHashSet(fileA));
        Assertions.assertNull(cachingIcebergCatalog.findCachedDataFiles(manifest, wanted));

        dataFileCache.put("/metadata/m1.avro", Sets.newHashSet(fileA, fileB));
        Assertions.assertEquals(Map.of("/data/a.parquet", fileA),
                cachingIcebergCatalog.findCachedDataFiles(manifest, wanted));

        Mockito.when(manifest.existingFilesCount()).thenReturn(null);
        Assertions.assertNull(cachingIcebergCatalog.findCachedDataFiles(manifest, wanted));
    }

    @Test
    public void testCachedPartitionStatsFilesNeedCompleteEntry(@Mocked IcebergCatalog icebergCatalog) {
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        Cache<String, Set<DataFile>> dataFileCache = Deencapsulation.getField(cachingIcebergCatalog, "dataFileCache");
        DataFile fileA = DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath("/data/a.parquet").withFileSizeInBytes(10).withRecordCount(1).build();
        DataFile fileB = DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath("/data/b.parquet").withFileSizeInBytes(10).withRecordCount(1).build();
        ManifestFile manifest = Mockito.mock(ManifestFile.class);
        Mockito.when(manifest.path()).thenReturn("/metadata/m2.avro");
        Mockito.when(manifest.firstRowId()).thenReturn(null);
        Mockito.when(manifest.partitionSpecId()).thenReturn(0);
        Mockito.when(manifest.addedFilesCount()).thenReturn(1);
        Mockito.when(manifest.existingFilesCount()).thenReturn(1);
        // Not cached, then only part of the live entries cached: the caller has to read the manifest.
        Assertions.assertNull(cachingIcebergCatalog.cachedPartitionStatsFiles(manifest));
        dataFileCache.put("/metadata/m2.avro", Sets.newHashSet(fileA));
        Assertions.assertNull(cachingIcebergCatalog.cachedPartitionStatsFiles(manifest));
        dataFileCache.put("/metadata/m2.avro", Sets.newHashSet(fileA, fileB));
        Assertions.assertEquals(Set.of(fileA, fileB), cachingIcebergCatalog.cachedPartitionStatsFiles(manifest));
        // In constant time: files cached under another spec are left to the caller, which counts them.
        Mockito.when(manifest.partitionSpecId()).thenReturn(1);
        Assertions.assertEquals(Set.of(fileA, fileB), cachingIcebergCatalog.cachedPartitionStatsFiles(manifest));
        Mockito.when(manifest.partitionSpecId()).thenReturn(0);
        Mockito.when(manifest.addedFilesCount()).thenReturn(null);
        Assertions.assertNull(cachingIcebergCatalog.cachedPartitionStatsFiles(manifest));
    }

    @Test
    public void testInvalidateCache(@Mocked IcebergCatalog icebergCatalog) {
        Table nativeTable = createBaseTableWithManifests(1, 1);
        new Expectations() {
            {
                icebergCatalog.getTable(connectContext, "db1", "tbl1");
                result = nativeTable;
                times = 2; // Called twice: once for initial cache, once after invalidation
            }
        };

        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());

        // First call - populates cache
        Table t1 = cachingIcebergCatalog.getTable(connectContext, "db1", "tbl1");
        Assertions.assertEquals(nativeTable, t1);

        // Invalidate cache
        cachingIcebergCatalog.invalidateCache("db1", "tbl1");

        // Second call - should hit delegate again because cache was invalidated
        Table t2 = cachingIcebergCatalog.getTable(connectContext, "db1", "tbl1");
        Assertions.assertEquals(nativeTable, t2);
    }

    @Test
    public void testRenameTableDropsTheNewNameToo(@Mocked IcebergCatalog icebergCatalog) {
        // A table that had the new name before, dropped by another engine, may still be cached under it
        Table formerTable = createBaseTableWithManifests(1, 1);
        new Expectations() {
            {
                icebergCatalog.getTable(connectContext, "db1", "tbl2");
                result = formerTable;
                times = 2; // cached before the rename, loaded again after it
            }
        };
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        cachingIcebergCatalog.getTable(connectContext, "db1", "tbl2");

        cachingIcebergCatalog.renameTable(connectContext, "db1", "tbl1", "tbl2");

        cachingIcebergCatalog.getTable(connectContext, "db1", "tbl2");
    }

    @Test
    public void testTableCacheEnabled_hitsDelegateOnce(@Mocked IcebergCatalog delegate,
                                                       @Mocked IcebergCatalogProperties props,
                                                       @Mocked ConnectContext ctx) throws Exception {
        Table nativeTable = createBaseTableWithManifests(1, 1);
        new Expectations() {
            {
                props.isEnableIcebergMetadataCache(); 
                result = true;
                props.getIcebergMetaCacheTtlSec(); 
                result = 24L * 60 * 60;
                props.getIcebergDataFileCacheMemoryUsageRatio(); 
                result = 0.0;
                props.getIcebergDeleteFileCacheMemoryUsageRatio(); 
                result = 0.0;
                props.isEnableIcebergTableCache();
                result = true;
                props.getIcebergTableCacheMemoryUsageRatio();
                result = 1;

                delegate.getTable(ctx, "db1", "t1"); 
                result = nativeTable; 
                minTimes = 0;
            }
        };

        ExecutorService es = Executors.newFixedThreadPool(5);
        try {
            CachingIcebergCatalog catalog =
                    new CachingIcebergCatalog("iceberg0", delegate, props, es);

            org.apache.iceberg.Table r1 = catalog.getTable(ctx, "db1", "t1");
            org.apache.iceberg.Table r2 = catalog.getTable(ctx, "db1", "t1");

            org.junit.jupiter.api.Assertions.assertSame(r1, r2);

            new Verifications() {
                {
                    delegate.getTable(ctx, "db1", "t1"); 
                    times = 1;
                }
            };
        } finally {
            es.shutdownNow();
        }
    }

    @Test
    public void testTableCacheDisabled_hitsDelegateTwice(@Mocked IcebergCatalog delegate,
                                                         @Mocked IcebergCatalogProperties props,
                                                         @Mocked ConnectContext ctx) throws Exception {
        Table nativeTable1 = createBaseTableWithManifests(1, 1);
        createBaseTableWithManifests(1, 1);
        new Expectations() {
            {
                props.isEnableIcebergMetadataCache(); 
                result = true;
                props.getIcebergTableCacheMemoryUsageRatio();
                result = 0.0;
                props.getIcebergMetaCacheTtlSec(); 
                result = 60;
                props.getIcebergDataFileCacheMemoryUsageRatio(); 
                result = 0.0;
                props.getIcebergDeleteFileCacheMemoryUsageRatio(); 
                result = 0.0;

                delegate.getTable(ctx, "db1", "t1"); 
                result = nativeTable1;
                minTimes = 0;
            }
        };

        ExecutorService es = Executors.newFixedThreadPool(5);
        try {
            CachingIcebergCatalog catalog = new CachingIcebergCatalog("iceberg0", delegate, props, es);
            catalog.getTable(ctx, "db1", "t1");
            catalog.getTable(ctx, "db1", "t1");

            new Verifications() {
                {
                    delegate.getTable(ctx, "db1", "t1"); 
                    times = 2; //caffeine has a diff with guava here
                }
            };
        } finally {
            es.shutdownNow();
        }
    }

    @Test
    public void testEstimateCountReflectsTableCache(@Mocked IcebergCatalog icebergCatalog) {
        Table nativeTable = createBaseTableWithManifests(1, 1);
        new Expectations() {
            {
                icebergCatalog.getTable(connectContext, "db2", "tbl2");
                result = nativeTable;
                times = 1;
            }
        };
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        cachingIcebergCatalog.getTable(connectContext, "db2", "tbl2");
        Map<String, Long> counts = cachingIcebergCatalog.estimateCount();
        Assertions.assertEquals(1L, counts.get("Table"));
    }

    @Test
    public void testGetTableBypassCacheForRestCatalogForwardingAuthToken(@Mocked IcebergRESTCatalog restCatalog) {
        // A JWT-security REST catalog loads the table with the session's token, so it must not be cached.
        ConnectContext ctx = new ConnectContext();
        ctx.setAuthToken("token");
        Table nativeTable = createBaseTableWithManifests(1, 1);
        new Expectations() {
            {
                restCatalog.forwardsSessionToken(ctx);
                result = true;
                restCatalog.getTable(ctx, "db3", "tbl3");
                result = nativeTable;
                times = 2;
            }
        };

        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, restCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        Assertions.assertEquals(nativeTable, cachingIcebergCatalog.getTable(ctx, "db3", "tbl3"));
        Assertions.assertEquals(nativeTable, cachingIcebergCatalog.getTable(ctx, "db3", "tbl3"));
    }

    @Test
    public void testRestCatalogNotForwardingAuthTokenUsesCache(@Mocked IcebergRESTCatalog restCatalog) {
        // A REST catalog that authenticates with its own credential (e.g. oauth2) never forwards the session's
        // JWT, so the table is the same for every user and a JWT session is served from the cache.
        ConnectContext ctx = new ConnectContext();
        ctx.setAuthToken("token");
        Table nativeTable = createBaseTableWithManifests(1, 1);
        new Expectations() {
            {
                restCatalog.forwardsSessionToken(ctx);
                result = false;
                restCatalog.getTable(ctx, "db3", "tbl3");
                result = nativeTable;
                times = 1;
            }
        };

        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, restCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        Assertions.assertSame(nativeTable, cachingIcebergCatalog.getTable(ctx, "db3", "tbl3"));
        Assertions.assertSame(nativeTable, cachingIcebergCatalog.getTable(ctx, "db3", "tbl3"));
    }

    @Test
    public void testRestCatalogWithoutAuthTokenUsesCache(@Mocked IcebergRESTCatalog restCatalog) {
        // A REST catalog (including one with vended credentials) is served from the cache: the delegate
        // is hit once and the second getTable() is a cache hit. Guards the revert of the #69434 bypass.
        ConnectContext ctx = new ConnectContext();
        Table nativeTable = createBaseTableWithManifests(1, 1);
        new Expectations() {
            {
                restCatalog.getTable(ctx, "db4", "tbl4");
                result = nativeTable;
                times = 1;
            }
        };

        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, restCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());

        Assertions.assertSame(nativeTable, cachingIcebergCatalog.getTable(ctx, "db4", "tbl4"));
        Assertions.assertSame(nativeTable, cachingIcebergCatalog.getTable(ctx, "db4", "tbl4"));
    }

    @Test
    public void testReloadReturnsFreshTableWhenMetadataUnchanged(@Mocked IcebergCatalog delegate) throws Exception {
        ConnectContext ctx = new ConnectContext();
        Table oldTable = createBaseTableWithManifests(1, 1);
        Table freshTable = createBaseTableWithManifests(1, 1);
        // Identical metadata location on both: the removed short-circuit would have returned oldValue here,
        // so this asserts the fresh (renewed-credential) table is installed regardless of metadata equality.
        String sharedLocation = "s3://bucket/metadata/v1.metadata.json";
        Mockito.when(((BaseTable) oldTable).operations().current().metadataFileLocation()).thenReturn(sharedLocation);
        Mockito.when(((BaseTable) freshTable).operations().current().metadataFileLocation()).thenReturn(sharedLocation);

        AtomicInteger calls = new AtomicInteger();
        new Expectations() {
            {
                delegate.getTable((ConnectContext) any, "db1", "t1");
                result = new Delegate<Table>() {
                    Table get(ConnectContext c, String db, String tbl) {
                        return calls.getAndIncrement() == 0 ? oldTable : freshTable;
                    }
                };
            }
        };

        ExecutorService refreshExecutor = Executors.newSingleThreadExecutor();
        CachingIcebergCatalog catalog = new CachingIcebergCatalog(CATALOG_NAME, delegate,
                DEFAULT_CATALOG_PROPERTIES, refreshExecutor);
        LoadingCache<IcebergTableName, Table> tableCache = Deencapsulation.getField(catalog, "tables");
        IcebergTableName key = new IcebergTableName("db1", "t1");

        Assertions.assertSame(oldTable, catalog.getTable(ctx, "db1", "t1"));
        tableCache.refresh(key);
        // refresh dispatches reload() onto refreshExecutor; this FIFO barrier returns once it has run.
        refreshExecutor.submit(() -> { }).get();
        Assertions.assertSame(freshTable, tableCache.getIfPresent(key));
    }

    @Test
    public void testRefreshTableRenewsCredentialsWhenMetadataUnchanged(@Mocked IcebergCatalog delegate) {
        ConnectContext ctx = new ConnectContext();
        Table cachedTable = createBaseTableWithManifests(1, 1);
        Table reloadedTable = createBaseTableWithManifests(1, 1);
        // Identical metadata location: no snapshot change, so the background refresh keeps the
        // partition/file caches but must still swap in the reloaded table to pick up renewed credentials.
        String sharedLocation = "s3://bucket/metadata/v1.metadata.json";
        Mockito.when(((BaseTable) cachedTable).operations().current().metadataFileLocation()).thenReturn(sharedLocation);
        Mockito.when(((BaseTable) reloadedTable).operations().current().metadataFileLocation()).thenReturn(sharedLocation);

        AtomicInteger calls = new AtomicInteger();
        new Expectations() {
            {
                delegate.getTable((ConnectContext) any, "db1", "t1");
                result = new Delegate<Table>() {
                    Table get(ConnectContext c, String db, String tbl) {
                        return calls.getAndIncrement() == 0 ? cachedTable : reloadedTable;
                    }
                };
            }
        };

        ExecutorService executor = Executors.newSingleThreadExecutor();
        CachingIcebergCatalog catalog = new CachingIcebergCatalog(CATALOG_NAME, delegate,
                DEFAULT_CATALOG_PROPERTIES, executor);
        LoadingCache<IcebergTableName, Table> tableCache = Deencapsulation.getField(catalog, "tables");
        IcebergTableName key = new IcebergTableName("db1", "t1");

        Assertions.assertSame(cachedTable, catalog.getTable(ctx, "db1", "t1"));
        catalog.refreshTable("db1", "t1", ctx, executor);
        Assertions.assertSame(reloadedTable, tableCache.getIfPresent(key));
    }

    // A concurrent load that lands on the same metadata the refresh loaded (Caffeine's own reload, started by a
    // query just before the refresh) must not cost the entry. Only an entry on a different metadata wins the race.
    @Test
    public void testRefreshKeepsEntryConcurrentlyReloadedToSameMetadata(@Mocked IcebergCatalog delegate) {
        ConnectContext ctx = new ConnectContext();
        String sharedLocation = "s3://bucket/metadata/v1.metadata.json";
        Table cachedTable = createBaseTableWithManifests(1, 1);
        Table refreshedTable = createBaseTableWithManifests(1, 1);
        Table concurrentlyLoadedTable = createBaseTableWithManifests(1, 1);
        for (Table t : new Table[] {cachedTable, refreshedTable, concurrentlyLoadedTable}) {
            Mockito.when(((BaseTable) t).operations().current().metadataFileLocation()).thenReturn(sharedLocation);
        }

        AtomicInteger calls = new AtomicInteger();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            CachingIcebergCatalog catalog = new CachingIcebergCatalog(CATALOG_NAME, delegate,
                    DEFAULT_CATALOG_PROPERTIES, executor);
            LoadingCache<IcebergTableName, Table> tableCache = Deencapsulation.getField(catalog, "tables");
            IcebergTableName key = new IcebergTableName("db1", "t1");
            new Expectations() {
                {
                    delegate.getTable((ConnectContext) any, "db1", "t1");
                    result = new Delegate<Table>() {
                        Table get(ConnectContext c, String db, String tbl) {
                            if (calls.getAndIncrement() == 0) {
                                return cachedTable;
                            }
                            tableCache.put(key, concurrentlyLoadedTable);
                            return refreshedTable;
                        }
                    };
                }
            };

            Assertions.assertSame(cachedTable, catalog.getTable(ctx, "db1", "t1"));
            catalog.refreshTable("db1", "t1", ctx, executor);
            Assertions.assertSame(concurrentlyLoadedTable, tableCache.getIfPresent(key));
        } finally {
            executor.shutdownNow();
        }
    }

    // A table read only through server-side prepared statements must count as accessed, otherwise every
    // background refresh round invalidates it (and the next query loads it again).
    @Test
    public void testPreparedStatementMarksTableAccessed(@Mocked IcebergCatalog delegate) throws Exception {
        Table t = createBaseTableWithManifests(1, 1);
        new Expectations() {
            {
                delegate.getTable((ConnectContext) any, "db1", "t1");
                result = t;
            }
        };
        ConnectContext ctx = new ConnectContext();
        ctx.setCommand(MysqlCommand.COM_STMT_EXECUTE);
        ctx.setThreadLocalInfo();
        ExecutorService es = Executors.newFixedThreadPool(2);
        try {
            CachingIcebergCatalog catalog = new CachingIcebergCatalog(CATALOG_NAME, delegate,
                    DEFAULT_CATALOG_PROPERTIES, es);
            catalog.getTable(ctx, "db1", "t1");
            Map<IcebergTableName, Long> accessTimes = Deencapsulation.getField(catalog, "tableLatestAccessTime");
            Assertions.assertTrue(accessTimes.containsKey(new IcebergTableName("db1", "t1")),
                    "COM_STMT_EXECUTE did not record the table access");
        } finally {
            ConnectContext.remove();
            es.shutdownNow();
        }
    }

    // The background refresh reads the cached table past its refreshAfterWrite interval. That read must not start
    // Caffeine's own reload: the reload would replace the entry under the refresh, which then loses its
    // compare-and-replace and drops the table from the cache (and from the next background round).
    @Test
    public void testRefreshTableKeepsEntryPastRefreshInterval(@Mocked IcebergCatalog delegate) throws Exception {
        ConnectContext ctx = new ConnectContext();
        String sharedLocation = "s3://bucket/metadata/v1.metadata.json";
        AtomicInteger calls = new AtomicInteger();
        new Expectations() {
            {
                delegate.getTable((ConnectContext) any, "db1", "t1");
                result = new Delegate<Table>() {
                    Table get(ConnectContext c, String db, String tbl) {
                        calls.incrementAndGet();
                        Table t = createBaseTableWithManifests(1, 1);
                        Mockito.when(((BaseTable) t).operations().current().metadataFileLocation())
                                .thenReturn(sharedLocation);
                        return t;
                    }
                };
            }
        };

        Map<String, String> config = new HashMap<>(DEFAULT_CONFIG);
        config.put(IcebergCatalogProperties.ICEBERG_TABLE_CACHE_REFRESH_INVERVAL_SEC, "1");
        // run Caffeine's reload inline, so a reload started by a read has replaced the entry before the read returns
        ExecutorService direct = MoreExecutors.newDirectExecutorService();
        try (TableCacheFixture fixture = new TableCacheFixture(direct)) {
            fixture.createCatalog(CATALOG_NAME, delegate, new IcebergCatalogProperties(config));
            IcebergTableName key = new IcebergTableName("db1", "t1");
            Table initial = fixture.catalog.getTable(ctx, "db1", "t1");
            fixture.advanceMillis(1200);
            Assertions.assertEquals(1200, fixture.ageMillis(key));
            fixture.catalog.refreshTable("db1", "t1", ctx, direct);
            Table refreshed = fixture.tables.policy().getIfPresentQuietly(key);
            Assertions.assertNotNull(refreshed, "refresh dropped the table, delegate calls: " + calls.get());
            Assertions.assertNotSame(initial, refreshed);
            Assertions.assertEquals(2, calls.get(), "quiet lookup must not trigger a reload");
        }
    }

    @Test
    public void testRefreshTableDoesNotResurrectEntryInvalidatedDuringReload(@Mocked IcebergCatalog delegate) {
        assertRefreshLeavesNoEntryAfterConcurrentChange(delegate, false, false);
    }

    @Test
    public void testRefreshTableDoesNotResurrectEntryInvalidatedDuringReloadWhenMetadataUnchanged(
            @Mocked IcebergCatalog delegate) {
        assertRefreshLeavesNoEntryAfterConcurrentChange(delegate, true, false);
    }

    @Test
    public void testRefreshTableInvalidatesEntryReplacedDuringReload(@Mocked IcebergCatalog delegate) {
        assertRefreshLeavesNoEntryAfterConcurrentChange(delegate, false, true);
    }

    @Test
    public void testRefreshTableInvalidatesEntryReplacedDuringReloadWhenMetadataUnchanged(
            @Mocked IcebergCatalog delegate) {
        assertRefreshLeavesNoEntryAfterConcurrentChange(delegate, true, true);
    }

    // While a refresh is still reloading the table from the remote catalog, the cache entry changes underneath it:
    // either a commit on this FE invalidates it, or a concurrent load (e.g. a Caffeine refreshAfterWrite reload)
    // replaces it. The refresh must not write its reloaded table back, and must leave no entry behind so the next
    // access loads metadata at least as new as what the refresh saw.
    private void assertRefreshLeavesNoEntryAfterConcurrentChange(IcebergCatalog delegate, boolean sameLocation,
                                                                 boolean replaceEntry) {
        ConnectContext ctx = new ConnectContext();
        Table cachedTable = createBaseTableWithManifests(1, 1);
        Table staleReloadedTable = createBaseTableWithManifests(1, 1);
        if (sameLocation) {
            String sharedLocation = "s3://bucket/metadata/v1.metadata.json";
            Mockito.when(((BaseTable) cachedTable).operations().current().metadataFileLocation())
                    .thenReturn(sharedLocation);
            Mockito.when(((BaseTable) staleReloadedTable).operations().current().metadataFileLocation())
                    .thenReturn(sharedLocation);
        }

        Table concurrentlyLoadedTable = createBaseTableWithManifests(1, 1);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        CachingIcebergCatalog catalog = new CachingIcebergCatalog(CATALOG_NAME, delegate,
                DEFAULT_CATALOG_PROPERTIES, executor);
        LoadingCache<IcebergTableName, Table> tableCache = Deencapsulation.getField(catalog, "tables");
        IcebergTableName key = new IcebergTableName("db1", "t1");
        AtomicInteger calls = new AtomicInteger();
        new Expectations() {
            {
                delegate.getTable((ConnectContext) any, "db1", "t1");
                result = new Delegate<Table>() {
                    Table get(ConnectContext c, String db, String tbl) {
                        if (calls.getAndIncrement() == 0) {
                            return cachedTable;
                        }
                        if (replaceEntry) {
                            tableCache.put(key, concurrentlyLoadedTable);
                        } else {
                            catalog.invalidateTableCache("db1", "t1");
                        }
                        return staleReloadedTable;
                    }
                };
            }
        };

        Assertions.assertSame(cachedTable, catalog.getTable(ctx, "db1", "t1"));
        catalog.refreshTable("db1", "t1", ctx, executor);
        Assertions.assertNull(tableCache.getIfPresent(key));
    }

    @Test
    public void testRestTableCacheTtlIsCapped(@Mocked IcebergRESTCatalog restCatalog,
                                              @Mocked IcebergCatalog hiveCatalog) {
        // REST catalog: the table cache hard-expiry is capped regardless of the (default 24h) meta cache
        // TTL, so an idle vended-credential entry cannot outlive its token.
        CachingIcebergCatalog restCaching = new CachingIcebergCatalog(CATALOG_NAME, restCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        LoadingCache<IcebergTableName, Table> restCache = Deencapsulation.getField(restCaching, "tables");
        long restTtl = restCache.policy().expireAfterWrite().get().getExpiresAfter(TimeUnit.SECONDS);
        Assertions.assertTrue(restTtl <= 3000, "REST table cache TTL must be capped, was " + restTtl);

        // Non-REST catalog: TTL stays at the configured meta cache TTL (no credential to protect).
        CachingIcebergCatalog hiveCaching = new CachingIcebergCatalog(CATALOG_NAME, hiveCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        LoadingCache<IcebergTableName, Table> hiveCache = Deencapsulation.getField(hiveCaching, "tables");
        long hiveTtl = hiveCache.policy().expireAfterWrite().get().getExpiresAfter(TimeUnit.SECONDS);
        Assertions.assertEquals(DEFAULT_CATALOG_PROPERTIES.getIcebergMetaCacheTtlSec(), hiveTtl,
                "non-REST table cache TTL must equal the configured meta cache TTL");
    }

    @Test
    public void testGetCatalogPropertiesDelegatesToWrappedCatalog() {
        Map<String, String> expectedProperties = new HashMap<>();
        expectedProperties.put("s3.access-key-id", "test-key");
        expectedProperties.put("s3.secret-access-key", "test-secret");

        // Use Mockito for this test since JMockit doesn't properly handle default interface methods
        IcebergCatalog delegate = Mockito.mock(IcebergCatalog.class);
        Mockito.when(delegate.getCatalogProperties()).thenReturn(expectedProperties);

        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, delegate,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());

        Map<String, String> actualProperties = cachingIcebergCatalog.getCatalogProperties();
        Assertions.assertEquals(expectedProperties, actualProperties);
        Assertions.assertEquals("test-key", actualProperties.get("s3.access-key-id"));
        Assertions.assertEquals("test-secret", actualProperties.get("s3.secret-access-key"));

        // Verify that getCatalogProperties was called on the delegate
        Mockito.verify(delegate).getCatalogProperties();
    }

    private static final class ReloadGate {
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private Table result;
    }

    private static final class TableCacheFixture implements Ticker, AutoCloseable {
        private final AtomicLong nanos = new AtomicLong(TimeUnit.MINUTES.toNanos(1));
        private final Thread reader = Thread.currentThread();
        private final ExecutorService executor;
        private ReloadGate reload = new ReloadGate();
        private CachingIcebergCatalog catalog;
        private LoadingCache<IcebergTableName, Table> tables;

        TableCacheFixture(ExecutorService executor) {
            this.executor = executor;
        }

        @Override
        public long read() {
            return nanos.get();
        }

        void advanceMillis(long millis) {
            nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
        }

        long ageMillis(IcebergTableName key) {
            return tables.policy().expireAfterWrite().orElseThrow().ageOf(key, TimeUnit.MILLISECONDS).orElseThrow();
        }

        void createCatalog(String name, IcebergCatalog delegate, IcebergCatalogProperties properties) {
            // Only tables use newCacheBuilder directly from the constructor. Databases go through
            // newCacheBuilderWithMaximumSize; shared metadata stores must keep their own clocks.
            AtomicInteger injected = new AtomicInteger();
            try (MockedStatic<Caffeine> factory = Mockito.mockStatic(Caffeine.class, Mockito.CALLS_REAL_METHODS)) {
                factory.when(Caffeine::newBuilder).thenAnswer(invocation -> {
                    Caffeine<?, ?> builder = (Caffeine<?, ?>) invocation.callRealMethod();
                    List<String> callers = StackWalker.getInstance().walk(frames -> frames
                            .dropWhile(f -> !f.getClassName().equals(CachingIcebergCatalog.class.getName()))
                            .limit(2).map(StackWalker.StackFrame::getMethodName).toList());
                    if (callers.equals(List.of("newCacheBuilder", "<init>"))) {
                        builder.ticker(this);
                        injected.incrementAndGet();
                    }
                    return builder;
                });
                catalog = new CachingIcebergCatalog(name, delegate, properties, executor);
            }
            Assertions.assertEquals(1, injected.get(), "expected exactly one table cache builder");
            tables = Deencapsulation.getField(catalog, "tables");
        }

        Table loaded(Table table, long loadMillis) throws InterruptedException {
            if (Thread.currentThread() != reader) {
                reload.started.countDown();
                Assertions.assertTrue(reload.release.await(5, TimeUnit.SECONDS), "reload not released");
                reload.result = table;
            }
            advanceMillis(loadMillis);
            return table;
        }

        void awaitReloadStart() throws InterruptedException {
            Assertions.assertTrue(reload.started.await(5, TimeUnit.SECONDS), "no asynchronous reload");
        }

        // Call after the read returns and has installed Caffeine's completion callback. The single
        // worker processes the callback before this fence, even if the cache discards the result.
        Table finishPendingReload() throws Exception {
            ReloadGate pending = reload;
            pending.release.countDown();
            Table result = executor.submit(() -> pending.result).get(5, TimeUnit.SECONDS);
            if (pending.started.getCount() == 0) {
                Assertions.assertNotNull(result, "reload interrupted or timed out");
            }
            reload = new ReloadGate();
            return result;
        }

        @Override
        public void close() throws InterruptedException {
            reload.release.countDown();
            executor.shutdown();
            try {
                Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS), "cache executor did not stop");
            } finally {
                executor.shutdownNow();
                if (catalog != null) {
                    catalog.shutdown();
                }
            }
        }
    }

    private static Table prepareFreshnessTest(TableCacheFixture fixture, IcebergCatalog delegate, PartitionSpec spec,
                                              ConnectContext ctx, String dbName, String tblName, int refreshSec, int ttlSec) {
        AtomicLong counter = new AtomicLong();
        new Expectations() {
            {
                delegate.getPartitions((IcebergTable) any, anyLong, null);
                result = new HashMap<String, Partition>();

                delegate.getTable((ConnectContext) any, anyString, anyString);
                result = new Delegate<Table>() {
                    Table getTable(ConnectContext context, String db, String tbl) throws InterruptedException {
                        long n = counter.incrementAndGet();
                        Snapshot snapshot = Mockito.mock(Snapshot.class);
                        Mockito.when(snapshot.snapshotId()).thenReturn(n);
                        Mockito.when(snapshot.dataManifests(Mockito.any())).thenReturn(Lists.newArrayList());

                        TableMetadata meta = Mockito.mock(TableMetadata.class);
                        Mockito.when(meta.metadataFileLocation()).thenReturn("hdfs://path/to/table_" + n);
                        Mockito.when(meta.spec()).thenReturn(spec);
                        Mockito.when(meta.currentSnapshot()).thenReturn(snapshot);

                        TableOperations ops = Mockito.mock(TableOperations.class);
                        Mockito.when(ops.current()).thenReturn(meta);

                        return fixture.loaded(new BaseTable(ops, db + "." + tbl), 100);
                    }
                };
            }
        };

        Map<String, String> config = new HashMap<>();
        config.put(IcebergCatalogProperties.ICEBERG_TABLE_CACHE_REFRESH_INVERVAL_SEC, String.valueOf(refreshSec));
        config.put(IcebergCatalogProperties.ICEBERG_META_CACHE_TTL, String.valueOf(ttlSec));
        config.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, "hive");
        config.put(IcebergCatalogProperties.ICEBERG_TABLE_CACHE_MEMORY_SIZE_RATIO, "1");
        fixture.createCatalog("test_catalog", delegate, new IcebergCatalogProperties(config));
        Assertions.assertEquals(ttlSec, fixture.tables.policy().expireAfterWrite().orElseThrow()
                .getExpiresAfter(TimeUnit.SECONDS));
        Assertions.assertEquals(1, delegate.getTable(ctx, dbName, tblName).currentSnapshot().snapshotId());
        Assertions.assertEquals(2, delegate.getTable(ctx, dbName, tblName).currentSnapshot().snapshotId());
        Table tmp3 = delegate.getTable(ctx, dbName, tblName);
        Assertions.assertEquals(3, tmp3.currentSnapshot().snapshotId());
        IcebergTableName key = new IcebergTableName(dbName, tblName);
        Assertions.assertEquals(4, fixture.catalog.getTable(ctx, dbName, tblName).currentSnapshot().snapshotId());
        fixture.catalog.refreshTable(dbName, tblName, ctx, null);
        Assertions.assertEquals(5, fixture.tables.policy().getIfPresentQuietly(key).currentSnapshot().snapshotId());
        fixture.catalog.refreshTable(dbName, tblName, ctx, null);
        Assertions.assertEquals(6, fixture.tables.policy().getIfPresentQuietly(key).currentSnapshot().snapshotId());
        return tmp3;
    }

    @Test
    public void testCacheFreshnessBug(@Mocked IcebergCatalog delegate, @Mocked PartitionSpec spec) throws Exception {
        String dbName = "db";
        String tblName = "test_table";
        ConnectContext ctx = new ConnectContext();
        try (TableCacheFixture fixture = new TableCacheFixture(Executors.newSingleThreadExecutor())) {
            Table tmp3 = prepareFreshnessTest(fixture, delegate, spec, ctx, dbName, tblName, 5, 30);
            LoadingCache<IcebergTableName, Table> tables = fixture.tables;
            IcebergTableName key = new IcebergTableName(dbName, tblName);
            fixture.advanceMillis(6000);
            Table t1 = fixture.catalog.getTable(ctx, dbName, tblName);
            fixture.awaitReloadStart();
            Assertions.assertEquals(6, t1.currentSnapshot().snapshotId());
            // Reproduce the concurrent snapshot put during an asynchronous reload (regression in 3.5.9).
            IcebergTableName snapshotKey = new IcebergTableName(dbName, tblName, 3L);
            tables.put(snapshotKey, tmp3);
            Assertions.assertSame(tmp3, tables.policy().getIfPresentQuietly(snapshotKey));
            Assertions.assertEquals(7, fixture.finishPendingReload().currentSnapshot().snapshotId());
            // The concurrent load occupied the first 100 ms of the 10100 ms interval.
            fixture.advanceMillis(10000);
            Assertions.assertNotNull(tables.policy().getIfPresentQuietly(key));
            for (int i = 0; i < 4; i++) {
                tables.invalidate(new IcebergTableName(dbName, tblName));
            }
            Assertions.assertNull(tables.policy().getIfPresentQuietly(key));
            assertFreshAfterInvalidation(fixture, ctx, dbName, tblName, 8);
        }
    }

    private static void assertFreshAfterInvalidation(TableCacheFixture fixture, ConnectContext ctx,
                                                     String dbName, String tblName, long expectedSnapshot) throws Exception {
        CachingIcebergCatalog catalog = fixture.catalog;
        LoadingCache<IcebergTableName, Table> tables = fixture.tables;
        IcebergTableName key = new IcebergTableName(dbName, tblName);
        Table t2 = catalog.getTable(ctx, dbName, tblName);
        Assertions.assertEquals(expectedSnapshot, t2.currentSnapshot().snapshotId());
        Assertions.assertSame(t2, tables.getIfPresent(key));

        fixture.advanceMillis(1100);
        Table t3 = catalog.getTable(ctx, dbName, tblName);
        Assertions.assertSame(t2, t3);
        Assertions.assertSame(t3, tables.getIfPresent(key));
        Assertions.assertNull(fixture.finishPendingReload(), "fresh hit scheduled a reload");

        catalog.refreshTable(dbName, tblName, ctx, null);
        Table t4 = catalog.getTable(ctx, dbName, tblName);
        Assertions.assertSame(t4, tables.getIfPresent(key));
        Assertions.assertTrue(t4.currentSnapshot().snapshotId() > t3.currentSnapshot().snapshotId());
        Assertions.assertEquals(expectedSnapshot + 1, t4.currentSnapshot().snapshotId());
        Assertions.assertNotNull(tables.getIfPresent(new IcebergTableName(dbName, tblName)));
    }

    @Test
    public void testCacheFreshnessRandom(@Mocked IcebergCatalog delegate, @Mocked PartitionSpec spec) throws Exception {
        String dbName = "db";
        String tblName = "test_table";
        ConnectContext ctx = new ConnectContext();
        ExecutorService refreshExecutor = Executors.newSingleThreadExecutor();
        try (TableCacheFixture fixture = new TableCacheFixture(Executors.newSingleThreadExecutor())) {
            prepareFreshnessTest(fixture, delegate, spec, ctx, dbName, tblName, 2, 6);
            CachingIcebergCatalog catalog = fixture.catalog;
            LoadingCache<IcebergTableName, Table> tables = fixture.tables;
            IcebergTableName key = new IcebergTableName(dbName, tblName);
            fixture.advanceMillis(2100);
            Table t1 = catalog.getTable(ctx, dbName, tblName);
            fixture.awaitReloadStart();
            Assertions.assertEquals(6, t1.currentSnapshot().snapshotId());
            // Refresh a different key and invalidate while the original reload is in flight.
            catalog.refreshTable(dbName, dbName, ctx, null);
            tables.invalidateAll();
            Assertions.assertNull(tables.policy().getIfPresentQuietly(key));
            Table firstReload = fixture.finishPendingReload();
            Assertions.assertEquals(7, firstReload.currentSnapshot().snapshotId());

            // Unlike refreshTable's conditional replace, Caffeine can publish the in-flight result
            // after invalidateAll. Its 100 ms load is part of the 2100 ms interval, not extra time.
            Table published = tables.policy().getIfPresentQuietly(key);
            if (published != null) {
                Assertions.assertSame(firstReload, published);
                Assertions.assertEquals(0, fixture.ageMillis(key));
            }
            fixture.advanceMillis(2000);
            Assertions.assertSame(published, tables.policy().getIfPresentQuietly(key));
            if (published != null) {
                Assertions.assertEquals(2000, fixture.ageMillis(key));
            }
            catalog.refreshTable(dbName, dbName, ctx, null);
            Table read = catalog.getTable(ctx, dbName, tblName);
            if (published == null) {
                Assertions.assertEquals(8, read.currentSnapshot().snapshotId());
            } else {
                Assertions.assertSame(published, read);
            }
            catalog.refreshTable(dbName, dbName, ctx, refreshExecutor);

            // The hit is exactly on the refresh boundary. Fence any second reload before advancing
            // the rest of the 6100 ms interval, and measure expiry from the most recent write.
            Table secondReload = fixture.finishPendingReload();
            if (secondReload != null) {
                Assertions.assertNotNull(published);
                Assertions.assertEquals(8, secondReload.currentSnapshot().snapshotId());
            }
            Table latest = secondReload == null ? read : secondReload;
            long age = fixture.ageMillis(key);
            Assertions.assertEquals(latest == firstReload ? 2000 : 0, age);
            long untilExpiry = 6000 - age;
            fixture.advanceMillis(untilExpiry - 1);
            Assertions.assertSame(latest, tables.policy().getIfPresentQuietly(key));
            fixture.advanceMillis(1);
            Assertions.assertNull(tables.policy().getIfPresentQuietly(key));
            fixture.advanceMillis(6100 - untilExpiry - (secondReload == null ? 0 : 100));
            tables.invalidateAll();
            assertFreshAfterInvalidation(fixture, ctx, dbName, tblName, latest.currentSnapshot().snapshotId() + 1);
        } finally {
            refreshExecutor.shutdownNow();
            Assertions.assertTrue(refreshExecutor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testReloadIsAsync(@Mocked IcebergCatalog delegate,
                                  @Mocked IcebergCatalogProperties props,
                                  @Mocked ConnectContext ctx) throws Exception {
        System.out.println("===== test reload async =====");
        Table nativeTable1 = createBaseTableWithManifests(1, 1);
        Table nativeTable2 = createBaseTableWithManifests(2, 2);
        Mockito.when(((BaseTable) nativeTable1).operations().current().metadataFileLocation()).thenReturn("loc1");
        Mockito.when(((BaseTable) nativeTable2).operations().current().metadataFileLocation()).thenReturn("loc2");

        AtomicLong callCount = new AtomicLong(0);
        try (TableCacheFixture fixture = new TableCacheFixture(Executors.newSingleThreadExecutor())) {
            new Expectations() {
                {
                    props.isEnableIcebergMetadataCache();
                    result = true;
                    props.getIcebergMetaCacheTtlSec();
                    result = 60L;
                    props.getIcebergTableCacheRefreshIntervalSec();
                    result = 1L;
                    props.getIcebergTableCacheMemoryUsageRatio();
                    result = 1.0;
                    props.isEnableIcebergTableCache();
                    result = true;
                    props.getIcebergDataFileCacheMemoryUsageRatio();
                    result = 0.0;
                    props.getIcebergDeleteFileCacheMemoryUsageRatio();
                    result = 0.0;

                    delegate.getTable((ConnectContext) any, "db1", "t1");
                    result = new Delegate<Table>() {
                        Table capture(ConnectContext c, String db, String tbl) throws InterruptedException {
                            if (callCount.incrementAndGet() == 1) {
                                return nativeTable1;
                            }
                            return fixture.loaded(nativeTable2, 0);
                        }
                    };
                }
            };

            fixture.createCatalog("iceberg0", delegate, props);
            IcebergTableName key = new IcebergTableName("db1", "t1");
            Table cached = fixture.catalog.getTable(ctx, "db1", "t1");
            Assertions.assertSame(nativeTable1, cached);
            LoadingCache<IcebergTableName, Table> tableCache = fixture.tables;
            Table t1 = tableCache.get(key);
            Assertions.assertEquals(1, callCount.get());
            fixture.advanceMillis(999);
            Assertions.assertSame(t1, tableCache.get(key));
            Assertions.assertNull(fixture.finishPendingReload(), "reload scheduled before refresh interval");
            Assertions.assertEquals(1, callCount.get());
            fixture.advanceMillis(101);
            Table t2 = tableCache.get(key);
            fixture.awaitReloadStart();
            Assertions.assertSame(t1, nativeTable1, "table should be same yet");
            Assertions.assertSame(t1, cached, "table should be same yet");
            Assertions.assertSame(t1, t2, "table should be same yet");
            Assertions.assertSame(t1, tableCache.policy().getIfPresentQuietly(key));
            Assertions.assertSame(nativeTable2, fixture.finishPendingReload());
            fixture.advanceMillis(300);
            Assertions.assertEquals(2, callCount.get());
            Table t3 = tableCache.get(key);
            Assertions.assertSame(t3, nativeTable2, "table should be new after reload");
            Assertions.assertNull(fixture.finishPendingReload(), "reloaded table should still be fresh");
            Assertions.assertEquals(2, callCount.get());
        }
    }

    /**
     * Two concurrent refreshTable calls on the SAME table must be serialized: the second
     * waits for the first to finish before entering its critical section.
     */
    @Test
    public void testRefreshTableSameTableIsSerializedNotParallel() throws Exception {
        AtomicInteger concurrentRefreshes = new AtomicInteger(0);
        AtomicInteger maxConcurrentRefreshes = new AtomicInteger(0);
        CountDownLatch firstStarted = new CountDownLatch(1);

        IcebergCatalog delegate = Mockito.mock(IcebergCatalog.class);
        Mockito.when(delegate.getTable(Mockito.any(), Mockito.eq("db"), Mockito.eq("tbl")))
                .thenAnswer(inv -> {
                    int current = concurrentRefreshes.incrementAndGet();
                    maxConcurrentRefreshes.accumulateAndGet(current, Math::max);
                    firstStarted.countDown();
                    Thread.sleep(80);
                    concurrentRefreshes.decrementAndGet();

                    TableOperations ops = Mockito.mock(TableOperations.class);
                    TableMetadata meta = Mockito.mock(TableMetadata.class);
                    Mockito.when(ops.current()).thenReturn(meta);
                    Mockito.when(meta.metadataFileLocation()).thenReturn("loc-" + UUID.randomUUID());
                    Snapshot snap = Mockito.mock(Snapshot.class);
                    Mockito.when(snap.snapshotId()).thenReturn(1L);
                    Mockito.when(snap.dataManifests(Mockito.any())).thenReturn(List.of());
                    Mockito.when(meta.currentSnapshot()).thenReturn(snap);
                    return new BaseTable(ops, "db.tbl");
                });

        CachingIcebergCatalog catalog = new CachingIcebergCatalog(
                CATALOG_NAME, delegate, DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());

        // Populate cache with an initial table so refreshTable enters the update branch.
        TableOperations initOps = Mockito.mock(TableOperations.class);
        TableMetadata initMeta = Mockito.mock(TableMetadata.class);
        Snapshot initSnap = Mockito.mock(Snapshot.class);
        Mockito.when(initOps.current()).thenReturn(initMeta);
        Mockito.when(initMeta.metadataFileLocation()).thenReturn("loc-initial");
        Mockito.when(initMeta.currentSnapshot()).thenReturn(initSnap);
        Mockito.when(initSnap.snapshotId()).thenReturn(0L);
        Mockito.when(initSnap.dataManifests(Mockito.any())).thenReturn(List.of());
        BaseTable initTable = new BaseTable(initOps, "db.tbl");
        LoadingCache<IcebergTableName, Table> tables1 = Deencapsulation.getField(catalog, "tables");
        tables1.put(new IcebergTableName("db", "tbl"), initTable);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        ConnectContext ctx = new ConnectContext();

        pool.submit(() -> catalog.refreshTable("db", "tbl", ctx, null));
        firstStarted.await(2, TimeUnit.SECONDS);
        pool.submit(() -> catalog.refreshTable("db", "tbl", ctx, null));

        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.SECONDS);

        Assertions.assertEquals(1, maxConcurrentRefreshes.get(),
                "concurrent refreshes on same table must be serialized (max concurrent should be 1)");
    }

    /**
     * Two concurrent refreshTable calls on DIFFERENT tables must not block each other:
     * both should overlap in time.
     *
     * <p>A CyclicBarrier forces both threads to rendezvous inside the mock before either
     * proceeds, so the "max concurrent" reading is deterministic even under GC pressure.
     * No wall-clock assertion is used.
     */
    @Test
    public void testRefreshTableDifferentTablesRunInParallel() throws Exception {
        AtomicInteger maxConcurrent = new AtomicInteger(0);
        AtomicInteger concurrent = new AtomicInteger(0);
        // Barrier ensures both threads have incremented the counter before either continues.
        CyclicBarrier barrier = new CyclicBarrier(2);

        IcebergCatalog delegate = Mockito.mock(IcebergCatalog.class);
        Mockito.when(delegate.getTable(Mockito.any(), Mockito.eq("db"), Mockito.anyString()))
                .thenAnswer(inv -> {
                    int c = concurrent.incrementAndGet();
                    maxConcurrent.accumulateAndGet(c, Math::max);
                    // Wait until the other thread also reaches this point, guaranteeing overlap.
                    //
                    // Why 5 s: in the happy path both threads reach here in microseconds (the
                    // code path is a handful of ConcurrentHashMap ops + one synchronized block
                    // on different lock objects).  The timeout only fires when the lock is
                    // catalog-wide and permanently blocks the second thread — the regression we
                    // want to catch.
                    //
                    // Trade-off: a shorter timeout reduces false-negative latency when the
                    // regression is present, but risks a false-positive (flaky failure) under
                    // extreme GC pressure.  5 s is conservative enough to absorb even a full
                    // GC pause while still keeping test feedback fast.
                    try {
                        barrier.await(5, TimeUnit.SECONDS);
                    } catch (BrokenBarrierException | java.util.concurrent.TimeoutException e) {
                        throw new RuntimeException(
                                "Barrier timed out — second thread never reached the barrier. "
                                        + "This indicates catalog-wide locking is blocking concurrent "
                                        + "refreshes of different tables.", e);
                    }
                    concurrent.decrementAndGet();

                    TableOperations ops = Mockito.mock(TableOperations.class);
                    TableMetadata meta = Mockito.mock(TableMetadata.class);
                    Mockito.when(ops.current()).thenReturn(meta);
                    Mockito.when(meta.metadataFileLocation()).thenReturn("loc-" + UUID.randomUUID());
                    Snapshot snap = Mockito.mock(Snapshot.class);
                    Mockito.when(snap.snapshotId()).thenReturn(1L);
                    Mockito.when(snap.dataManifests(Mockito.any())).thenReturn(List.of());
                    Mockito.when(meta.currentSnapshot()).thenReturn(snap);
                    return new BaseTable(ops, "db." + inv.getArgument(2));
                });

        CachingIcebergCatalog catalog = new CachingIcebergCatalog(
                CATALOG_NAME, delegate, DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());

        LoadingCache<IcebergTableName, Table> tables2 = Deencapsulation.getField(catalog, "tables");
        // Pre-populate cache for both tables so refreshTable enters the update branch.
        for (String tbl : List.of("tbl1", "tbl2")) {
            TableOperations initOps = Mockito.mock(TableOperations.class);
            TableMetadata initMeta = Mockito.mock(TableMetadata.class);
            Snapshot initSnap = Mockito.mock(Snapshot.class);
            Mockito.when(initOps.current()).thenReturn(initMeta);
            Mockito.when(initMeta.metadataFileLocation()).thenReturn("loc-initial-" + tbl);
            Mockito.when(initMeta.currentSnapshot()).thenReturn(initSnap);
            Mockito.when(initSnap.snapshotId()).thenReturn(0L);
            Mockito.when(initSnap.dataManifests(Mockito.any())).thenReturn(List.of());
            tables2.put(new IcebergTableName("db", tbl), new BaseTable(initOps, "db." + tbl));
        }

        ExecutorService pool = Executors.newFixedThreadPool(2);
        ConnectContext ctx = new ConnectContext();

        pool.submit(() -> catalog.refreshTable("db", "tbl1", ctx, null));
        pool.submit(() -> catalog.refreshTable("db", "tbl2", ctx, null));

        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.SECONDS);

        // The barrier above guarantees deterministic overlap: if the lock were catalog-wide,
        // the second thread would block on synchronized() and the barrier would time out,
        // causing the test to fail with BrokenBarrierException before reaching this line.
        Assertions.assertEquals(2, maxConcurrent.get(),
                "refreshes on different tables should overlap (max concurrent should be 2)");
    }

    @Test
    public void testLoadLargePartitionSetTriggersDiagnosticLog(@Mocked IcebergCatalog delegate,
                                                               @Mocked IcebergCatalogProperties props,
                                                               @Mocked ConnectContext ctx) throws Exception {
        // Build a partition map exceeding PARTITION_LOAD_LOG_THRESHOLD (10000) so the diagnostic
        // INFO branch in the partition cache loader is exercised.
        Map<String, Partition> bigPartitions = new HashMap<>();
        for (int i = 0; i <= 10000; i++) {
            bigPartitions.put("p" + i, new Partition(0L, 0L));
        }

        PartitionSpec spec = Mockito.mock(PartitionSpec.class);
        Mockito.when(spec.fields()).thenReturn(java.util.Collections.emptyList());
        Mockito.when(spec.isUnpartitioned()).thenReturn(false);

        BaseTable nativeTable = (BaseTable) createBaseTableWithManifests(1, 0, spec);
        TableMetadata meta = nativeTable.operations().current();
        Mockito.when(meta.specsById()).thenReturn(Map.of(0, spec));

        Snapshot currentSnap = meta.currentSnapshot();
        Map<String, String> summary = new HashMap<>();
        summary.put(SnapshotSummary.TOTAL_DATA_FILES_PROP, "5");
        summary.put(SnapshotSummary.TOTAL_DELETE_FILES_PROP, "0");
        Mockito.when(currentSnap.snapshotId()).thenReturn(42L);
        Mockito.when(currentSnap.summary()).thenReturn(summary);

        new Expectations() {
            {
                props.isEnableIcebergMetadataCache();
                result = true;
                props.getIcebergMetaCacheTtlSec();
                result = 60L;
                // Read only by a table lookup; the partitions load from the caller's table.
                props.isEnableIcebergTableCache();
                result = true;
                minTimes = 0;
                props.getIcebergTableCacheMemoryUsageRatio();
                result = 1.0;
                props.getIcebergDataFileCacheMemoryUsageRatio();
                result = 0.0;
                props.getIcebergDeleteFileCacheMemoryUsageRatio();
                result = 0.0;

                delegate.getTable((ConnectContext) any, "db", "t");
                result = nativeTable;
                minTimes = 0;

                delegate.getPartitions((IcebergTable) any, -1L, null);
                result = bigPartitions;
                minTimes = 1;
            }
        };

        ExecutorService es = Executors.newSingleThreadExecutor();
        try {
            CachingIcebergCatalog catalog = new CachingIcebergCatalog("c0", delegate, props, es);
            IcebergTable icebergTable = IcebergTable.builder()
                    .setSrTableName("t")
                    .setCatalogDBName("db")
                    .setCatalogTableName("t")
                    .setNativeTable(nativeTable)
                    .build();

            // snapshotId == -1 forces the loader to fall back to nativeTable.currentSnapshot()
            // for the logged snapshot id and summary.
            Map<String, Partition> result = catalog.getPartitions(icebergTable, -1L, null);
            Assertions.assertEquals(10001, result.size());
        } finally {
            es.shutdownNow();
        }
    }
}
