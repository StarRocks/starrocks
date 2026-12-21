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
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.util.LogUtil;
import com.starrocks.connector.DatabaseTableName;
import com.starrocks.connector.MetastoreType;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.HiveMetaClient;
import com.starrocks.connector.hive.HiveMetastore;
import com.starrocks.connector.hive.HiveMetastoreTest;
import com.starrocks.connector.hive.IHiveMetastore;
import com.starrocks.connector.metastore.MetastoreTable;
import com.starrocks.mysql.MysqlCommand;
import com.starrocks.qe.ConnectContext;
import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TransactionBuilder;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.CheckpointAlreadyExistsException;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.internal.TableImpl;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class CachingDeltaLakeMetastoreTest {
    private HiveMetaClient client;
    private DeltaLakeMetastore metastore;
    private ExecutorService executor;
    private long expireAfterWriteSec = 30;
    private long refreshAfterWriteSec = -1;

    @BeforeEach
    public void setUp() throws Exception {
        client = new HiveMetastoreTest.MockedHiveMetaClient();
        IHiveMetastore hiveMetastore = new HiveMetastore(client, "delta0", MetastoreType.HMS);
        metastore = new HMSBackedDeltaMetastore("delta0", hiveMetastore, new Configuration(),
                new DeltaLakeCatalogProperties(Maps.newHashMap()));
        executor = Executors.newFixedThreadPool(5);
    }

    @Test
    public void testFilesystemSnapshotCacheIsCaseSensitiveAtBothLevels() {
        FileBasedDeltaLakeMetastore storage = Mockito.mock(FileBasedDeltaLakeMetastore.class);
        Mockito.when(storage.getLatestSnapshot(Mockito.anyString(), Mockito.anyString())).thenAnswer(invocation -> {
            String dbName = invocation.getArgument(0);
            String tableName = invocation.getArgument(1);
            return new DeltaLakeSnapshot(dbName, tableName, null, null,
                    new MetastoreTable(dbName, tableName, "s3://bucket/" + dbName + "/" + tableName, 123));
        });

        for (boolean catalogCacheEnabled : new boolean[] {false, true}) {
            IDeltaLakeMetastore catalog = catalogCacheEnabled
                    ? CachingDeltaLakeMetastore.createCatalogLevelInstance(storage, Runnable::run, 3600, -1, 100)
                    : storage;
            CachingDeltaLakeMetastore query = CachingDeltaLakeMetastore.createQueryLevelInstance(catalog, 100);
            List<DatabaseTableName> names = List.of(DatabaseTableName.of("sales", "orders"),
                    DatabaseTableName.of("sales", "Orders"), DatabaseTableName.of("Sales", "orders"));
            for (DatabaseTableName key : names) {
                DeltaLakeSnapshot snapshot = query.getCachedSnapshot(key);
                Assertions.assertEquals("s3://bucket/" + key.getDatabaseName() + "/" + key.getTableName(),
                        snapshot.getPath());
                Assertions.assertSame(snapshot, query.getCachedSnapshot(key));
                if (catalogCacheEnabled) {
                    CachingDeltaLakeMetastore catalogCache = (CachingDeltaLakeMetastore) catalog;
                    Assertions.assertSame(snapshot, catalogCache.getCachedSnapshot(key));
                    Assertions.assertTrue(catalogCache.isTablePresent(key));
                    CachingDeltaLakeMetastore anotherQuery =
                            CachingDeltaLakeMetastore.createQueryLevelInstance(catalog, 100);
                    Assertions.assertSame(snapshot, anotherQuery.getCachedSnapshot(key));
                }
            }
            Assertions.assertEquals(3L, query.estimateCount().get("tableCache"));
        }
        Mockito.verify(storage, Mockito.times(2)).getLatestSnapshot("sales", "orders");
        Mockito.verify(storage, Mockito.times(2)).getLatestSnapshot("sales", "Orders");
        Mockito.verify(storage, Mockito.times(2)).getLatestSnapshot("Sales", "orders");
    }

    @Test
    public void testFilesystemRefreshAndInvalidationKeepCaseDistinct() {
        FileBasedDeltaLakeMetastore storage = Mockito.mock(FileBasedDeltaLakeMetastore.class);
        Mockito.when(storage.getLatestSnapshot(Mockito.anyString(), Mockito.anyString())).thenAnswer(invocation -> {
            String dbName = invocation.getArgument(0);
            String tableName = invocation.getArgument(1);
            return new DeltaLakeSnapshot(dbName, tableName, null, null,
                    new MetastoreTable(dbName, tableName, "s3://bucket/" + dbName + "/" + tableName, 123));
        });
        new MockUp<ConnectContext>() {
            @Mock
            public static ConnectContext get() {
                ConnectContext context = new ConnectContext();
                context.setCommand(MysqlCommand.COM_QUERY);
                return context;
            }
        };
        CachingDeltaLakeMetastore cache = CachingDeltaLakeMetastore.createCatalogLevelInstance(
                storage, Runnable::run, 3600, -1, 100);
        DatabaseTableName lower = DatabaseTableName.of("sales", "orders");
        DatabaseTableName upperTable = DatabaseTableName.of("sales", "Orders");
        DatabaseTableName upperDb = DatabaseTableName.of("Sales", "orders");
        DeltaLakeSnapshot lowerSnapshot = cache.getCachedSnapshot(lower);
        DeltaLakeSnapshot upperTableSnapshot = cache.getCachedSnapshot(upperTable);
        DeltaLakeSnapshot upperDbSnapshot = cache.getCachedSnapshot(upperDb);
        Assertions.assertEquals(3, cache.getCachedTableNames().size());

        cache.refreshTable("sales", "Orders", true);
        Assertions.assertSame(lowerSnapshot, cache.getCachedSnapshot(lower));
        Assertions.assertNotSame(upperTableSnapshot, cache.getCachedSnapshot(upperTable));
        Assertions.assertSame(upperDbSnapshot, cache.getCachedSnapshot(upperDb));

        long previousRefreshLimit = Config.background_refresh_metadata_time_secs_since_last_access_secs;
        try {
            Config.background_refresh_metadata_time_secs_since_last_access_secs = -1;
            cache.refreshTableBackground("Sales", "orders");
            Assertions.assertNotSame(upperDbSnapshot, cache.getCachedSnapshot(upperDb));
            Assertions.assertSame(lowerSnapshot, cache.getCachedSnapshot(lower));
            Assertions.assertEquals(3, cache.getCachedTableNames().size());
        } finally {
            Config.background_refresh_metadata_time_secs_since_last_access_secs = previousRefreshLimit;
        }

        cache.invalidateTable("sales", "Orders");
        Assertions.assertFalse(cache.isTablePresent(upperTable));
        Assertions.assertTrue(cache.isTablePresent(lower));
        Assertions.assertTrue(cache.isTablePresent(upperDb));
        Assertions.assertEquals(2, cache.getCachedTableNames().size());
        cache.invalidateTable("Sales", "orders");
        Assertions.assertFalse(cache.isTablePresent(upperDb));
        Assertions.assertSame(lowerSnapshot, cache.getCachedSnapshot(lower));
        Assertions.assertEquals(1, cache.getCachedTableNames().size());
    }

    @Test
    public void testHmsSnapshotCacheRemainsCaseInsensitive() {
        IDeltaLakeMetastore storage = Mockito.mock(IDeltaLakeMetastore.class);
        DeltaLakeSnapshot snapshot = new DeltaLakeSnapshot("sales", "orders", null, null,
                new MetastoreTable("sales", "orders", "s3://bucket/sales/orders", 123));
        Mockito.when(storage.getLatestSnapshot("sales", "orders")).thenReturn(snapshot);
        CachingDeltaLakeMetastore catalog = CachingDeltaLakeMetastore.createCatalogLevelInstance(
                storage, Runnable::run, 3600, -1, 100);
        CachingDeltaLakeMetastore query = CachingDeltaLakeMetastore.createQueryLevelInstance(catalog, 100);
        Assertions.assertSame(snapshot, query.getCachedSnapshot(DatabaseTableName.of("sales", "orders")));
        Assertions.assertSame(snapshot, query.getCachedSnapshot(DatabaseTableName.of("Sales", "Orders")));
        Assertions.assertSame(snapshot, catalog.getCachedSnapshot(DatabaseTableName.of("Sales", "Orders")));
        catalog.invalidateTable("Sales", "Orders");
        Assertions.assertFalse(catalog.isTablePresent(DatabaseTableName.of("sales", "orders")));
    }

    @Test
    public void testGetAllDatabaseNames() {
        CachingDeltaLakeMetastore cachingDeltaLakeMetastore =
                CachingDeltaLakeMetastore.createCatalogLevelInstance(metastore, executor, expireAfterWriteSec,
                        refreshAfterWriteSec, 100);

        List<String> databaseNames = cachingDeltaLakeMetastore.getAllDatabaseNames();
        Assertions.assertEquals(Lists.newArrayList("db1", "db2"), databaseNames);
        CachingDeltaLakeMetastore queryLevelCache = CachingDeltaLakeMetastore.
                createQueryLevelInstance(cachingDeltaLakeMetastore, 100);
        Assertions.assertEquals(Lists.newArrayList("db1", "db2"), queryLevelCache.getAllDatabaseNames());
    }

    @Test
    public void testGetAllTableNames() {
        CachingDeltaLakeMetastore cachingDeltaLakeMetastore =
                CachingDeltaLakeMetastore.createCatalogLevelInstance(metastore, executor, expireAfterWriteSec,
                        refreshAfterWriteSec, 100);

        List<String> tableNames = cachingDeltaLakeMetastore.getAllTableNames("db1");
        Assertions.assertEquals(Lists.newArrayList("table1", "table2"), tableNames);
        CachingDeltaLakeMetastore queryLevelCache = CachingDeltaLakeMetastore.
                createQueryLevelInstance(cachingDeltaLakeMetastore, 100);
        Assertions.assertEquals(Lists.newArrayList("table1", "table2"), queryLevelCache.getAllTableNames("db1"));
    }

    @Test
    public void testGetDb() {
        CachingDeltaLakeMetastore cachingDeltaLakeMetastore =
                CachingDeltaLakeMetastore.createCatalogLevelInstance(metastore, executor, expireAfterWriteSec,
                        refreshAfterWriteSec, 100);

        Database database = cachingDeltaLakeMetastore.getDb("db1");
        Assertions.assertEquals("db1", database.getFullName());
    }

    @Test
    public void testGetTable() {
        new MockUp<CachingDeltaLakeMetastore>() {
            @mockit.Mock
            public DeltaLakeSnapshot getCachedSnapshot(DatabaseTableName databaseTableName) {
                return new DeltaLakeSnapshot("db1", "table1", null, null,
                        new MetastoreTable("db1", "table1", "s3://bucket/path/to/table",
                                123));
            }
        };

        new MockUp<DeltaUtils>() {
            @mockit.Mock
            public DeltaLakeTable convertDeltaSnapshotToSRTable(String catalog, DeltaLakeSnapshot snapshot) {
                return new DeltaLakeTable(1, "delta0", "db1", "table1",
                        Lists.newArrayList(), Lists.newArrayList("ts"), null, null,
                        new MetastoreTable("db1", "table1", "s3://bucket/path/to/table",
                                123));
            }
        };

        CachingDeltaLakeMetastore cachingDeltaLakeMetastore =
                CachingDeltaLakeMetastore.createCatalogLevelInstance(metastore, executor, expireAfterWriteSec,
                        refreshAfterWriteSec, 100);

        Table table = cachingDeltaLakeMetastore.getTable("db1", "table1");
        Assertions.assertTrue(table instanceof DeltaLakeTable);
        DeltaLakeTable deltaLakeTable = (DeltaLakeTable) table;
        Assertions.assertEquals("db1", deltaLakeTable.getCatalogDBName());
        Assertions.assertEquals("table1", deltaLakeTable.getCatalogTableName());
        Assertions.assertEquals("s3://bucket/path/to/table", deltaLakeTable.getTableLocation());
    }

    @Test
    public void testGetLatestSnapshot1() {
        Throwable exception = assertThrows(StarRocksConnectorException.class, () -> {
            new MockUp<HMSBackedDeltaMetastore>() {
                @mockit.Mock
                public MetastoreTable getMetastoreTable(String dbName, String tableName) {
                    return new MetastoreTable("db1", "table1", "s3://bucket/path/to/table", 123);
                }
            };

            new MockUp<TableImpl>() {
                @mockit.Mock
                public io.delta.kernel.Table forPath(Engine engine, String path) {
                    throw new TableNotFoundException("Table not found");
                }
            };

            metastore.getLatestSnapshot("db1", "table1");
        });
        assertThat(exception.getMessage(), containsString("Failed to find Delta table delta0.db1.table1"));
    }

    @Test
    public void testGetLatestSnapshot2() {
        Throwable exception = assertThrows(RuntimeException.class, () -> {
            io.delta.kernel.Table table = new io.delta.kernel.Table() {
                public io.delta.kernel.Table forPath(Engine engine, String path) {
                    return this;
                }

                @Override
                public String getPath(Engine engine) {
                    return null;
                }

                @Override
                public SnapshotImpl getLatestSnapshot(Engine engine) {
                    throw new RuntimeException("Failed to get latest snapshot");
                }

                @Override
                public Snapshot getSnapshotAsOfVersion(Engine engine, long versionId) throws TableNotFoundException {
                    return null;
                }

                @Override
                public Snapshot getSnapshotAsOfTimestamp(Engine engine, long millisSinceEpochUTC)
                        throws TableNotFoundException {
                    return null;
                }

                @Override
                public TransactionBuilder createTransactionBuilder(Engine engine, String engineInfo, Operation operation) {
                    return null;
                }

                @Override
                public void checkpoint(Engine engine, long version)
                        throws TableNotFoundException, CheckpointAlreadyExistsException, IOException {
                }

                @Override
                public void checksum(Engine engine, long version) throws TableNotFoundException, IOException {
                }
            };

            new MockUp<TableImpl>() {
                @Mock
                public io.delta.kernel.Table forPath(Engine engine, String path) {
                    return table;
                }
            };
            metastore.getLatestSnapshot("db1", "table1");
        });
        assertThat(exception.getMessage(), containsString("Failed to get latest snapshot"));
    }

    @Test
    public void testTableExists() {
        CachingDeltaLakeMetastore cachingDeltaLakeMetastore =
                CachingDeltaLakeMetastore.createCatalogLevelInstance(metastore, executor, expireAfterWriteSec,
                        refreshAfterWriteSec, 100);

        Assertions.assertTrue(cachingDeltaLakeMetastore.tableExists("db1", "table1"));
    }

    @Test
    public void testRefreshTable() {
        new Expectations(metastore) {
            {
                metastore.getLatestSnapshot(anyString, "notExistTbl");
                minTimes = 0;
                Throwable targetException = new NoSuchObjectException("no such obj");
                Throwable e = new InvocationTargetException(targetException);
                result = new StarRocksConnectorException("table not exist", e);
            }
        };
        CachingDeltaLakeMetastore cachingDeltaLakeMetastore = new CachingDeltaLakeMetastore(
                metastore, executor, expireAfterWriteSec, refreshAfterWriteSec, 1000);
        try {
            cachingDeltaLakeMetastore.refreshTable("db1", "notExistTbl", true);
            Assertions.fail();
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof StarRocksConnectorException);
            Assertions.assertTrue(e.getMessage().contains("invalidated cache"));
            Assertions.assertNotNull(e.getCause());
            Assertions.assertTrue(LogUtil.getUnwoundExceptionMessage(e).contains("no such obj"));
        }

        new MockUp<DeltaLakeMetastore>() {
            @mockit.Mock
            public DeltaLakeSnapshot getLatestSnapshot(String dbName, String tableName) {
                return new DeltaLakeSnapshot("db1", "table1", null, null,
                        new MetastoreTable("db1", "table1", "s3://bucket/path/to/table",
                                123));
            }
        };

        new MockUp<DeltaUtils>() {
            @mockit.Mock
            public DeltaLakeTable convertDeltaSnapshotToSRTable(String catalog, DeltaLakeSnapshot snapshot) {
                return new DeltaLakeTable(1, "delta0", "db1", "tbl1",
                        Lists.newArrayList(), Lists.newArrayList("ts"), null, null,
                        new MetastoreTable("db1", "table1", "s3://bucket/path/to/table",
                                123));
            }
        };

        try {
            cachingDeltaLakeMetastore.refreshTable("db1", "tbl1", true);
        } catch (Exception e) {
            Assertions.fail();
        }
    }

    @Test
    public void testInvalidateAll() {
        new MockUp<CachingDeltaLakeMetastore>() {
            @mockit.Mock
            public DeltaLakeSnapshot getCachedSnapshot(DatabaseTableName databaseTableName) {
                return new DeltaLakeSnapshot("db1", "table1", null, null,
                        new MetastoreTable("db1", "table1", "s3://bucket/path/to/table",
                                123));
            }
        };

        new MockUp<DeltaUtils>() {
            @mockit.Mock
            public DeltaLakeTable convertDeltaSnapshotToSRTable(String catalog, DeltaLakeSnapshot snapshot) {
                return new DeltaLakeTable(1, "delta0", "db1", "table1",
                        Lists.newArrayList(), Lists.newArrayList("ts"), null, null,
                        new MetastoreTable("db1", "table1", "s3://bucket/path/to/table",
                                123));
            }
        };

        CachingDeltaLakeMetastore cachingDeltaLakeMetastore =
                CachingDeltaLakeMetastore.createCatalogLevelInstance(metastore, executor, expireAfterWriteSec,
                        refreshAfterWriteSec, 100);

        // First access to populate cache
        cachingDeltaLakeMetastore.getTable("db1", "table1");
        Assertions.assertFalse(cachingDeltaLakeMetastore.estimateCount().isEmpty());

        // Invalidate all
        cachingDeltaLakeMetastore.invalidateAll();

        // After invalidate all, caches should be cleared
        Map<String, Long> count = cachingDeltaLakeMetastore.estimateCount();
        Assertions.assertTrue(count.containsKey("tableCache"));
        Assertions.assertEquals(0L, count.get("tableCache"));
    }

    @Test
    public void testInvalidateTable() {
        new MockUp<CachingDeltaLakeMetastore>() {
            @mockit.Mock
            public DeltaLakeSnapshot getCachedSnapshot(DatabaseTableName databaseTableName) {
                return new DeltaLakeSnapshot("db1", "table1", null, null,
                        new MetastoreTable("db1", "table1", "s3://bucket/path/to/table",
                                123));
            }
        };

        new MockUp<DeltaUtils>() {
            @mockit.Mock
            public DeltaLakeTable convertDeltaSnapshotToSRTable(String catalog, DeltaLakeSnapshot snapshot) {
                return new DeltaLakeTable(1, "delta0", "db1", "table1",
                        Lists.newArrayList(), Lists.newArrayList("ts"), null, null,
                        new MetastoreTable("db1", "table1", "s3://bucket/path/to/table",
                                123));
            }
        };

        CachingDeltaLakeMetastore cachingDeltaLakeMetastore =
                CachingDeltaLakeMetastore.createCatalogLevelInstance(metastore, executor, expireAfterWriteSec,
                        refreshAfterWriteSec, 100);

        // Access table to populate cache
        Table table = cachingDeltaLakeMetastore.getTable("db1", "table1");
        Assertions.assertNotNull(table);

        // Invalidate specific table
        cachingDeltaLakeMetastore.invalidateTable("db1", "table1");

        Map<String, Long> count = cachingDeltaLakeMetastore.estimateCount();
        Assertions.assertTrue(count.containsKey("tableCache"));
        Assertions.assertEquals(0L, count.get("tableCache"));
    }

    @Test
    public void testGetCachedSnapshot() {
        new MockUp<ConnectContext>() {
            @mockit.Mock
            public static ConnectContext get() {
                ConnectContext context = new ConnectContext();
                context.setCommand(MysqlCommand.COM_QUERY);
                return context;
            }
        };

        DeltaLakeSnapshot snapshot = new DeltaLakeSnapshot("db1", "table1", null, null,
                new MetastoreTable("db1", "table1", "s3://bucket/path/to/table", 123));

        new MockUp<CachingDeltaLakeMetastore>() {
            @mockit.Mock
            public DeltaLakeSnapshot getCachedSnapshot(DatabaseTableName databaseTableName) {
                return snapshot;
            }
        };

        CachingDeltaLakeMetastore cachingDeltaLakeMetastore =
                CachingDeltaLakeMetastore.createCatalogLevelInstance(metastore, executor, expireAfterWriteSec,
                        refreshAfterWriteSec, 100);

        DeltaLakeSnapshot result = cachingDeltaLakeMetastore.getCachedSnapshot(DatabaseTableName.of("db1", "table1"));
        Assertions.assertEquals(snapshot, result);
    }

    @Test
    public void testRefreshTableUsesSnapshotCache() {
        DeltaLakeSnapshot snapshot = new DeltaLakeSnapshot("db1", "table1", null, null,
                new MetastoreTable("db1", "table1", "s3://bucket/path/to/table", 123));

        new MockUp<DeltaLakeMetastore>() {
            @mockit.Mock
            public DeltaLakeSnapshot getLatestSnapshot(String dbName, String tableName) {
                return snapshot;
            }
        };

        CachingDeltaLakeMetastore cachingDeltaLakeMetastore =
                new CachingDeltaLakeMetastore(metastore, executor, expireAfterWriteSec, refreshAfterWriteSec, 1000);

        // This should not throw exception and should use snapshot cache
        try {
            cachingDeltaLakeMetastore.refreshTable("db1", "table1", true);
            // If we reach here, refresh succeeded
            Assertions.assertTrue(true);
        } catch (Exception e) {
            Assertions.fail("Refresh table should succeed");
        }
    }

    @Test
    public void testCacheMemoryUsage() {
        new MockUp<CachingDeltaLakeMetastore>() {
            @mockit.Mock
            public DeltaLakeSnapshot getCachedSnapshot(DatabaseTableName databaseTableName) {
                return new DeltaLakeSnapshot("db1", "table1", null, null,
                        new MetastoreTable("db1", "table1", "s3://bucket/path/to/table",
                                123));
            }
        };

        new MockUp<DeltaUtils>() {
            @mockit.Mock
            public DeltaLakeTable convertDeltaSnapshotToSRTable(String catalog, DeltaLakeSnapshot snapshot) {
                return new DeltaLakeTable(1, "delta0", "db1", "table1",
                        Lists.newArrayList(), Lists.newArrayList("ts"), null, null,
                        new MetastoreTable("db1", "table1", "s3://bucket/path/to/table",
                                123));
            }
        };

        CachingDeltaLakeMetastore cachingDeltaLakeMetastore =
                CachingDeltaLakeMetastore.createCatalogLevelInstance(metastore, executor, expireAfterWriteSec,
                        refreshAfterWriteSec, 100);

        cachingDeltaLakeMetastore.getDb("db1");
        cachingDeltaLakeMetastore.getTable("db1", "table1");

        Assertions.assertTrue(cachingDeltaLakeMetastore.estimateSize() > 0);
        Assertions.assertFalse(cachingDeltaLakeMetastore.estimateCount().isEmpty());
        Assertions.assertTrue(cachingDeltaLakeMetastore.estimateCount().containsKey("databaseCache"));
        Assertions.assertTrue(cachingDeltaLakeMetastore.estimateCount().containsKey("tableCache"));
    }

    @Test
    public void testInvalidateTableUsesSnapshotCache() {
        DeltaLakeSnapshot snapshot = new DeltaLakeSnapshot("db1", "table1", null, null,
                new MetastoreTable("db1", "table1", "s3://bucket/path/to/table", 123));

        new MockUp<DeltaLakeMetastore>() {
            @mockit.Mock
            public DeltaLakeSnapshot getLatestSnapshot(String dbName, String tableName) {
                return snapshot;
            }
        };

        CachingDeltaLakeMetastore cachingDeltaLakeMetastore =
                new CachingDeltaLakeMetastore(metastore, executor, expireAfterWriteSec, refreshAfterWriteSec, 1000);

        // Refresh table to populate snapshot cache
        cachingDeltaLakeMetastore.refreshTable("db1", "table1", true);

        Map<String, Long> count = cachingDeltaLakeMetastore.estimateCount();
        Assertions.assertTrue(count.containsKey("tableCache"));
        Assertions.assertEquals(1L, count.get("tableCache"));

        // Now invalidate the table
        cachingDeltaLakeMetastore.invalidateTable("db1", "table1");

        count = cachingDeltaLakeMetastore.estimateCount();
        Assertions.assertTrue(count.containsKey("tableCache"));
        Assertions.assertEquals(0L, count.get("tableCache"));
    }
}
