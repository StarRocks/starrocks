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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableMap;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.connector.ConnectorContext;
import com.starrocks.connector.ConnectorFactory;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.DatabaseTableName;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.MetastoreType;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.metastore.MetastoreTable;
import io.delta.kernel.defaults.engine.DefaultEngine;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.FileTime;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static com.starrocks.connector.delta.DeltaLakeCatalogProperties.DELTA_LAKE_CATALOG_WAREHOUSE;
import static com.starrocks.connector.delta.DeltaLakeCatalogProperties.ENABLE_CACHE_LIST_NAMES;
import static com.starrocks.connector.delta.DeltaLakeCatalogProperties.ENABLE_DELTA_LAKE_TABLE_CACHE;

public class FileBasedDeltaLakeMetastoreTest {
    @TempDir
    public Path root;

    private Path warehouse;
    private FileBasedDeltaLakeMetastore.FileSystemMetastore metastore;

    /**
     * Layout:
     * <pre>
     *   root/secret/_delta_log/                       a table outside the warehouse
     *   root/warehouse/sales/orders/_delta_log/0.json table with a first commit
     *   root/warehouse/sales/customers/_delta_log/    table whose first commit was cleaned up
     *   root/warehouse/sales/raw_parquet/part-0       not a Delta table
     *   root/warehouse/sales/nested/inner/_delta_log/ nested table, not discovered
     *   root/warehouse/sales/_staging/_delta_log/     hidden
     *   root/warehouse/empty_db/                      empty database
     *   root/warehouse/root_table/_delta_log/         a table at the root is not a database
     *   root/warehouse/_temporary/, .hidden/          hidden
     *   root/warehouse/readme.txt                     file
     * </pre>
     */
    @BeforeEach
    public void setUp() throws Exception {
        warehouse = Files.createDirectories(root.resolve("warehouse"));
        Files.createDirectories(root.resolve("secret/_delta_log"));
        writeDeltaTable(warehouse.resolve("sales/orders"));
        Files.createDirectories(warehouse.resolve("sales/customers/_delta_log"));
        Files.createDirectories(warehouse.resolve("sales/raw_parquet"));
        Files.writeString(warehouse.resolve("sales/raw_parquet/part-0.parquet"), "");
        Files.createDirectories(warehouse.resolve("sales/nested/inner/_delta_log"));
        Files.createDirectories(warehouse.resolve("sales/_staging/_delta_log"));
        Files.createDirectories(warehouse.resolve("empty_db"));
        Files.createDirectories(warehouse.resolve("root_table/_delta_log"));
        Files.createDirectories(warehouse.resolve("_temporary"));
        Files.createDirectories(warehouse.resolve(".hidden"));
        Files.writeString(warehouse.resolve("readme.txt"), "");
        metastore = newMetastore(warehouse);
    }

    private static FileBasedDeltaLakeMetastore.FileSystemMetastore newMetastore(Path warehouse) {
        return new FileBasedDeltaLakeMetastore.FileSystemMetastore(
                FileBasedDeltaLakeMetastore.parseWarehouse(warehouse.toUri().toString()), new Configuration());
    }

    private static void writeDeltaTable(Path tableDir) throws IOException {
        writeDeltaTable(tableDir, "test", 0L);
    }

    private static void writeDeltaTable(Path tableDir, String tableId, Long createdTime) throws IOException {
        Path log = Files.createDirectories(tableDir.resolve("_delta_log"));
        String schema = "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\","
                + "\"nullable\":true,\"metadata\":{}}]}";
        String contents = "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n"
                + "{\"metaData\":{" + (tableId == null ? "" : "\"id\":\"" + tableId + "\",")
                + "\"format\":{\"provider\":\"parquet\",\"options\":{}},"
                + "\"schemaString\":" + new ObjectMapper().writeValueAsString(schema)
                + ",\"partitionColumns\":[],\"configuration\":{}"
                + (createdTime == null ? "" : ",\"createdTime\":" + createdTime) + "}}\n";
        Files.writeString(log.resolve("00000000000000000000.json"), contents);
    }

    private static Path toLocalPath(String location) {
        return Paths.get(URI.create(location));
    }

    @Test
    public void testListDatabases() {
        Assertions.assertEquals(new HashSet<>(Arrays.asList("sales", "empty_db")),
                new HashSet<>(metastore.getAllDatabaseNames()));
    }

    @Test
    public void testListTablesIsNotRecursive() {
        Assertions.assertEquals(new HashSet<>(Arrays.asList("orders", "customers")),
                new HashSet<>(metastore.getAllTableNames("sales")));
        Assertions.assertTrue(metastore.getAllTableNames("empty_db").isEmpty());
        Assertions.assertTrue(metastore.getAllTableNames("missing").isEmpty());
        Assertions.assertTrue(metastore.getAllTableNames("root_table").isEmpty());
        Assertions.assertTrue(metastore.getAllTableNames("_temporary").isEmpty());
    }

    @Test
    public void testGetDbMatchesListedDatabases() {
        Database sales = metastore.getDb("sales");
        Assertions.assertNotNull(sales);
        Assertions.assertEquals("sales", sales.getFullName());
        Assertions.assertEquals(warehouse.resolve("sales"), toLocalPath(sales.getLocation()));
        Assertions.assertNotNull(metastore.getDb("empty_db"));

        for (String notADatabase : Arrays.asList("root_table", "_temporary", ".hidden", "readme.txt", "missing")) {
            StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> metastore.getDb(notADatabase), notADatabase);
            Assertions.assertTrue(e.getMessage().contains("does not exist"), e.getMessage());
        }
        for (String db : metastore.getAllDatabaseNames()) {
            Assertions.assertNotNull(metastore.getDb(db), db);
        }
    }

    @Test
    public void testGetMetastoreTable() {
        MetastoreTable orders = metastore.getMetastoreTable("sales", "orders");
        Assertions.assertEquals("sales", orders.getDbName());
        Assertions.assertEquals("orders", orders.getTableName());
        Assertions.assertEquals(warehouse.resolve("sales/orders"), toLocalPath(orders.getTableLocation()));

        MetastoreTable customers = metastore.getMetastoreTable("sales", "customers");
        Assertions.assertEquals(warehouse.resolve("sales/customers"), toLocalPath(customers.getTableLocation()));

        Assertions.assertTrue(metastore.tableExists("sales", "orders"));
        Assertions.assertTrue(metastore.tableExists("sales", "customers"));
    }

    @Test
    public void testNonTablesAreReportedAsMissing() {
        for (String notATable : Arrays.asList("raw_parquet", "nested", "missing", "_staging")) {
            Assertions.assertFalse(metastore.tableExists("sales", notATable), notATable);
            Assertions.assertThrows(DeltaLakeTableNotFoundException.class,
                    () -> metastore.getMetastoreTable("sales", notATable), notATable);
        }
    }

    @Test
    public void testNamesCannotEscapeTheWarehouse() {
        // root/secret is a real Delta table outside the warehouse, so a successful escape would be visible.
        List<String> badNames = Arrays.asList("..", ".", "../secret", "../../secret", "sales/orders",
                "s3://other-bucket/tbl", "file:///", "/tmp", "", "_delta_log", ".hidden", "a\\b", "c:d", null);
        for (String bad : badNames) {
            Assertions.assertFalse(metastore.tableExists("sales", bad), "table " + bad);
            Assertions.assertFalse(metastore.tableExists(bad, "secret"), "db " + bad);
            Assertions.assertThrows(DeltaLakeTableNotFoundException.class,
                    () -> metastore.getMetastoreTable("sales", bad), "table " + bad);
            Assertions.assertThrows(DeltaLakeTableNotFoundException.class,
                    () -> metastore.getMetastoreTable(bad, "secret"), "db " + bad);
            Assertions.assertThrows(StarRocksConnectorException.class, () -> metastore.getDb(bad), "db " + bad);
            Assertions.assertTrue(metastore.getAllTableNames(bad).isEmpty(), "db " + bad);
        }
    }

    @Test
    public void testMissingWarehouse() {
        FileBasedDeltaLakeMetastore.FileSystemMetastore missing = newMetastore(root.resolve("missing"));
        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                missing::getAllDatabaseNames);
        Assertions.assertTrue(e.getMessage().contains("does not exist"), e.getMessage());
        Assertions.assertThrows(StarRocksConnectorException.class, () -> missing.getDb("sales"));
        Assertions.assertTrue(missing.getAllTableNames("sales").isEmpty());
        Assertions.assertFalse(missing.tableExists("sales", "orders"));
    }

    @Test
    public void testParseWarehouse() {
        Assertions.assertEquals("s3://bucket/warehouse",
                FileBasedDeltaLakeMetastore.parseWarehouse("s3://bucket/warehouse/").toString());
        Assertions.assertEquals("s3://bucket/warehouse",
                FileBasedDeltaLakeMetastore.parseWarehouse("  s3://bucket/warehouse  ").toString());
        for (String bad : Arrays.asList(null, "", "   ", "relative/path", "/absolute/path")) {
            StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> FileBasedDeltaLakeMetastore.parseWarehouse(bad), String.valueOf(bad));
            Assertions.assertTrue(e.getMessage().contains(DELTA_LAKE_CATALOG_WAREHOUSE), e.getMessage());
        }
    }

    @Test
    public void testResolvePathsUnderBucketRoot() {
        // Path resolution only, no file system access.
        for (String bucketRoot : Arrays.asList("s3://bucket", "s3://bucket/")) {
            FileBasedDeltaLakeMetastore.FileSystemMetastore bucketMetastore =
                    new FileBasedDeltaLakeMetastore.FileSystemMetastore(
                            FileBasedDeltaLakeMetastore.parseWarehouse(bucketRoot), new Configuration());
            Assertions.assertEquals("s3://bucket/sales",
                    bucketMetastore.resolveDatabasePath("sales").toString(), bucketRoot);
            Assertions.assertEquals("s3://bucket/sales/orders",
                    bucketMetastore.resolveTablePath("sales", "orders").toString(), bucketRoot);
            Assertions.assertNull(bucketMetastore.resolveTablePath("..", "orders"), bucketRoot);
        }
    }

    @Test
    public void testReadTableSchema() {
        FileBasedDeltaLakeMetastore deltaMetastore = new FileBasedDeltaLakeMetastore("delta0",
                warehouse.toUri().toString(), new Configuration(), new DeltaLakeCatalogProperties(new HashMap<>()));
        try {
            DeltaLakeTable table = deltaMetastore.getTable("sales", "orders");
            Assertions.assertEquals("delta0", table.getCatalogName());
            Assertions.assertEquals("sales", table.getCatalogDBName());
            Assertions.assertEquals("orders", table.getCatalogTableName());
            Assertions.assertNotNull(table.getColumn("id"));
            Assertions.assertTrue(table.isUnPartitioned());
        } finally {
            deltaMetastore.invalidateAll();
        }
    }

    @Test
    public void testTableIdentitySurvivesLogCleanupAndWrites() throws IOException {
        FileBasedDeltaLakeMetastore storage = new FileBasedDeltaLakeMetastore("delta0",
                warehouse.toUri().toString(), new Configuration(), new DeltaLakeCatalogProperties(new HashMap<>()));
        CachingDeltaLakeMetastore cache = CachingDeltaLakeMetastore.createCatalogLevelInstance(
                storage, Runnable::run, 3600, -1, 100);
        try {
            for (boolean hasCreatedTime : new boolean[] {true, false}) {
                String tableName = hasCreatedTime ? "with_time" : "without_time";
                Path tableDir = warehouse.resolve("sales").resolve(tableName);
                writeDeltaTable(tableDir, "stable-table-id", hasCreatedTime ? 123456000L : null);
                DeltaLakeTable original = (DeltaLakeTable) cache.getTable("sales", tableName);
                String uuid = original.getUUID();
                Assertions.assertEquals(hasCreatedTime ? 123456L : 0L, original.getCreateTime());

                Path log = tableDir.resolve("_delta_log");
                Files.writeString(log.resolve("00000000000000000001.json"),
                        "{\"commitInfo\":{\"timestamp\":1700000000000}}\n");
                DefaultEngine engine = DefaultEngine.create(new Configuration());
                io.delta.kernel.Table.forPath(engine, tableDir.toUri().toString()).checkpoint(engine, 1);
                Files.delete(log.resolve("00000000000000000000.json"));
                Files.setLastModifiedTime(log, FileTime.fromMillis(1700000000000L));
                cache.refreshTable("sales", tableName, true);
                DeltaLakeTable afterCleanup = (DeltaLakeTable) cache.getTable("sales", tableName);
                Assertions.assertEquals(uuid, afterCleanup.getUUID());

                Files.writeString(log.resolve("00000000000000000002.json"),
                        "{\"commitInfo\":{\"timestamp\":1700000002000}}\n");
                Files.setLastModifiedTime(log, FileTime.fromMillis(1700000002000L));
                cache.refreshTable("sales", tableName, true);
                DeltaLakeTable afterWrite = (DeltaLakeTable) cache.getTable("sales", tableName);
                Assertions.assertEquals(2L, afterWrite.getDeltaSnapshot().getVersion());
                Assertions.assertEquals(uuid, afterWrite.getUUID());
                Assertions.assertEquals(original.getCreateTime(), afterWrite.getCreateTime());
                afterWrite.clearMetadata();
                Assertions.assertEquals(uuid, afterWrite.getUUID());
            }
        } finally {
            cache.invalidateAll();
        }
    }

    @Test
    public void testRecreatedTableHasDifferentIdentityWithoutCreationTime() throws IOException {
        Path tableDir = warehouse.resolve("sales/orders");
        writeDeltaTable(tableDir, "original-table-id", null);
        FileBasedDeltaLakeMetastore storage = new FileBasedDeltaLakeMetastore("delta0",
                warehouse.toUri().toString(), new Configuration(), new DeltaLakeCatalogProperties(new HashMap<>()));
        try {
            DeltaLakeTable original = storage.getTable("sales", "orders");
            writeDeltaTable(tableDir, "replacement-table-id", null);
            storage.invalidateAll();
            DeltaLakeTable replacement = storage.getTable("sales", "orders");
            Assertions.assertEquals(original.getCreateTime(), replacement.getCreateTime());
            Assertions.assertNotEquals(original.getUUID(), replacement.getUUID());
        } finally {
            storage.invalidateAll();
        }
    }

    @Test
    public void testMissingDeltaIdIsRejectedOnRead() throws IOException {
        // Delta Kernel rejects a metaData action without the required id while parsing the log, so getUUID()
        // never sees a null id; getLatestSnapshot still falls back to the location defensively.
        writeDeltaTable(warehouse.resolve("sales/no_id"), null, null);
        FileBasedDeltaLakeMetastore storage = new FileBasedDeltaLakeMetastore("delta0",
                warehouse.toUri().toString(), new Configuration(), new DeltaLakeCatalogProperties(new HashMap<>()));
        try {
            StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> storage.getTable("sales", "no_id"));
            Assertions.assertTrue(e.getMessage().contains("delta0.sales.no_id"), e.getMessage());
        } finally {
            storage.invalidateAll();
        }
    }

    @Test
    public void testCreateMetastoreFromCatalogProperties() {
        for (boolean enableCache : new boolean[] {false, true}) {
            Map<String, String> properties = ImmutableMap.of(
                    "hive.metastore.type", "filesystem",
                    DELTA_LAKE_CATALOG_WAREHOUSE, warehouse.toUri().toString(),
                    ENABLE_DELTA_LAKE_TABLE_CACHE, Boolean.toString(enableCache));
            DeltaLakeInternalMgr manager = new DeltaLakeInternalMgr("delta0", properties, new HdfsEnvironment());
            try {
                Assertions.assertEquals(MetastoreType.FILESYSTEM, manager.getMetastoreType());
                IDeltaLakeMetastore catalogMetastore = manager.createDeltaLakeMetastore();
                if (enableCache) {
                    Assertions.assertTrue(catalogMetastore instanceof CachingDeltaLakeMetastore);
                } else {
                    Assertions.assertTrue(catalogMetastore instanceof FileBasedDeltaLakeMetastore);
                }
                Assertions.assertEquals(new HashSet<>(Arrays.asList("sales", "empty_db")),
                        new HashSet<>(catalogMetastore.getAllDatabaseNames()));
                Assertions.assertEquals(new HashSet<>(Arrays.asList("orders", "customers")),
                        new HashSet<>(catalogMetastore.getAllTableNames("sales")));
                Assertions.assertTrue(catalogMetastore.tableExists("sales", "orders"));
            } finally {
                manager.shutdown();
            }
        }
    }

    @Test
    public void testWarehouseIsRequired() {
        HdfsEnvironment hdfsEnvironment = new HdfsEnvironment();
        Map<String, String> noWarehouse = ImmutableMap.of("hive.metastore.type", "filesystem");
        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> new DeltaLakeInternalMgr("delta0", noWarehouse, hdfsEnvironment));
        Assertions.assertTrue(e.getMessage().contains(DELTA_LAKE_CATALOG_WAREHOUSE), e.getMessage());

        Map<String, String> noScheme = ImmutableMap.of("hive.metastore.type", "FileSystem",
                DELTA_LAKE_CATALOG_WAREHOUSE, "no/scheme");
        e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> new DeltaLakeInternalMgr("delta0", noScheme, hdfsEnvironment));
        Assertions.assertTrue(e.getMessage().contains("scheme"), e.getMessage());
    }

    @Test
    public void testDeltaLakeConnectorWithFileSystemMetastore() {
        Map<String, String> properties = ImmutableMap.of("type", "deltalake",
                "hive.metastore.type", "filesystem",
                DELTA_LAKE_CATALOG_WAREHOUSE, warehouse.toUri().toString());
        DeltaLakeConnector connector = new DeltaLakeConnector(new ConnectorContext("delta_fs", "deltalake",
                properties));
        try {
            ConnectorMetadata metadata = connector.getMetadata();
            Assertions.assertTrue(metadata instanceof DeltaLakeMetadata);
            DeltaLakeMetadata deltaLakeMetadata = (DeltaLakeMetadata) metadata;
            Assertions.assertEquals(MetastoreType.FILESYSTEM, deltaLakeMetadata.getMetastoreType());
            Assertions.assertEquals(new HashSet<>(Arrays.asList("sales", "empty_db")),
                    new HashSet<>(deltaLakeMetadata.listDbNames(null)));
            Assertions.assertEquals(new HashSet<>(Arrays.asList("orders", "customers")),
                    new HashSet<>(deltaLakeMetadata.listTableNames(null, "sales")));
            Assertions.assertNotNull(deltaLakeMetadata.getDb(null, "sales"));
            // Goes through the Guava loading caches, which must see a connector error rather than a null value.
            StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> deltaLakeMetadata.getDb(null, "missing"));
            Assertions.assertTrue(e.getMessage().contains("does not exist"), e.getMessage());
        } finally {
            connector.shutdown();
        }
    }

    @Test
    public void testRefreshDropsDeletedTableFromCache() throws IOException {
        FileBasedDeltaLakeMetastore fileBasedMetastore = new FileBasedDeltaLakeMetastore("delta0",
                warehouse.toUri().toString(), new Configuration(), new DeltaLakeCatalogProperties(new HashMap<>()));
        CachingDeltaLakeMetastore cachingMetastore = CachingDeltaLakeMetastore.createCatalogLevelInstance(
                fileBasedMetastore, Runnable::run, 3600, 60, 100, true);
        DatabaseTableName orders = DatabaseTableName.of("sales", "orders");
        Assertions.assertNotNull(cachingMetastore.getTable("sales", "orders"));
        Assertions.assertTrue(cachingMetastore.isTablePresent(orders));
        Assertions.assertTrue(cachingMetastore.getAllTableNames("sales").contains("orders"));

        deleteDirectory(warehouse.resolve("sales/orders"));
        // Dropping the deleted table is the refresh, so it succeeds and the caller goes on to refresh other FEs.
        cachingMetastore.refreshTable("sales", "orders", true);
        Assertions.assertFalse(cachingMetastore.isTablePresent(orders));
        Assertions.assertFalse(cachingMetastore.getAllTableNames("sales").contains("orders"));
    }

    private static void deleteDirectory(Path dir) throws IOException {
        try (Stream<Path> files = Files.walk(dir)) {
            files.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
        }
    }

    /**
     * Each connector stands for one FE: its catalog-level cache is what that FE keeps between statements.
     */
    private DeltaLakeConnector newFileSystemConnector(String catalogName) {
        return new DeltaLakeConnector(new ConnectorContext(catalogName, "deltalake", ImmutableMap.of(
                "type", "deltalake", "hive.metastore.type", "filesystem",
                DELTA_LAKE_CATALOG_WAREHOUSE, warehouse.toUri().toString())));
    }

    @Test
    public void testRefreshByNameDropsDeletedTableOnEveryFe() throws IOException {
        DeltaLakeConnector withSnapshot = newFileSystemConnector("fe_snapshot");
        DeltaLakeConnector withNameList = newFileSystemConnector("fe_names");
        DeltaLakeConnector withNothing = newFileSystemConnector("fe_cold");
        try {
            Assertions.assertTrue(withSnapshot.getMetadata().supportsRefreshTableByName());
            Assertions.assertNotNull(withSnapshot.getMetadata().getTable(null, "sales", "orders"));
            Assertions.assertTrue(withNameList.getMetadata().listTableNames(null, "sales").contains("orders"));

            // A table that still exists is left to the usual refresh, and stays cached.
            Assertions.assertFalse(withSnapshot.getMetadata().refreshTableByName("sales", "orders"));
            Assertions.assertNotNull(withSnapshot.getMetadata().getTable(null, "sales", "orders"));

            deleteDirectory(warehouse.resolve("sales/orders"));
            // Until refreshed, both FEs keep serving what they cached.
            Assertions.assertNotNull(withSnapshot.getMetadata().getTable(null, "sales", "orders"));
            Assertions.assertTrue(withNameList.getMetadata().listTableNames(null, "sales").contains("orders"));

            // The initiator with a stale snapshot, the receiver with only a stale name list, and an FE that cached
            // nothing all complete the refresh instead of failing to resolve the table.
            Assertions.assertTrue(withSnapshot.getMetadata().refreshTableByName("sales", "orders"));
            Assertions.assertTrue(withNameList.getMetadata().refreshTableByName("sales", "orders"));
            Assertions.assertTrue(withNothing.getMetadata().refreshTableByName("sales", "orders"));

            Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> withSnapshot.getMetadata().getTable(null, "sales", "orders"));
            Assertions.assertFalse(withNameList.getMetadata().listTableNames(null, "sales").contains("orders"));
            Assertions.assertTrue(withNameList.getMetadata().listTableNames(null, "sales").contains("customers"));
        } finally {
            withSnapshot.shutdown();
            withNameList.shutdown();
            withNothing.shutdown();
        }
    }

    @Test
    public void testRefreshByNameReportsStorageErrors() {
        Configuration conf = countingConfiguration(false);
        CountingFileSystem.failStatus = true;
        try {
            CachingDeltaLakeMetastore cache = CachingDeltaLakeMetastore.createCatalogLevelInstance(
                    new FileBasedDeltaLakeMetastore("delta0", countingWarehouse(), conf,
                            new DeltaLakeCatalogProperties(new HashMap<>())), Runnable::run, 3600, 60, 100, true);
            // An unreadable table is not a deleted table: the error surfaces and nothing is dropped.
            StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> cache.refreshDeletedTable("sales", "orders"));
            Assertions.assertTrue(e.getMessage().contains("injected"), e.getMessage());
        } finally {
            CountingFileSystem.failStatus = false;
        }
    }

    @Test
    public void testOtherMetastoresDoNotRefreshByName() {
        IDeltaLakeMetastore hms = Mockito.mock(IDeltaLakeMetastore.class);
        CachingDeltaLakeMetastore cache = CachingDeltaLakeMetastore.createCatalogLevelInstance(
                hms, Runnable::run, 3600, 60, 100);
        Assertions.assertFalse(cache.refreshDeletedTable("sales", "orders"));
        Mockito.verify(hms, Mockito.never()).tableExists(Mockito.anyString(), Mockito.anyString());
    }

    @Test
    public void testTableShapedDirectoryIsNotADatabaseOnLookup() throws IOException {
        // root_table is itself a Delta table, so its child is not a table, even though it has a Delta log.
        writeDeltaTable(warehouse.resolve("root_table/t2"));
        writeDeltaTable(warehouse.resolve("sales/t2"));
        Assertions.assertFalse(metastore.tableExists("root_table", "t2"));
        Assertions.assertThrows(DeltaLakeTableNotFoundException.class,
                () -> metastore.getMetastoreTable("root_table", "t2"));
        Assertions.assertTrue(metastore.tableExists("sales", "t2"));
        Assertions.assertNotNull(metastore.getMetastoreTable("sales", "t2"));

        DeltaLakeConnector connector = newFileSystemConnector("delta_fs");
        try {
            // Direct table resolution, as SQL uses without going through getDb.
            Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> connector.getMetadata().getTable(null, "root_table", "t2"));
            Assertions.assertFalse(connector.getMetadata().tableExists(null, "root_table", "t2"));
            Assertions.assertNotNull(connector.getMetadata().getTable(null, "sales", "t2"));
        } finally {
            connector.shutdown();
        }
    }

    /**
     * A local file system under its own scheme that counts the clients created and closed, and can fail lookups.
     */
    public static class CountingFileSystem extends RawLocalFileSystem {
        static final AtomicInteger CREATED = new AtomicInteger();
        static final AtomicInteger CLOSED = new AtomicInteger();
        static volatile boolean failStatus = false;

        public CountingFileSystem() {
            CREATED.incrementAndGet();
        }

        @Override
        public URI getUri() {
            return URI.create("countfs:///");
        }

        @Override
        public String getScheme() {
            return "countfs";
        }

        @Override
        public FileStatus getFileStatus(org.apache.hadoop.fs.Path path) throws IOException {
            if (failStatus) {
                throw new IOException("injected failure");
            }
            return super.getFileStatus(path);
        }

        @Override
        public void close() throws IOException {
            CLOSED.incrementAndGet();
            super.close();
        }
    }

    private static Configuration countingConfiguration(boolean disableCache) {
        Configuration conf = new Configuration();
        conf.set("fs.countfs.impl", CountingFileSystem.class.getName());
        conf.setBoolean("fs.countfs.impl.disable.cache", disableCache);
        return conf;
    }

    private String countingWarehouse() {
        return "countfs://" + warehouse.toUri().getPath();
    }

    @Test
    public void testFileSystemClientsAreClosedOnlyWhenOwned() {
        for (boolean disableCache : new boolean[] {true, false}) {
            FileBasedDeltaLakeMetastore.FileSystemMetastore counting = new FileBasedDeltaLakeMetastore.FileSystemMetastore(
                    FileBasedDeltaLakeMetastore.parseWarehouse(countingWarehouse()), countingConfiguration(disableCache));
            List<Runnable> lookups = List.of(
                    counting::getAllDatabaseNames,
                    () -> counting.getAllTableNames("sales"),
                    () -> counting.getDb("sales"),
                    () -> counting.getMetastoreTable("sales", "orders"),
                    () -> counting.tableExists("sales", "orders"));
            for (boolean fail : new boolean[] {false, true}) {
                CountingFileSystem.CREATED.set(0);
                CountingFileSystem.CLOSED.set(0);
                CountingFileSystem.failStatus = fail;
                try {
                    for (Runnable lookup : lookups) {
                        if (fail) {
                            Assertions.assertThrows(StarRocksConnectorException.class, lookup::run);
                        } else {
                            lookup.run();
                        }
                    }
                } finally {
                    CountingFileSystem.failStatus = false;
                }
                String scenario = "disableCache=" + disableCache + ", fail=" + fail;
                if (disableCache) {
                    // One client per lookup, each closed on success and on failure.
                    Assertions.assertEquals(lookups.size(), CountingFileSystem.CREATED.get(), scenario);
                    Assertions.assertEquals(lookups.size(), CountingFileSystem.CLOSED.get(), scenario);
                } else {
                    // The shared, cached client is reused and left open.
                    Assertions.assertTrue(CountingFileSystem.CREATED.get() <= 1, scenario);
                    Assertions.assertEquals(0, CountingFileSystem.CLOSED.get(), scenario);
                }
            }
        }
    }

    @Test
    public void testInFlightNameLoadCannotResurrectDeletedTable() throws Exception {
        FileBasedDeltaLakeMetastore storage = Mockito.mock(FileBasedDeltaLakeMetastore.class);
        AtomicReference<List<String>> onStorage = new AtomicReference<>(List.of("orders", "t1"));
        AtomicInteger loads = new AtomicInteger();
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Mockito.when(storage.getAllTableNames("sales")).thenAnswer(invocation -> {
            List<String> listed = onStorage.get();
            if (loads.getAndIncrement() == 0) {
                loading.countDown();
                Assertions.assertTrue(release.await(30, TimeUnit.SECONDS));
            }
            return listed;
        });
        ExecutorService readers = Executors.newSingleThreadExecutor();
        try {
            CachingDeltaLakeMetastore cache = CachingDeltaLakeMetastore.createCatalogLevelInstance(
                    storage, Runnable::run, 3600, 60, 100, true);
            // A cold SHOW TABLES has listed t1 but not stored it yet when t1 is deleted and refreshed.
            Future<List<String>> cold = readers.submit(() -> cache.getAllTableNames("sales"));
            Assertions.assertTrue(loading.await(30, TimeUnit.SECONDS));
            onStorage.set(List.of("orders"));
            Assertions.assertTrue(cache.refreshDeletedTable("sales", "t1"));
            release.countDown();

            Assertions.assertEquals(List.of("orders"), cold.get(30, TimeUnit.SECONDS));
            Assertions.assertEquals(List.of("orders"), cache.getAllTableNames("sales"));
            Assertions.assertEquals(2, loads.get());
        } finally {
            release.countDown();
            readers.shutdownNow();
        }
    }

    @Test
    public void testBackgroundNameReloadCannotResurrectDeletedTable() throws Exception {
        FileBasedDeltaLakeMetastore storage = Mockito.mock(FileBasedDeltaLakeMetastore.class);
        AtomicReference<List<String>> onStorage = new AtomicReference<>(List.of("orders", "t1"));
        AtomicInteger loads = new AtomicInteger();
        CountDownLatch reloading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Mockito.when(storage.getAllTableNames("sales")).thenAnswer(invocation -> {
            List<String> listed = onStorage.get();
            if (loads.getAndIncrement() == 1) {
                reloading.countDown();
                Assertions.assertTrue(release.await(30, TimeUnit.SECONDS));
            }
            return listed;
        });
        ExecutorService refresher = Executors.newSingleThreadExecutor();
        try {
            CachingDeltaLakeMetastore cache = CachingDeltaLakeMetastore.createCatalogLevelInstance(
                    storage, refresher, 3600, 1, 100, true);
            Assertions.assertEquals(List.of("orders", "t1"), cache.getAllTableNames("sales"));
            Thread.sleep(1100);
            // Past the refresh interval: the read returns the cached list and reloads it in the background.
            Assertions.assertEquals(List.of("orders", "t1"), cache.getAllTableNames("sales"));
            Assertions.assertTrue(reloading.await(30, TimeUnit.SECONDS));
            onStorage.set(List.of("orders"));
            Assertions.assertTrue(cache.refreshDeletedTable("sales", "t1"));
            release.countDown();
            // The reload has stored its stale result once the single refresh thread runs the next task.
            refresher.submit(() -> { }).get(30, TimeUnit.SECONDS);

            Assertions.assertEquals(List.of("orders"), cache.getAllTableNames("sales"));
            Assertions.assertEquals(3, loads.get());
        } finally {
            release.countDown();
            refresher.shutdownNow();
        }
    }

    @Test
    public void testDatabaseAndTableNamesAreCached() throws IOException {
        FileBasedDeltaLakeMetastore storage = Mockito.spy(new FileBasedDeltaLakeMetastore("delta0",
                warehouse.toUri().toString(), new Configuration(), new DeltaLakeCatalogProperties(new HashMap<>())));
        CachingDeltaLakeMetastore cachingMetastore = CachingDeltaLakeMetastore.createCatalogLevelInstance(
                storage, Runnable::run, 3600, 600, 100, true);
        for (int i = 0; i < 3; i++) {
            Assertions.assertEquals(new HashSet<>(Arrays.asList("sales", "empty_db")),
                    new HashSet<>(cachingMetastore.getAllDatabaseNames()));
            Assertions.assertEquals(new HashSet<>(Arrays.asList("orders", "customers")),
                    new HashSet<>(cachingMetastore.getAllTableNames("sales")));
        }
        Mockito.verify(storage, Mockito.times(1)).getAllDatabaseNames();
        Mockito.verify(storage, Mockito.times(1)).getAllTableNames("sales");

        // A new table is queryable by name at once, because table lookups do not go through the cached list.
        writeDeltaTable(warehouse.resolve("sales/returns"));
        Assertions.assertNotNull(cachingMetastore.getTable("sales", "returns"));
        Assertions.assertFalse(cachingMetastore.getAllTableNames("sales").contains("returns"));

        cachingMetastore.invalidateAll();
        Assertions.assertTrue(cachingMetastore.getAllTableNames("sales").contains("returns"));
        Mockito.verify(storage, Mockito.times(2)).getAllTableNames("sales");
    }

    @Test
    public void testNamesAreNotCachedWhenDisabled() {
        FileBasedDeltaLakeMetastore storage = Mockito.spy(new FileBasedDeltaLakeMetastore("delta0",
                warehouse.toUri().toString(), new Configuration(), new DeltaLakeCatalogProperties(new HashMap<>())));
        CachingDeltaLakeMetastore cachingMetastore = CachingDeltaLakeMetastore.createCatalogLevelInstance(
                storage, Runnable::run, 3600, 600, 100, false);
        cachingMetastore.getAllDatabaseNames();
        cachingMetastore.getAllDatabaseNames();
        cachingMetastore.getAllTableNames("sales");
        cachingMetastore.getAllTableNames("sales");
        Mockito.verify(storage, Mockito.times(2)).getAllDatabaseNames();
        Mockito.verify(storage, Mockito.times(2)).getAllTableNames("sales");
    }

    @Test
    public void testListNamesCacheSetting() {
        Map<String, Boolean> expected = new HashMap<>();
        expected.put(null, true);
        expected.put("true", true);
        expected.put("false", false);
        for (Map.Entry<String, Boolean> entry : expected.entrySet()) {
            Map<String, String> properties = new HashMap<>();
            properties.put("hive.metastore.type", "filesystem");
            properties.put(DELTA_LAKE_CATALOG_WAREHOUSE, warehouse.toUri().toString());
            if (entry.getKey() != null) {
                properties.put(ENABLE_CACHE_LIST_NAMES, entry.getKey());
            }
            DeltaLakeInternalMgr manager = new DeltaLakeInternalMgr("delta0", properties, new HdfsEnvironment());
            try {
                CachingDeltaLakeMetastore catalogMetastore = (CachingDeltaLakeMetastore) manager.createDeltaLakeMetastore();
                Assertions.assertEquals(entry.getValue(), catalogMetastore.isListNamesCacheEnabled(),
                        String.valueOf(entry.getKey()));
            } finally {
                manager.shutdown();
            }
        }

        // The Hive metastore path keeps listing names on every call, as before.
        DeltaLakeInternalMgr hmsManager = new DeltaLakeInternalMgr("delta1", ImmutableMap.of(
                "hive.metastore.type", "hive", "hive.metastore.uris", "thrift://127.0.0.1:9083",
                ENABLE_CACHE_LIST_NAMES, "true"), new HdfsEnvironment());
        try {
            CachingDeltaLakeMetastore catalogMetastore = (CachingDeltaLakeMetastore) hmsManager.createDeltaLakeMetastore();
            Assertions.assertFalse(catalogMetastore.isListNamesCacheEnabled());
        } finally {
            hmsManager.shutdown();
        }
    }

    @Test
    public void testOtherConnectorsRejectFileSystemMetastore() {
        for (String type : Arrays.asList("hive", "hudi")) {
            Map<String, String> properties = ImmutableMap.of("type", type,
                    "hive.metastore.type", "filesystem",
                    DELTA_LAKE_CATALOG_WAREHOUSE, warehouse.toUri().toString());
            ConnectorContext context = new ConnectorContext(type + "0", type, properties);
            StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> ConnectorFactory.createConnector(context, false), type);
            Assertions.assertTrue(e.getMessage().contains("is not supported"), e.getMessage());
        }
    }
}
