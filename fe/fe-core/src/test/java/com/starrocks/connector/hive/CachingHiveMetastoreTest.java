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

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HivePartitionKey;
import com.starrocks.catalog.HiveTable;
import com.starrocks.common.Config;
import com.starrocks.common.util.LogUtil;
import com.starrocks.connector.DatabaseTableName;
import com.starrocks.connector.MetastoreType;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.type.BitmapType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import mockit.Delegate;
import mockit.Expectations;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.InvocationTargetException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.starrocks.connector.hive.RemoteFileInputFormat.ORC;
import static org.apache.hadoop.hive.common.StatsSetupConst.TASK;
import static org.apache.hadoop.hive.common.StatsSetupConst.TOTAL_SIZE;

public class CachingHiveMetastoreTest {
    private HiveMetaClient client;
    private HiveMetastore metastore;
    private ExecutorService executor;
    private long expireAfterWriteSec = 30;
    private long refreshAfterWriteSec = -1;
    private static final String AVRO_SCHEMA_LITERAL = "{\"type\":\"record\",\"name\":\"AvroSchemaTest\","
            + "\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}";
    private static final String AVRO_SCHEMA_LITERAL_UPDATED = "{\"type\":\"record\",\"name\":\"AvroSchemaTest\","
            + "\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"name\",\"type\":\"string\","
            + "\"default\":\"unknown\"}]}";

    @BeforeEach
    public void setUp() throws Exception {
        client = new HiveMetastoreTest.MockedHiveMetaClient();
        metastore = new HiveMetastore(client, "hive_catalog", MetastoreType.HMS);
        executor = Executors.newFixedThreadPool(5);
    }

    @AfterEach
    public void tearDown() {
        executor.shutdown();
    }

    private HiveTable createAvroTable(Map<String, String> serdeProperties) {
        return createAvroTable(serdeProperties, Map.of());
    }

    private HiveTable createAvroTable(Map<String, String> serdeProperties, Map<String, String> tableProperties) {
        Map<String, String> properties = new HashMap<>();
        properties.put(HiveTable.HIVE_TABLE_SERDE_LIB, HiveClassNames.AVRO_SERDE_CLASS);
        properties.put(HiveTable.HIVE_TABLE_INPUT_FORMAT, HiveClassNames.AVRO_INPUT_FORMAT_CLASS);
        properties.put(HiveTable.HIVE_TABLE_COLUMN_NAMES, "id");
        properties.put(HiveTable.HIVE_TABLE_COLUMN_TYPES, "int");
        properties.putAll(tableProperties);
        return new HiveTable.Builder()
                .setId(1)
                .setTableName("avro_tbl")
                .setCatalogName("hive_catalog")
                .setHiveDbName("db1")
                .setHiveTableName("avro_tbl")
                .setTableLocation("file:///tmp/avro_tbl")
                .setFullSchema(Lists.newArrayList(new Column("id", IntegerType.INT)))
                .setDataColumnNames(Lists.newArrayList("id"))
                .setPartitionColumnNames(Lists.newArrayList())
                .setProperties(properties)
                .setSerdeProperties(serdeProperties)
                .setStorageFormat(HiveStorageFormat.AVRO)
                .build();
    }

    @Test
    public void testUncached() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        Assertions.assertSame(metastore, cachingHiveMetastore.uncached());
        Assertions.assertSame(metastore,
                CachingHiveMetastore.createQueryLevelInstance(cachingHiveMetastore, 100).uncached());
    }

    @Test
    public void testGetAllDatabaseNames() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        List<String> databaseNames = cachingHiveMetastore.getAllDatabaseNames();
        Assertions.assertEquals(Lists.newArrayList("db1", "db2"), databaseNames);
        CachingHiveMetastore queryLevelCache = CachingHiveMetastore.createQueryLevelInstance(cachingHiveMetastore, 100);
        Assertions.assertEquals(Lists.newArrayList("db1", "db2"), queryLevelCache.getAllDatabaseNames());
    }

    @Test
    public void testGetAllTableNames() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        List<String> databaseNames = cachingHiveMetastore.getAllTableNames("xxx");
        Assertions.assertEquals(Lists.newArrayList("table1", "table2"), databaseNames);
    }

    @Test
    public void testInvalidateDatabaseDropsEverySpellingOfTheName() {
        IHiveMetastore hms = Mockito.mock(IHiveMetastore.class);
        Mockito.when(hms.getDb(Mockito.anyString())).thenAnswer(invocation -> new Database(1, invocation.getArgument(0)));
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                hms, executor, executor, expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        Database mixedCase = cachingHiveMetastore.getDb("Db");
        Database other = cachingHiveMetastore.getDb("db2");
        Assertions.assertSame(mixedCase, cachingHiveMetastore.getDb("Db"));

        cachingHiveMetastore.invalidateDatabase("db");
        Assertions.assertNotSame(mixedCase, cachingHiveMetastore.getDb("Db"));
        Assertions.assertSame(other, cachingHiveMetastore.getDb("db2"));
    }

    @Test
    public void testGetDb() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor, expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        Database database = cachingHiveMetastore.getDb("db1");
        Assertions.assertEquals("db1", database.getFullName());

        try {
            metastore.getDb("db2");
            Assertions.fail();
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof StarRocksConnectorException);
        }
    }

    @Test
    public void testGetTable() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        com.starrocks.catalog.Table table = cachingHiveMetastore.getTable("db1", "tbl1");
        HiveTable hiveTable = (HiveTable) table;
        Assertions.assertEquals("db1", hiveTable.getCatalogDBName());
        Assertions.assertEquals("tbl1", hiveTable.getCatalogTableName());
        Assertions.assertEquals(Lists.newArrayList("col1"), hiveTable.getPartitionColumnNames());
        Assertions.assertEquals(Lists.newArrayList("col2"), hiveTable.getDataColumnNames());
        Assertions.assertEquals("hdfs://127.0.0.1:10000/hive", hiveTable.getTableLocation());
        Assertions.assertEquals(IntegerType.INT, hiveTable.getPartitionColumns().get(0).getType());
        Assertions.assertEquals(IntegerType.INT, hiveTable.getBaseSchema().get(0).getType());
        Assertions.assertEquals("hive_catalog", hiveTable.getCatalogName());
    }

    @Test
    public void testLoadTableResolveAvroSchemaLiteral() {
        HiveTable table = createAvroTable(Map.of(AvroSchemaResolver.AVRO_SCHEMA_LITERAL, AVRO_SCHEMA_LITERAL));
        new Expectations(metastore) {
            {
                metastore.getTable("db1", "avro_tbl");
                result = table;
            }
        };

        CachingHiveMetastore cachingHiveMetastore =
                new CachingHiveMetastore(metastore, executor, executor, expireAfterWriteSec, refreshAfterWriteSec, 1000,
                        false, Optional.of(new AvroSchemaResolver(new Configuration())));

        HiveTable loadedTable = (HiveTable) cachingHiveMetastore.loadTable(DatabaseTableName.of("db1", "avro_tbl"));
        Assertions.assertEquals(new org.apache.avro.Schema.Parser().parse(AVRO_SCHEMA_LITERAL).toString(),
                loadedTable.getAvroSchemaJson());
    }

    @Test
    public void testLoadTableResolveAvroSchemaLiteralFromTableProperties() {
        HiveTable table = createAvroTable(Map.of(), Map.of(AvroSchemaResolver.AVRO_SCHEMA_LITERAL, AVRO_SCHEMA_LITERAL));
        new Expectations(metastore) {
            {
                metastore.getTable("db1", "avro_tbl");
                result = table;
            }
        };

        CachingHiveMetastore cachingHiveMetastore =
                new CachingHiveMetastore(metastore, executor, executor, expireAfterWriteSec, refreshAfterWriteSec, 1000,
                        false, Optional.of(new AvroSchemaResolver(new Configuration())));

        HiveTable loadedTable = (HiveTable) cachingHiveMetastore.loadTable(DatabaseTableName.of("db1", "avro_tbl"));
        Assertions.assertEquals(new org.apache.avro.Schema.Parser().parse(AVRO_SCHEMA_LITERAL).toString(),
                loadedTable.getAvroSchemaJson());
    }

    @Test
    public void testLoadTableResolveAvroSchemaUrl() throws Exception {
        java.nio.file.Path schemaPath = Files.createTempFile("sr-avro-schema", ".avsc");
        Files.writeString(schemaPath, AVRO_SCHEMA_LITERAL);
        HiveTable table = createAvroTable(Map.of(AvroSchemaResolver.AVRO_SCHEMA_URL, schemaPath.toUri().toString()));
        new Expectations(metastore) {
            {
                metastore.getTable("db1", "avro_tbl");
                result = table;
                minTimes = 0;
            }
        };

        CachingHiveMetastore cachingHiveMetastore =
                new CachingHiveMetastore(metastore, executor, executor, expireAfterWriteSec, refreshAfterWriteSec, 1000,
                        false, Optional.of(new AvroSchemaResolver(new Configuration())));

        HiveTable loadedTable = (HiveTable) cachingHiveMetastore.loadTable(DatabaseTableName.of("db1", "avro_tbl"));
        Assertions.assertEquals(new org.apache.avro.Schema.Parser().parse(AVRO_SCHEMA_LITERAL).toString(),
                loadedTable.getAvroSchemaJson());
    }

    @Test
    public void testLoadTableResolveAvroSchemaUrlFromTableProperties() throws Exception {
        java.nio.file.Path schemaPath = Files.createTempFile("sr-avro-schema-table-properties", ".avsc");
        Files.writeString(schemaPath, AVRO_SCHEMA_LITERAL);
        HiveTable table =
                createAvroTable(Map.of(), Map.of(AvroSchemaResolver.AVRO_SCHEMA_URL, schemaPath.toUri().toString()));
        new Expectations(metastore) {
            {
                metastore.getTable("db1", "avro_tbl");
                result = table;
                minTimes = 0;
            }
        };

        CachingHiveMetastore cachingHiveMetastore =
                new CachingHiveMetastore(metastore, executor, executor, expireAfterWriteSec, refreshAfterWriteSec, 1000,
                        false, Optional.of(new AvroSchemaResolver(new Configuration())));

        HiveTable loadedTable = (HiveTable) cachingHiveMetastore.loadTable(DatabaseTableName.of("db1", "avro_tbl"));
        Assertions.assertEquals(new org.apache.avro.Schema.Parser().parse(AVRO_SCHEMA_LITERAL).toString(),
                loadedTable.getAvroSchemaJson());
    }

    @Test
    public void testLoadTableResolveAvroSchemaUrlAfterInvalidate() throws Exception {
        java.nio.file.Path schemaPath = Files.createTempFile("sr-avro-schema-refresh", ".avsc");
        Files.writeString(schemaPath, AVRO_SCHEMA_LITERAL);
        HiveTable firstTable =
                createAvroTable(Map.of(AvroSchemaResolver.AVRO_SCHEMA_URL, schemaPath.toUri().toString()));
        HiveTable refreshedTable =
                createAvroTable(Map.of(AvroSchemaResolver.AVRO_SCHEMA_URL, schemaPath.toUri().toString()));
        new Expectations(metastore) {
            {
                metastore.getTable("db1", "avro_tbl");
                returns(firstTable, refreshedTable);
            }
        };

        CachingHiveMetastore cachingHiveMetastore =
                new CachingHiveMetastore(metastore, executor, executor, expireAfterWriteSec, refreshAfterWriteSec, 1000,
                        false, Optional.of(new AvroSchemaResolver(new Configuration())));

        HiveTable loadedTable = (HiveTable) cachingHiveMetastore.getTable("db1", "avro_tbl");
        Assertions.assertEquals(new org.apache.avro.Schema.Parser().parse(AVRO_SCHEMA_LITERAL).toString(),
                loadedTable.getAvroSchemaJson());

        Files.writeString(schemaPath, AVRO_SCHEMA_LITERAL_UPDATED);
        cachingHiveMetastore.invalidateTable("db1", "avro_tbl");
        HiveTable reloadedTable = (HiveTable) cachingHiveMetastore.getTable("db1", "avro_tbl");
        Assertions.assertEquals(new org.apache.avro.Schema.Parser().parse(AVRO_SCHEMA_LITERAL_UPDATED).toString(),
                reloadedTable.getAvroSchemaJson());
    }

    @Test
    public void testLoadTableResolveAvroSchemaUrlWithCache() throws Exception {
        java.nio.file.Path schemaPath = Files.createTempFile("sr-avro-schema-cache", ".avsc");
        Files.writeString(schemaPath, AVRO_SCHEMA_LITERAL);
        HiveTable table = createAvroTable(Map.of(AvroSchemaResolver.AVRO_SCHEMA_URL, schemaPath.toUri().toString()));
        new Expectations(metastore) {
            {
                metastore.getTable("db1", "avro_tbl");
                result = table;
                minTimes = 0;
            }
        };

        AvroSchemaResolver resolver = new AvroSchemaResolver(new Configuration());
        CachingHiveMetastore cachingHiveMetastore =
                new CachingHiveMetastore(metastore, executor, executor, expireAfterWriteSec, refreshAfterWriteSec, 1000,
                        false, Optional.of(resolver));

        // First load: resolve from URL
        HiveTable loadedTable1 = (HiveTable) cachingHiveMetastore.loadTable(DatabaseTableName.of("db1", "avro_tbl"));
        String schema1 = loadedTable1.getAvroSchemaJson();
        Assertions.assertNotNull(schema1);

        // Update the file content
        Files.writeString(schemaPath, AVRO_SCHEMA_LITERAL_UPDATED);

        // Second load (direct call to loadTable, bypass tableCache):
        // avroSchemaCache should return cached schema, avoiding URL re-read
        HiveTable loadedTable2 = (HiveTable) cachingHiveMetastore.loadTable(DatabaseTableName.of("db1", "avro_tbl"));
        String schema2 = loadedTable2.getAvroSchemaJson();
        Assertions.assertEquals(schema1, schema2); // Should be cached old value

        // After invalidateTable: avroSchemaCache cleared, should get new schema
        cachingHiveMetastore.invalidateTable("db1", "avro_tbl");
        HiveTable loadedTable3 = (HiveTable) cachingHiveMetastore.loadTable(DatabaseTableName.of("db1", "avro_tbl"));
        String schema3 = loadedTable3.getAvroSchemaJson();
        Assertions.assertEquals(new org.apache.avro.Schema.Parser().parse(AVRO_SCHEMA_LITERAL_UPDATED).toString(),
                schema3);
    }

    @Test
    public void testGetTransactionalTable() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        // get insert only table
        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> cachingHiveMetastore.getTable("transactional_db", "insert_only"));
        // get full acid table
        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> cachingHiveMetastore.getTable("transactional_db", "full_acid"));
    }

    @Test
    public void testTableExists() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        Assertions.assertTrue(cachingHiveMetastore.tableExists("db1", "tbl1"));
    }

    @Test
    public void testGetPartitionsByFilterPopulatesPartitionCacheOnlyWhenCacheEnabled() {
        AtomicInteger getPartitionsByNamesCalls = new AtomicInteger();
        HiveMetaClient filteredClient = new HiveMetastoreTest.MockedHiveMetaClient() {
            @Override
            public List<org.apache.hadoop.hive.metastore.api.Partition> getPartitionsByFilter(
                    String dbName, String tableName, String filter, short maxParts) {
                return super.getPartitionsByNames(
                        dbName, tableName, Lists.newArrayList("col1=1", "col1=2"));
            }

            @Override
            public List<org.apache.hadoop.hive.metastore.api.Partition> getPartitionsByNames(
                    String dbName, String tableName, List<String> partitionNames) {
                getPartitionsByNamesCalls.incrementAndGet();
                return super.getPartitionsByNames(dbName, tableName, partitionNames);
            }
        };
        HiveMetastore filteredMetastore = new HiveMetastore(
                filteredClient, "hive_catalog", MetastoreType.HMS);
        CachingHiveMetastore catalogCache = new CachingHiveMetastore(
                filteredMetastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, true);
        CachingHiveMetastore queryCache = CachingHiveMetastore.createQueryLevelInstance(catalogCache, 1000);

        // When useMetadataCache() is false, neither query-level nor catalog-level partitionCache is populated
        com.starrocks.qe.ConnectContext ctx = new com.starrocks.qe.ConnectContext();
        ctx.setUseConnectorMetadataCache(Optional.of(false));
        ctx.setThreadLocalInfo();
        try {
            Optional<Map<String, Partition>> uncachedResult = queryCache.getPartitionsByFilter(
                    "db1", "table1", Lists.newArrayList("col1"), "col1 = \"1\"", 100);
            Assertions.assertTrue(uncachedResult.isPresent());
            Assertions.assertEquals(2, uncachedResult.get().size());
            Assertions.assertTrue(catalogCache.getAllCachedPartitions().isEmpty());
            Assertions.assertTrue(queryCache.getAllCachedPartitions().isEmpty());
        } finally {
            com.starrocks.qe.ConnectContext.remove();
        }

        // When useMetadataCache() is true (default), partitionCache is populated and serves getPartitionsByNames
        Optional<Map<String, Partition>> filteredPartitions = queryCache.getPartitionsByFilter(
                "db1", "table1", Lists.newArrayList("col1"), "col1 = \"1\"", 100);
        Map<String, Partition> cachedPartitions = queryCache.getPartitionsByNames(
                "db1", "table1", Lists.newArrayList("col1=1", "col1=2"));

        Assertions.assertTrue(filteredPartitions.isPresent());
        Assertions.assertEquals(2, filteredPartitions.get().size());
        Assertions.assertEquals(2, cachedPartitions.size());
        Assertions.assertEquals(0, getPartitionsByNamesCalls.get());

        // Once full partition names are loaded into catalogCache.partitionKeysCache, a new query-level instance sees it
        Assertions.assertFalse(queryCache.hasCachedAllPartitionKeys("db1", "table1"));
        catalogCache.getPartitionKeysByValue("db1", "table1", HivePartitionValue.ALL_PARTITION_VALUES);
        CachingHiveMetastore nextQueryCache = CachingHiveMetastore.createQueryLevelInstance(catalogCache, 1000);
        Assertions.assertTrue(nextQueryCache.hasCachedAllPartitionKeys("db1", "table1"));
    }

    @Test
    public void testRefreshTable() {
        new Expectations(metastore) {
            {
                metastore.getTable(anyString, "notExistTbl");
                minTimes = 0;
                Throwable targetException = new NoSuchObjectException("no such obj");
                Throwable e = new InvocationTargetException(targetException);
                result = new StarRocksConnectorException("table not exist", e);
            }
        };
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        try {
            cachingHiveMetastore.refreshTable("db1", "notExistTbl", true);
            Assertions.fail();
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof StarRocksConnectorException);
            Assertions.assertTrue(e.getMessage().contains("invalidated cache"));
            // the root cause must still be reachable so the underlying HMS error isn't silently dropped
            Assertions.assertNotNull(e.getCause());
            Assertions.assertTrue(LogUtil.getUnwoundExceptionMessage(e).contains("no such obj"));
        }

        try {
            cachingHiveMetastore.refreshTable("db1", "tbl1", true);
        } catch (Exception e) {
            Assertions.fail();
        }
    }

    @Test
    public void testRefreshTableSync() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        Assertions.assertFalse(cachingHiveMetastore.tableNameLockMap.containsKey(
                DatabaseTableName.of("db1", "tbl1")));
        try {
            cachingHiveMetastore.refreshTable("db1", "tbl1", true);
        } catch (Exception e) {
            Assertions.fail();
        }
        Assertions.assertTrue(cachingHiveMetastore.tableNameLockMap.containsKey(
                DatabaseTableName.of("db1", "tbl1")));

        try {
            cachingHiveMetastore.refreshTable("db1", "tbl1", true);
        } catch (Exception e) {
            Assertions.fail();
        }

        Assertions.assertEquals(1, cachingHiveMetastore.tableNameLockMap.size());
    }

    @Test
    public void testRefreshTableBackground() throws InterruptedException {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        Assertions.assertFalse(cachingHiveMetastore.tableNameLockMap.containsKey(
                DatabaseTableName.of("db1", "tbl1")));
        try {
            // mock query table tbl1
            List<String> partitionNames = cachingHiveMetastore.getPartitionKeysByValue("db1", "tbl1",
                    HivePartitionValue.ALL_PARTITION_VALUES);
            cachingHiveMetastore.getPartitionsByNames("db1",
                    "tbl1", partitionNames);
            // put table tbl1 in table cache
            cachingHiveMetastore.refreshTable("db1", "tbl1", true);
        } catch (Exception e) {
            Assertions.fail();
        }
        Assertions.assertTrue(cachingHiveMetastore.isTablePresent(DatabaseTableName.of("db1", "tbl1")));

        try {
            cachingHiveMetastore.refreshTableBackground("db1", "tbl1", true);
        } catch (Exception e) {
            Assertions.fail();
        }
        // not skip refresh table, table cache still exist
        Assertions.assertTrue(cachingHiveMetastore.isTablePresent(DatabaseTableName.of("db1", "tbl1")));
        // sleep 1s, background refresh table will be skipped
        Thread.sleep(1000);
        long oldValue = Config.background_refresh_metadata_time_secs_since_last_access_secs;
        // not refresh table, just skip refresh table
        Config.background_refresh_metadata_time_secs_since_last_access_secs = 0;

        try {
            cachingHiveMetastore.refreshTableBackground("db1", "tbl1", true);
        } catch (Exception e) {
            Assertions.fail();
        } finally {
            Config.background_refresh_metadata_time_secs_since_last_access_secs = oldValue;
        }
        // table cache will be removed because of skip refresh table
        Assertions.assertFalse(cachingHiveMetastore.isTablePresent(DatabaseTableName.of("db1", "tbl1")));
    }

    @Test
    public void testRefreshHiveView() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        Assertions.assertFalse(cachingHiveMetastore.tableNameLockMap.containsKey(
                DatabaseTableName.of("db1", "tbl1")));
        try {
            cachingHiveMetastore.refreshView("db1", "hive_view");
        } catch (Exception e) {
            Assertions.fail();
        }
        Assertions.assertTrue(cachingHiveMetastore.tableNameLockMap.containsKey(
                DatabaseTableName.of("db1", "hive_view")));

        new Expectations(metastore) {
            {
                metastore.getTable(anyString, "notExistView");
                minTimes = 0;
                Throwable targetException = new NoSuchObjectException("no such obj");
                Throwable e = new InvocationTargetException(targetException);
                result = new StarRocksConnectorException("table not exist", e);
            }
        };
        try {
            cachingHiveMetastore.refreshView("db1", "notExistView");
            Assertions.fail();
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof StarRocksConnectorException);
            Assertions.assertTrue(e.getMessage().contains("invalidated cache"));
            Assertions.assertNotNull(e.getCause());
            Assertions.assertTrue(LogUtil.getUnwoundExceptionMessage(e).contains("no such obj"));
        }
    }

    @Test
    public void testGetPartitionKeys() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        Assertions.assertEquals(Lists.newArrayList("col1"), cachingHiveMetastore.getPartitionKeysByValue("db1", "tbl1",
                HivePartitionValue.ALL_PARTITION_VALUES));
    }

    @Test
    public void testGetPartition() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        Partition partition = cachingHiveMetastore.getPartition(
                "db1", "tbl1", Lists.newArrayList("par1"));
        Assertions.assertEquals(ORC, partition.getFileFormat());
        Assertions.assertEquals("100", partition.getParameters().get(TOTAL_SIZE));

        partition = metastore.getPartition("db1", "tbl1", Lists.newArrayList());
        Assertions.assertEquals("100", partition.getParameters().get(TOTAL_SIZE));
    }

    @Test
    public void testGetPartitionByNames() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        List<String> partitionNames = Lists.newArrayList("part1=1/part2=2", "part1=3/part2=4");
        Map<String, Partition> partitions =
                cachingHiveMetastore.getPartitionsByNames("db1", "table1", partitionNames);

        Partition partition1 = partitions.get("part1=1/part2=2");
        Assertions.assertEquals(ORC, partition1.getFileFormat());
        Assertions.assertEquals("100", partition1.getParameters().get(TOTAL_SIZE));
        Assertions.assertEquals("hdfs://127.0.0.1:10000/hive.db/hive_tbl/part1=1/part2=2", partition1.getFullPath());

        Partition partition2 = partitions.get("part1=3/part2=4");
        Assertions.assertEquals(ORC, partition2.getFileFormat());
        Assertions.assertEquals("100", partition2.getParameters().get(TOTAL_SIZE));
        Assertions.assertEquals("hdfs://127.0.0.1:10000/hive.db/hive_tbl/part1=3/part2=4", partition2.getFullPath());
    }

    @Test
    public void testGetTableStatistics() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        HivePartitionStats statistics = cachingHiveMetastore.getTableStatistics("db1", "table1");
        HiveCommonStats commonStats = statistics.getCommonStats();
        Assertions.assertEquals(50, commonStats.getRowNums());
        Assertions.assertEquals(100, commonStats.getTotalFileBytes());
        HiveColumnStats columnStatistics = statistics.getColumnStats().get("col1");
        Assertions.assertEquals(0, columnStatistics.getTotalSizeBytes());
        Assertions.assertEquals(1, columnStatistics.getNumNulls());
        Assertions.assertEquals(2, columnStatistics.getNdv());
    }

    @Test
    public void testGetPartitionStatistics() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        com.starrocks.catalog.Table hiveTable = cachingHiveMetastore.getTable("db1", "table1");
        Map<String, HivePartitionStats> statistics = cachingHiveMetastore.getPartitionStatistics(
                hiveTable, Lists.newArrayList("col1=1", "col1=2"));

        HivePartitionStats stats1 = statistics.get("col1=1");
        HiveCommonStats commonStats1 = stats1.getCommonStats();
        Assertions.assertEquals(50, commonStats1.getRowNums());
        Assertions.assertEquals(100, commonStats1.getTotalFileBytes());
        HiveColumnStats columnStatistics1 = stats1.getColumnStats().get("col2");
        Assertions.assertEquals(0, columnStatistics1.getTotalSizeBytes());
        Assertions.assertEquals(1, columnStatistics1.getNumNulls());
        Assertions.assertEquals(2, columnStatistics1.getNdv());

        HivePartitionStats stats2 = statistics.get("col1=2");
        HiveCommonStats commonStats2 = stats2.getCommonStats();
        Assertions.assertEquals(50, commonStats2.getRowNums());
        Assertions.assertEquals(100, commonStats2.getTotalFileBytes());
        HiveColumnStats columnStatistics2 = stats2.getColumnStats().get("col2");
        Assertions.assertEquals(0, columnStatistics2.getTotalSizeBytes());
        Assertions.assertEquals(2, columnStatistics2.getNumNulls());
        Assertions.assertEquals(5, columnStatistics2.getNdv());

        List<HivePartitionName> partitionNames = Lists.newArrayList(
                HivePartitionName.of("db1", "table1", "col1=1"),
                HivePartitionName.of("db1", "table1", "col1=2"));

        Assertions.assertEquals(2, cachingHiveMetastore.getPresentPartitionsStatistics(partitionNames).size());
    }

    @Test
    public void testPartitionStatsCacheHasNoAutoRefresh() throws Exception {
        // Even though refreshIntervalSec=1s elapses between two gets, partitionStatsCache
        // must not register a refreshAfterWrite policy. If it did, the second get would
        // schedule an async reload triggering a second metastore.getPartitionStatistics
        // call; JMockit's strict maxTimes=1 asserts this does not happen.
        new Expectations(metastore) {
            {
                metastore.getPartitionStatistics(
                        (com.starrocks.catalog.Table) any, (List<String>) any);
                result = Map.of(
                        "col1=1", HivePartitionStats.empty(),
                        "col1=2", HivePartitionStats.empty());
                maxTimes = 1;
            }
        };

        CachingHiveMetastore cache = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, /*refreshIntervalSec*/ 1L, 1000, false);

        com.starrocks.catalog.Table table = cache.getTable("db1", "table1");
        List<String> parts = Lists.newArrayList("col1=1", "col1=2");

        cache.getPartitionStatistics(table, parts);
        Thread.sleep(1500L);
        cache.getPartitionStatistics(table, parts);
        // Allow any (incorrect) async reload to run before JMockit verifies expectations.
        Thread.sleep(500L);
    }

    @Test
    public void testRefreshTableKeepsPartitionStatsDuringAsyncRefresh() throws Exception {
        boolean previousRefreshPartitionStats = Config.enable_refresh_hive_partitions_statistics;
        CountDownLatch refreshStarted = new CountDownLatch(1);
        CountDownLatch allowRefreshComplete = new CountDownLatch(1);
        AtomicInteger loadCount = new AtomicInteger(0);
        HivePartitionStats cachedStats = HivePartitionStats.fromCommonStats(10, 100, 1);
        HivePartitionStats refreshedStats = HivePartitionStats.fromCommonStats(20, 200, 2);
        List<String> parts = Lists.newArrayList("col1=1", "col1=2");

        try {
            Config.enable_refresh_hive_partitions_statistics = true;
            new Expectations(metastore) {
                {
                    metastore.getPartitionKeysByValue(anyString, "table1", (List<Optional<String>>) any);
                    result = parts;
                    minTimes = 0;

                    metastore.getPartitionStatistics(
                            (com.starrocks.catalog.Table) any, (List<String>) any);
                    result = new Delegate() {
                        Map<String, HivePartitionStats> getPartitionStatistics(
                                com.starrocks.catalog.Table table, List<String> partitions) {
                            int call = loadCount.incrementAndGet();
                            if (call == 1) {
                                return Map.of(
                                        "col1=1", cachedStats,
                                        "col1=2", cachedStats);
                            }

                            refreshStarted.countDown();
                            try {
                                if (!allowRefreshComplete.await(5, TimeUnit.SECONDS)) {
                                    throw new IllegalStateException("timed out waiting to complete partition stats refresh");
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new RuntimeException(e);
                            }
                            return Map.of(
                                    "col1=1", refreshedStats,
                                    "col1=2", refreshedStats);
                        }
                    };
                    minTimes = 0;
                }
            };

            CachingHiveMetastore cache = new CachingHiveMetastore(
                    metastore, executor, executor,
                    expireAfterWriteSec, refreshAfterWriteSec, 1000, false);

            com.starrocks.catalog.Table table = cache.getTable("db1", "table1");
            cache.getPartitionStatistics(table, parts);

            cache.refreshTable("db1", "table1", true);
            Assertions.assertTrue(refreshStarted.await(5, TimeUnit.SECONDS));

            for (String part : parts) {
                HivePartitionName name = HivePartitionName.of("db1", "table1", part);
                Assertions.assertTrue(cache.partitionStatsCache.asMap().containsKey(name));
                Assertions.assertTrue(cache.partitionStatsCache.asMap().get(name).isDone());
                Assertions.assertEquals(10,
                        cache.partitionStatsCache.asMap().get(name).join().getCommonStats().getRowNums());
            }

            cache.refreshTable("db1", "table1", true);
            Thread.sleep(100L);
            Assertions.assertEquals(2, loadCount.get());

            allowRefreshComplete.countDown();
            boolean refreshCompleted = false;
            long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < deadlineNanos) {
                refreshCompleted = true;
                for (String part : parts) {
                    HivePartitionName name = HivePartitionName.of("db1", "table1", part);
                    CompletableFuture<HivePartitionStats> future = cache.partitionStatsCache.asMap().get(name);
                    if (future == null || !future.isDone()
                            || future.join().getCommonStats().getRowNums() != 20) {
                        refreshCompleted = false;
                        break;
                    }
                }
                if (refreshCompleted) {
                    break;
                }
                Thread.sleep(10L);
            }
            Assertions.assertTrue(refreshCompleted);
            Assertions.assertEquals(2, loadCount.get());
        } finally {
            allowRefreshComplete.countDown();
            Config.enable_refresh_hive_partitions_statistics = previousRefreshPartitionStats;
        }
    }

    @Test
    public void testRefreshPartitionKeepsColumnStatsWhenFetchFails() {
        HiveColumnStats colStats = new HiveColumnStats();
        HivePartitionStats loaded = new HivePartitionStats(new HiveCommonStats(10, 100, 1), Map.of("col2", colStats));
        AtomicInteger loadCount = new AtomicInteger(0);
        List<String> parts = Lists.newArrayList("col1=1", "col1=2");
        new Expectations(metastore) {
            {
                metastore.getPartitionStatistics((com.starrocks.catalog.Table) any, (List<String>) any);
                result = new Delegate() {
                    Map<String, HivePartitionStats> getPartitionStatistics(com.starrocks.catalog.Table table,
                                                                         List<String> partitions) {
                        if (loadCount.incrementAndGet() == 1) {
                            return Map.of("col1=1", loaded, "col1=2", loaded);
                        }
                        // col1=1: the column stats fetch failed; col1=2: the partition has no column stats now.
                        return Map.of(
                                "col1=1", new HivePartitionStats(new HiveCommonStats(20, 200, 2), Map.of(), true),
                                "col1=2", new HivePartitionStats(new HiveCommonStats(30, 300, 3), Map.of()));
                    }
                };
                minTimes = 0;
            }
        };

        CachingHiveMetastore cache = new CachingHiveMetastore(
                metastore, executor, executor, expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        com.starrocks.catalog.Table table = cache.getTable("db1", "table1");
        cache.getPartitionStatistics(table, parts);

        HivePartitionName name1 = HivePartitionName.of("db1", "table1", "col1=1");
        HivePartitionName name2 = HivePartitionName.of("db1", "table1", "col1=2");
        cache.refreshPartition(Lists.newArrayList(name1, name2));
        Assertions.assertEquals(2, loadCount.get());

        // The failed fetch keeps the cached column stats, with the reloaded common stats.
        HivePartitionStats stats1 = cache.partitionStatsCache.synchronous().getIfPresent(name1);
        Assertions.assertEquals(20, stats1.getCommonStats().getRowNums());
        Assertions.assertSame(colStats, stats1.getColumnStats().get("col2"));
        Assertions.assertFalse(stats1.isColumnStatsFetchFailed());
        // A successful fetch replaces them, even with empty column stats.
        HivePartitionStats stats2 = cache.partitionStatsCache.synchronous().getIfPresent(name2);
        Assertions.assertEquals(30, stats2.getCommonStats().getRowNums());
        Assertions.assertTrue(stats2.getColumnStats().isEmpty());
    }

    @Test
    public void testPartitionNames() {
        HivePartitionKey hivePartitionKey = new HivePartitionKey();
        hivePartitionKey.pushColumn(new StringLiteral(HiveMetaClient.PARTITION_NULL_VALUE), PrimitiveType.NULL_TYPE);
        List<String> value = PartitionUtil.fromPartitionKey(hivePartitionKey);
        Assertions.assertEquals(HiveMetaClient.PARTITION_NULL_VALUE, value.get(0));
    }

    @Test
    public void testPartitionExist() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        Assertions.assertTrue(cachingHiveMetastore.partitionExists(metastore.getTable("db", "table"), Lists.newArrayList()));
    }

    @Test
    public void testDropPartition() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        cachingHiveMetastore.dropPartition("db", "table", Lists.newArrayList("1"), false);
    }

    @Test
    public void testUpdateTableStats() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        HivePartitionStats partitionStats = HivePartitionStats.empty();
        cachingHiveMetastore.updateTableStatistics("db", "table", ignore -> partitionStats);
    }

    @Test
    public void testUpdatePartitionStats() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        HivePartitionStats partitionStats = HivePartitionStats.empty();
        cachingHiveMetastore.updatePartitionStatistics("db", "table", "p1=1", ignore -> partitionStats);
    }

    @Test
    public void testRefreshTableByEvent() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);

        HiveCommonStats stats = new HiveCommonStats(10, 100, 1);

        // unpartition
        {
            HiveTable table = (HiveTable) cachingHiveMetastore.getTable("db1", "tbl1");
            Partition partition = cachingHiveMetastore.getPartition(
                    "db1", "tbl1", Lists.newArrayList("par1"));
            cachingHiveMetastore.refreshTableByEvent(table, stats, partition);
        }

        // partition
        {
            HiveTable table = (HiveTable) cachingHiveMetastore.getTable("db1", "unpartitioned_table");
            Partition partition = cachingHiveMetastore.getPartition(
                    "db1", "unpartitioned_table", Lists.newArrayList("col1"));
            cachingHiveMetastore.refreshTableByEvent(table, stats, partition);
        }
    }

    @Test
    public void testRefreshPartitionByEvent() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);

        HiveCommonStats stats = new HiveCommonStats(10, 100, 1);
        HivePartitionName hivePartitionName = HivePartitionName.of("db1", "unpartitioned_table", "col1=1");
        Partition partition = cachingHiveMetastore.getPartition(
                "db1", "unpartitioned_table", Lists.newArrayList("col1"));
        cachingHiveMetastore.refreshPartitionByEvent(hivePartitionName, stats, partition);
    }

    @Test
    public void testRefreshPartition() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, true);

        List<HivePartitionName> partitionNames = Lists.newArrayList(
                HivePartitionName.of("db1", "table1", "col1=1"),
                HivePartitionName.of("db1", "table1", "col1=2"));
        cachingHiveMetastore.refreshPartition(partitionNames);
    }

    @Test
    public void testAddPartitionFailed() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        HivePartition hivePartition = HivePartition.builder()
                // Unsupported type
                .setColumns(Lists.newArrayList(new Column("c1", BitmapType.BITMAP)))
                .setStorageFormat(HiveStorageFormat.PARQUET)
                .setDatabaseName("db")
                .setTableName("table")
                .setLocation("location")
                .setValues(Lists.newArrayList("p1=1"))
                .setParameters(new HashMap<>()).build();

        HivePartitionStats hivePartitionStats = HivePartitionStats.empty();
        HivePartitionWithStats hivePartitionWithStats = new HivePartitionWithStats("p1=1", hivePartition, hivePartitionStats);
        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> cachingHiveMetastore.addPartitions("db", "table", Lists.newArrayList(hivePartitionWithStats)));
    }

    @Test
    public void testGetCachedName() {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        HiveCacheUpdateProcessor processor = new HiveCacheUpdateProcessor(
                "hive_catalog", cachingHiveMetastore, null, null, false, false);
        Assertions.assertTrue(processor.getCachedTableNames().isEmpty());

        processor = new HiveCacheUpdateProcessor("hive_catalog", metastore, null, null, false, false);
        Assertions.assertTrue(processor.getCachedTableNames().isEmpty());
    }

    @Test
    public void testAutoRefreshPartition() throws InterruptedException {
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, 1, 1000L, false);
        cachingHiveMetastore.getTable("db1", "tbl1");
        Partition partition = cachingHiveMetastore.getPartition(
                "db1", "tbl1", Lists.newArrayList("par1"));
        cachingHiveMetastore.getTable("db1", "external_table");
        Partition externalPartition = cachingHiveMetastore.getPartition(
                "db1", "external_table", Lists.newArrayList("par1"));

        Assertions.assertTrue(cachingHiveMetastore.isCachedExternalTable(
                DatabaseTableName.of("db1", "external_table")));
        Assertions.assertFalse(cachingHiveMetastore.isCachedExternalTable(
                DatabaseTableName.of("db1", "tbl1")));

        // Get partition for 5 times every 1s
        String mangedTableMark = partition.getParameters().get(TASK);
        String externalTableMark = externalPartition.getParameters().get(TASK);
        for (int i = 0; i < 5; i++) {
            partition =
                    cachingHiveMetastore.getPartition("db1", "tbl1", Lists.newArrayList("par1"));
            externalPartition =
                    cachingHiveMetastore.getPartition("db1", "external_table", Lists.newArrayList("par1"));
            Thread.sleep(1000);
        }
        Assertions.assertEquals(partition.getParameters().get(TASK), mangedTableMark);
        Assertions.assertNotEquals(externalPartition.getParameters().get(TASK), externalTableMark);
    }

    // Stale entries of one table are reloaded together in one getPartitionsByNames, not one getPartition each.
    @Test
    public void testStalePartitionsReloadedInOneRequest() throws InterruptedException {
        AtomicInteger batchCalls = new AtomicInteger();
        AtomicInteger singleCalls = new AtomicInteger();
        AtomicInteger failBatches = new AtomicInteger();
        new MockUp<HiveMetastore>() {
            @Mock
            public Map<String, Partition> getPartitionsByNames(Invocation inv, String dbName, String tblName,
                                                                List<String> partitionNames) {
                batchCalls.incrementAndGet();
                if (failBatches.get() > 0) {
                    failBatches.decrementAndGet();
                    throw new StarRocksConnectorException("mock batch failure");
                }
                return inv.proceed();
            }

            @Mock
            public Partition getPartition(Invocation inv, String dbName, String tblName, List<String> partitionValues) {
                singleCalls.incrementAndGet();
                return inv.proceed();
            }
        };
        // runs the reload task only when asked, so the batch boundary is deterministic
        List<Runnable> reloadTasks = new ArrayList<>();
        CachingHiveMetastore cache = new CachingHiveMetastore(metastore, executor, reloadTasks::add,
                expireAfterWriteSec, 1, 1000L, false);
        cache.getTable("db1", "external_table");
        List<String> names = Lists.newArrayList("col1=1", "col1=2", "col1=3");
        cache.getPartitionsByNames("db1", "external_table", names);
        Assertions.assertEquals(1, batchCalls.get());

        // all entries stale: queued, then loaded by one request
        Thread.sleep(1200);
        cache.getPartitionsByNames("db1", "external_table", names);
        Assertions.assertEquals(1, reloadTasks.size());
        reloadTasks.remove(0).run();
        Assertions.assertEquals(2, batchCalls.get());
        Assertions.assertEquals(0, singleCalls.get());

        // the request fails as a whole: every entry is reloaded on its own, as before
        Thread.sleep(1200);
        failBatches.set(1);
        cache.getPartitionsByNames("db1", "external_table", names);
        Assertions.assertEquals(1, reloadTasks.size());
        reloadTasks.remove(0).run();
        Assertions.assertEquals(3, batchCalls.get());
        Assertions.assertEquals(3, singleCalls.get());
    }

    // Even an executor that runs the reload the moment it is scheduled gets one request for a multi-partition
    // read: the read holds the reload back until it has queued all of its stale entries.
    @Test
    public void testStalePartitionsBatchedWithImmediateExecutor() throws InterruptedException {
        AtomicInteger batchCalls = new AtomicInteger();
        AtomicInteger singleCalls = new AtomicInteger();
        new MockUp<HiveMetastore>() {
            @Mock
            public Map<String, Partition> getPartitionsByNames(Invocation inv, String dbName, String tblName,
                                                                List<String> partitionNames) {
                batchCalls.incrementAndGet();
                return inv.proceed();
            }

            @Mock
            public Partition getPartition(Invocation inv, String dbName, String tblName, List<String> partitionValues) {
                singleCalls.incrementAndGet();
                return inv.proceed();
            }
        };
        CachingHiveMetastore cache = new CachingHiveMetastore(metastore, executor, Runnable::run,
                expireAfterWriteSec, 1, 1000L, false);
        cache.getTable("db1", "external_table");
        List<String> names = Lists.newArrayList("col1=1", "col1=2", "col1=3");
        cache.getPartitionsByNames("db1", "external_table", names);
        Thread.sleep(1200);
        cache.getPartitionsByNames("db1", "external_table", names);
        Assertions.assertEquals(2, batchCalls.get());
        Assertions.assertEquals(0, singleCalls.get());
    }
}
