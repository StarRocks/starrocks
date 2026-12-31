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
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnBuilder;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.DdlException;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.connector.MetastoreType;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.CreateTableLikeStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.ListPartitionDesc;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.TypeFactory;
import mockit.Mock;
import mockit.MockUp;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import static com.starrocks.connector.hive.RemoteFileInputFormat.ORC;
import static org.apache.hadoop.hive.common.StatsSetupConst.TOTAL_SIZE;

public class HiveMetastoreOperationsTest {
    private HiveMetaClient client;
    private HiveMetastore metastore;
    private CachingHiveMetastore cachingHiveMetastore;
    private HiveMetastoreOperations hmsOps;
    private ExecutorService executor;
    private long expireAfterWriteSec = 10;
    private long refreshAfterWriteSec = -1;

    @BeforeEach
    public void setUp() throws Exception {
        client = new HiveMetastoreTest.MockedHiveMetaClient();
        metastore = new HiveMetastore(client, "hive_catalog", null);
        executor = Executors.newFixedThreadPool(5);
        cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        hmsOps = new HiveMetastoreOperations(cachingHiveMetastore, true, new Configuration(), MetastoreType.HMS, "hive_catalog");
    }

    @AfterEach
    public void tearDown() {
        executor.shutdown();
    }

    @Test
    public void testGetAllDatabaseNames() {
        List<String> databaseNames = hmsOps.getAllDatabaseNames();
        Assertions.assertEquals(Lists.newArrayList("db1", "db2"), databaseNames);
        CachingHiveMetastore queryLevelCache = CachingHiveMetastore.createQueryLevelInstance(cachingHiveMetastore, 100);
        Assertions.assertEquals(Lists.newArrayList("db1", "db2"), queryLevelCache.getAllDatabaseNames());
    }

    @Test
    public void testGetAllTableNames() {
        List<String> databaseNames = hmsOps.getAllTableNames("xxx");
        Assertions.assertEquals(Lists.newArrayList("table1", "table2"), databaseNames);
    }

    @Test
    public void testGetDb() {
        Database database = hmsOps.getDb("db1");
        Assertions.assertEquals("db1", database.getFullName());

        try {
            hmsOps.getDb("db2");
            Assertions.fail();
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof StarRocksConnectorException);
        }
    }

    @Test
    public void testGetTable() {
        com.starrocks.catalog.Table table = hmsOps.getTable("db1", "tbl1");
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
    public void testTableExists() {
        Assertions.assertTrue(hmsOps.tableExists("db1", "tbl1"));
    }

    @Test
    public void testGetPartitionKeys() {
        Assertions.assertEquals(Lists.newArrayList("col1"), hmsOps.getPartitionKeys("db1", "tbl1"));
    }

    @Test
    public void testGetPartitionKeysByFilterOnlyForHms() {
        // Default config is false (opt-in)
        Assertions.assertFalse(com.starrocks.common.Config.enable_hms_partition_filter_pushdown);

        Optional<List<String>> partitionNames =
                hmsOps.getPartitionKeysByFilter("db1", "table1", "col1 = \"1\"", 100);

        Assertions.assertTrue(partitionNames.isPresent());
        Assertions.assertEquals(2, partitionNames.get().size());
        Assertions.assertTrue(partitionNames.get().contains("col1=1"));
        Assertions.assertTrue(partitionNames.get().contains("col1=2"));

        HiveMetastoreOperations glueOps = new HiveMetastoreOperations(
                cachingHiveMetastore, true, new Configuration(), MetastoreType.GLUE, "hive_catalog");
        Assertions.assertTrue(glueOps.getPartitionKeysByFilter(
                "db1", "table1", "col1 = \"1\"", 100).isEmpty());

        String shortFilter = "col1 = \"1\"";
        Assertions.assertEquals(shortFilter, HiveMetastoreOperations.abbreviateFilter(shortFilter));
        String longFilter = "a".repeat(300);
        String abbreviated = HiveMetastoreOperations.abbreviateFilter(longFilter);
        Assertions.assertTrue(abbreviated.startsWith("a".repeat(256)));
        Assertions.assertTrue(abbreviated.contains("len=300"));
    }

    @Test
    public void testGetPartitionKeysByFilterSkipsWhenCachedDisabledExceededOrFailed() {
        // 1. Default global config (false) skips HMS filter pushdown unless overridden per catalog
        com.starrocks.connector.ConnectorProperties defaultProps = new com.starrocks.connector.ConnectorProperties(
                com.starrocks.connector.ConnectorType.HIVE, Map.of());
        HiveMetadata defaultMeta = new HiveMetadata(
                "hive_catalog", null, hmsOps, null, null, Optional.empty(), null, defaultProps);
        Assertions.assertTrue(defaultMeta.listPartitionNamesByFilter("db1", "table1", "col1 = \"1\"").isEmpty());

        // 2. Catalog-level opt-in ("true") enables pushdown even when global default is false
        com.starrocks.connector.ConnectorProperties enabledProps = new com.starrocks.connector.ConnectorProperties(
                com.starrocks.connector.ConnectorType.HIVE,
                Map.of(com.starrocks.connector.ConnectorProperties.ENABLE_HMS_PARTITION_FILTER_PUSHDOWN, "true"));
        HiveMetadata enabledMeta = new HiveMetadata(
                "hive_catalog", null, hmsOps, null, null, Optional.empty(), null, enabledProps);
        Optional<List<String>> optedInNames = enabledMeta.listPartitionNamesByFilter("db1", "table1", "col1 = \"1\"");
        Assertions.assertTrue(optedInNames.isPresent());
        Assertions.assertEquals(2, optedInNames.get().size());

        // 3. Limit exceeded (2 > maxPartitions=1) -> returns Optional.empty() for listPartitionNames fallback
        Assertions.assertTrue(hmsOps.getPartitionKeysByFilter("db1", "table1", "col1 = \"1\"", 1).isEmpty());

        // 4. Full partition names already cached in partitionKeysCache -> skips HMS filter RPC
        java.util.concurrent.atomic.AtomicInteger filterRpcCalls = new java.util.concurrent.atomic.AtomicInteger();
        HiveMetaClient countingClient = new HiveMetastoreTest.MockedHiveMetaClient() {
            @Override
            public List<org.apache.hadoop.hive.metastore.api.Partition> getPartitionsByFilter(
                    String dbName, String tableName, String filter, short maxParts) {
                filterRpcCalls.incrementAndGet();
                return super.getPartitionsByFilter(dbName, tableName, filter, maxParts);
            }
        };
        HiveMetastore rawMetastore = new HiveMetastore(countingClient, "hive_catalog", MetastoreType.HMS);
        CachingHiveMetastore catalogLevel = CachingHiveMetastore.createCatalogLevelInstance(
                rawMetastore, executor, executor, expireAfterWriteSec, refreshAfterWriteSec, 1000, true);
        HiveMetastoreOperations cachedOps = new HiveMetastoreOperations(
                CachingHiveMetastore.createQueryLevelInstance(catalogLevel, 1000),
                true, new Configuration(), MetastoreType.HMS, "hive_catalog");
        cachedOps.getPartitionKeys("db1", "table1");
        Assertions.assertTrue(cachedOps.getPartitionKeysByFilter("db1", "table1", "col1 = \"1\"", 100).isEmpty());
        Assertions.assertEquals(0, filterRpcCalls.get());

        // 5. HMS throws exception -> logs warning and returns Optional.empty() instead of failing planning
        HiveMetaClient failingClient = new HiveMetastoreTest.MockedHiveMetaClient() {
            @Override
            public List<org.apache.hadoop.hive.metastore.api.Partition> getPartitionsByFilter(
                    String dbName, String tableName, String filter, short maxParts) {
                throw new com.starrocks.connector.exception.StarRocksConnectorException("HMS filter parse error");
            }
        };
        HiveMetastoreOperations failingOps = new HiveMetastoreOperations(
                CachingHiveMetastore.createQueryLevelInstance(
                        new HiveMetastore(failingClient, "hive_catalog", MetastoreType.HMS), 1000),
                false, new Configuration(), MetastoreType.HMS, "hive_catalog");
        Assertions.assertTrue(failingOps.getPartitionKeysByFilter("db1", "table1", "col1 = \"1\"", 100).isEmpty());

        // 6. Catalog-level ConnectorProperties disable and max-partitions overrides when global switch is enabled
        boolean prevEnabled = com.starrocks.common.Config.enable_hms_partition_filter_pushdown;
        try {
            com.starrocks.common.Config.enable_hms_partition_filter_pushdown = true;
            com.starrocks.connector.ConnectorProperties disabledProps = new com.starrocks.connector.ConnectorProperties(
                    com.starrocks.connector.ConnectorType.HIVE,
                    Map.of(com.starrocks.connector.ConnectorProperties.ENABLE_HMS_PARTITION_FILTER_PUSHDOWN, "false"));
            HiveMetadata disabledMeta = new HiveMetadata(
                    "hive_catalog", null, hmsOps, null, null, Optional.empty(), null, disabledProps);
            Assertions.assertTrue(disabledMeta.listPartitionNamesByFilter("db1", "table1", "col1 = \"1\"").isEmpty());

            com.starrocks.connector.ConnectorProperties lowLimitProps = new com.starrocks.connector.ConnectorProperties(
                    com.starrocks.connector.ConnectorType.HIVE,
                    Map.of(com.starrocks.connector.ConnectorProperties.HMS_PARTITION_FILTER_PUSHDOWN_MAX_PARTITIONS,
                            "1"));
            HiveMetadata lowLimitMeta = new HiveMetadata(
                    "hive_catalog", null, hmsOps, null, null, Optional.empty(), null, lowLimitProps);
            Assertions.assertTrue(lowLimitMeta.listPartitionNamesByFilter("db1", "table1", "col1 = \"1\"").isEmpty());
        } finally {
            com.starrocks.common.Config.enable_hms_partition_filter_pushdown = prevEnabled;
        }
    }

    @Test
    public void testGetPartition() {
        Partition partition = hmsOps.getPartition(
                "db1", "tbl1", Lists.newArrayList("par1"));
        Assertions.assertEquals(ORC, partition.getFileFormat());
        Assertions.assertEquals("100", partition.getParameters().get(TOTAL_SIZE));

        partition = hmsOps.getPartition("db1", "tbl1", Lists.newArrayList());
        Assertions.assertEquals("100", partition.getParameters().get(TOTAL_SIZE));
    }

    @Test
    public void testGetPartitionByNames() throws AnalysisException {
        com.starrocks.catalog.Table table = hmsOps.getTable("db1", "table1");
        HiveTable hiveTable = (HiveTable) table;
        PartitionKey hivePartitionKey1 = PartitionUtil.createPartitionKey(
                Lists.newArrayList("1"), hiveTable.getPartitionColumns());
        PartitionKey hivePartitionKey2 = PartitionUtil.createPartitionKey(
                Lists.newArrayList("2"), hiveTable.getPartitionColumns());
        Map<String, Partition> partitions =
                hmsOps.getPartitionByPartitionKeys(hiveTable, Lists.newArrayList(hivePartitionKey1, hivePartitionKey2));

        Partition partition1 = partitions.get("col1=1");
        Assertions.assertEquals(ORC, partition1.getFileFormat());
        Assertions.assertEquals("100", partition1.getParameters().get(TOTAL_SIZE));
        Assertions.assertEquals("hdfs://127.0.0.1:10000/hive.db/hive_tbl/col1=1", partition1.getFullPath());

        Partition partition2 = partitions.get("col1=2");
        Assertions.assertEquals(ORC, partition2.getFileFormat());
        Assertions.assertEquals("100", partition2.getParameters().get(TOTAL_SIZE));
        Assertions.assertEquals("hdfs://127.0.0.1:10000/hive.db/hive_tbl/col1=2", partition2.getFullPath());
    }

    @Test
    public void testGetTableStatistics() {
        HivePartitionStats statistics = hmsOps.getTableStatistics("db1", "table1");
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
        com.starrocks.catalog.Table hiveTable = hmsOps.getTable("db1", "table1");
        Map<String, HivePartitionStats> statistics = hmsOps.getPartitionStatistics(
                hiveTable, Lists.newArrayList("col1=1", "col1=2"));
        Assertions.assertEquals(0, statistics.size());

        cachingHiveMetastore.getPartitionStatistics(hiveTable, Lists.newArrayList("col1=1", "col1=2"));
        statistics = hmsOps.getPartitionStatistics(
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
    }

    @Test
    public void testDropDb() throws MetaNotFoundException {
        class MockedTestMetaClient extends HiveMetastoreTest.MockedHiveMetaClient {
            public org.apache.hadoop.hive.metastore.api.Database getDb(String dbName) throws RuntimeException {
                if (dbName.equals("not_exist_db")) {
                    throw new RuntimeException("db not_exist_db not found");
                }
                return null;
            }
        }

        HiveMetaClient client = new MockedTestMetaClient();
        HiveMetastore metastore = new HiveMetastore(client, "hive_catalog", null);
        ExecutorService executor = Executors.newFixedThreadPool(5);
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        HiveMetastoreOperations hmsOps = new HiveMetastoreOperations(cachingHiveMetastore, true,
                new Configuration(), MetastoreType.HMS, "hive_catalog");

        HiveMetastoreOperations finalHmsOps = hmsOps;
        ExceptionChecker.expectThrowsWithMsg(MetaNotFoundException.class,
                "Failed to access database not_exist_db",
                () -> finalHmsOps.dropDb("not_exist_db", true));

        ExceptionChecker.expectThrowsWithMsg(MetaNotFoundException.class,
                "Database location is empty",
                () -> this.hmsOps.dropDb("db1", true));

        class MockedTestMetaClient1 extends HiveMetastoreTest.MockedHiveMetaClient {

            public org.apache.hadoop.hive.metastore.api.Database getDb(String dbName) throws RuntimeException {
                if (dbName.equals("db1")) {
                    org.apache.hadoop.hive.metastore.api.Database database = new org.apache.hadoop.hive.metastore.api.Database();
                    database.setName("db1");
                    database.setLocationUri("locationXXX");
                    return database;
                }
                return null;
            }
        }

        metastore = new HiveMetastore(new MockedTestMetaClient1(), "hive_catalog", MetastoreType.HMS);
        executor = Executors.newFixedThreadPool(5);
        cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        hmsOps = new HiveMetastoreOperations(cachingHiveMetastore, true, new Configuration(), MetastoreType.HMS, "hive_catalog");

        hmsOps.dropDb("db1", false);
    }

    @Test
    public void testGetDefaultLocation() {
        class MockedTestMetaClient1 extends HiveMetastoreTest.MockedHiveMetaClient {
            public org.apache.hadoop.hive.metastore.api.Database getDb(String dbName) throws RuntimeException {
                org.apache.hadoop.hive.metastore.api.Database database = new org.apache.hadoop.hive.metastore.api.Database();
                database.setName("db");
                return database;
            }
        }
        HiveMetaClient client = new MockedTestMetaClient1();
        HiveMetastore metastore = new HiveMetastore(client, "hive_catalog", MetastoreType.HMS);
        ExecutorService executor = Executors.newFixedThreadPool(5);
        CachingHiveMetastore cachingHiveMetastore = new CachingHiveMetastore(
                metastore, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        HiveMetastoreOperations hmsOps = new HiveMetastoreOperations(cachingHiveMetastore, true,
                new Configuration(), MetastoreType.HMS, "hive_catalog");

        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Failed to find location in database 'db'",
                () -> hmsOps.getDefaultLocation("db", "table"));

        new MockUp<HiveUtils>() {
            @Mock
            public boolean pathExists(Path path, Configuration conf) {
                return false;
            }
        };
        class MockedTestMetaClient2 extends HiveMetastoreTest.MockedHiveMetaClient {
            public org.apache.hadoop.hive.metastore.api.Database getDb(String dbName) throws RuntimeException {
                org.apache.hadoop.hive.metastore.api.Database database = new org.apache.hadoop.hive.metastore.api.Database();
                database.setName("db");
                database.setLocationUri("my_location");
                return database;
            }
        }
        HiveMetaClient client2 = new MockedTestMetaClient2();
        HiveMetastore metastore2 = new HiveMetastore(client2, "hive_catalog", MetastoreType.HMS);
        CachingHiveMetastore cachingHiveMetastore2 = new CachingHiveMetastore(
                metastore2, executor, executor,
                expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
        HiveMetastoreOperations hmsOps2 = new HiveMetastoreOperations(cachingHiveMetastore2, true,
                new Configuration(), MetastoreType.HMS, "hive_catalog");

        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Database 'db' location does not exist: my_location",
                () -> hmsOps2.getDefaultLocation("db", "table"));

        new MockUp<HiveUtils>() {
            @Mock
            public boolean pathExists(Path path, Configuration conf) {
                return true;
            }

            @Mock
            public boolean isDirectory(Path path, Configuration conf) {
                return false;
            }
        };

        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Database 'db' location is not a directory: my_location",
                () -> hmsOps2.getDefaultLocation("db", "table"));

        new MockUp<HiveUtils>() {
            @Mock
            public boolean pathExists(Path path, Configuration conf) {
                return true;
            }

            @Mock
            public boolean isDirectory(Path path, Configuration conf) {
                return true;
            }
        };

        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Target directory for table 'db.table' already exists: my_location/table",
                () -> hmsOps2.getDefaultLocation("db", "table"));
    }

    @Test
    public void testCreateTable() throws DdlException {
        new MockUp<HiveUtils>() {
            public void createDirectory(Path path, Configuration conf) {
            }
        };

        HiveMetastoreOperations mockedHmsOps = new HiveMetastoreOperations(cachingHiveMetastore, true,
                new Configuration(), MetastoreType.HMS, "hive_catalog") {
            @Override
            public Path getDefaultLocation(String dbName, String tableName) {
                return new Path("mytable_locatino");
            }
        };

        CreateTableStmt stmt = new CreateTableStmt(
                false,
                false,
                new TableRef(QualifiedName.of(Lists.newArrayList("hive_catalog", "hive_db", "hive_table")),
                        null, NodePosition.ZERO),
                Lists.newArrayList(
                        new ColumnDef("c1", new TypeDef(TypeFactory.createType(PrimitiveType.INT))),
                        new ColumnDef("p1", new TypeDef(TypeFactory.createType(PrimitiveType.INT)))),
                "hive",
                null,
                new ListPartitionDesc(Lists.newArrayList("p1"), new ArrayList<>()),
                null,
                new HashMap<>(),
                new HashMap<>(),
                "my table comment");
        List<Column> columns = stmt.getColumnDefs()
                .stream()
                .map(columnDef -> ColumnBuilder.buildGeneratedColumn(null, columnDef))
                .collect(Collectors.toList());
        stmt.setColumns(columns);

        Assertions.assertTrue(mockedHmsOps.createTable(stmt));
    }

    @Test
    public void testCreateTableWithLocation() throws DdlException {
        new MockUp<HiveUtils>() {
            @Mock
            public void createDirectory(Path path, Configuration conf) {
            }

            @Mock
            public boolean pathExists(Path path, Configuration conf) {
                return true;
            }

            @Mock
            public boolean isEmpty(Path path, Configuration conf) {
                return true;
            }
        };

        HiveMetastoreOperations mockedHmsOps = new HiveMetastoreOperations(cachingHiveMetastore, true,
                new Configuration(), MetastoreType.HMS, "hive_catalog") {
            @Override
            public Path getDefaultLocation(String dbName, String tableName) {
                return new Path("mytable_locatino");
            }
        };

        Map<String, String> properties = Maps.newHashMap();
        properties.put("location", "hdfs://path_to_file/file_name");
        CreateTableStmt stmt = new CreateTableStmt(
                false,
                false,
                new TableRef(QualifiedName.of(Lists.newArrayList("hive_catalog", "hive_db", "hive_table")),
                        null, NodePosition.ZERO),
                Lists.newArrayList(
                        new ColumnDef("c1", new TypeDef(TypeFactory.createType(PrimitiveType.INT))),
                        new ColumnDef("p1", new TypeDef(TypeFactory.createType(PrimitiveType.INT)))),
                "hive",
                null,
                new ListPartitionDesc(Lists.newArrayList("p1"), new ArrayList<>()),
                null,
                properties,
                new HashMap<>(),
                "my table comment");
        List<Column> columns =
                stmt.getColumnDefs().stream().map(def -> ColumnBuilder.buildGeneratedColumn(null, def))
                        .collect(Collectors.toList());
        stmt.setColumns(columns);

        Assertions.assertTrue(mockedHmsOps.createTable(stmt));
    }

    @Test
    public void testCreateTableForExternal() throws DdlException {
        new MockUp<HiveUtils>() {
            @Mock
            public void createDirectory(Path path, Configuration conf) {
            }
        };

        HiveMetastoreOperations mockedHmsOps = new HiveMetastoreOperations(cachingHiveMetastore, true,
                new Configuration(), MetastoreType.HMS, "hive_catalog") {
            @Override
            public Path getDefaultLocation(String dbName, String tableName) {
                return new Path("mytable_locatino");
            }
        };

        Map<String, String> properties = Maps.newHashMap();
        properties.put("external_location", "hdfs://path_to_file/file_name");
        CreateTableStmt stmt = new CreateTableStmt(
                false,
                true,
                new TableRef(QualifiedName.of(Lists.newArrayList("hive_catalog", "hive_db", "hive_table")),
                        null, NodePosition.ZERO),
                Lists.newArrayList(
                        new ColumnDef("c1", new TypeDef(TypeFactory.createType(PrimitiveType.INT))),
                        new ColumnDef("p1", new TypeDef(TypeFactory.createType(PrimitiveType.INT)))),
                "hive",
                null,
                new ListPartitionDesc(Lists.newArrayList("p1"), new ArrayList<>()),
                null,
                properties,
                new HashMap<>(),
                "my table comment");
        List<Column> columns =
                stmt.getColumnDefs().stream().map(def -> ColumnBuilder.buildGeneratedColumn(null, def))
                        .collect(Collectors.toList());
        stmt.setColumns(columns);

        Assertions.assertTrue(mockedHmsOps.createTable(stmt));
    }

    @Test
    public void testCreateTableForExternalWithoutLocation() throws DdlException {
        new MockUp<HiveUtils>() {
            @Mock
            public void createDirectory(Path path, Configuration conf) {
            }
        };

        HiveMetastoreOperations mockedHmsOps = new HiveMetastoreOperations(cachingHiveMetastore, true,
                new Configuration(), MetastoreType.HMS, "hive_catalog") {
            @Override
            public Path getDefaultLocation(String dbName, String tableName) {
                return new Path("mytable_locatino");
            }
        };

        Map<String, String> properties = Maps.newHashMap();
        CreateTableStmt stmt = new CreateTableStmt(
                false,
                true,
                new TableRef(QualifiedName.of(Lists.newArrayList("hive_catalog", "hive_db", "hive_table")),
                        null, NodePosition.ZERO),
                Lists.newArrayList(
                        new ColumnDef("c1", new TypeDef(TypeFactory.createType(PrimitiveType.INT))),
                        new ColumnDef("p1", new TypeDef(TypeFactory.createType(PrimitiveType.INT)))),
                "hive",
                null,
                new ListPartitionDesc(Lists.newArrayList("p1"), new ArrayList<>()),
                null,
                properties,
                new HashMap<>(),
                "my table comment");
        List<Column> columns =
                stmt.getColumnDefs().stream().map(def -> ColumnBuilder.buildGeneratedColumn(null, def))
                        .collect(Collectors.toList());
        stmt.setColumns(columns);

        Assertions.assertTrue(mockedHmsOps.createTable(stmt));
    }

    @Test
    public void testCreateTableLike() throws DdlException {
        new MockUp<HiveUtils>() {
            public void createDirectory(Path path, Configuration conf) {
            }
        };

        HiveMetastoreOperations mockedHmsOps = new HiveMetastoreOperations(cachingHiveMetastore, true,
                new Configuration(), MetastoreType.HMS, "hive_catalog") {
            @Override
            public Path getDefaultLocation(String dbName, String tableName) {
                return new Path("mytable_locatino");
            }
        };

        // stmt is constructed according to getTable method in HiveMetastoreTest as when creating a table using Create
        // Table Like DDL, the system looks for the like table from hms.
        CreateTableStmt stmt = new CreateTableStmt(
                false,
                false,
                new TableRef(QualifiedName.of(Lists.newArrayList("hive_catalog", "hive_db", "hive_table")),
                        null, NodePosition.ZERO),
                Lists.newArrayList(
                        new ColumnDef("col1", new TypeDef(TypeFactory.createType(PrimitiveType.INT))),
                        new ColumnDef("col2", new TypeDef(TypeFactory.createType(PrimitiveType.INT)))),
                "hive",
                null,
                new ListPartitionDesc(Lists.newArrayList("col1"), new ArrayList<>()),
                null,
                new HashMap<>(),
                new HashMap<>(),
                "my table comment");
        List<Column> columns = stmt.getColumnDefs()
                .stream()
                .map(columnDef -> ColumnBuilder.buildGeneratedColumn(null, columnDef))
                .collect(Collectors.toList());
        stmt.setColumns(columns);

        CreateTableLikeStmt createTableLikeStmt = new CreateTableLikeStmt(
                false,
                new TableRef(QualifiedName.of(Lists.newArrayList("hive_catalog", "hive_db", "hive_table_1")),
                        null, NodePosition.ZERO),
                new TableRef(QualifiedName.of(Lists.newArrayList("hive_catalog", "hive_db", "hive_table")),
                        null, NodePosition.ZERO),
                null,
                null,
                new HashMap<>(),
                NodePosition.ZERO);
        createTableLikeStmt.setCreateTableStmt(stmt);
        Assertions.assertTrue(mockedHmsOps.createTableLike(createTableLikeStmt));
    }

    @Test
    public void testCreateTableLikeInheritedPartitionColumns() throws DdlException {
        new MockUp<HiveUtils>() {
            public void createDirectory(Path path, Configuration conf) {
            }
        };
        List<org.apache.hadoop.hive.metastore.api.Table> created = new ArrayList<>();
        HiveMetastoreTest.MockedHiveMetaClient capturingClient = new HiveMetastoreTest.MockedHiveMetaClient() {
            @Override
            public void createTable(org.apache.hadoop.hive.metastore.api.Table table) {
                created.add(table);
            }
        };
        ExecutorService capturingExecutor = Executors.newFixedThreadPool(1);
        try {
            CachingHiveMetastore capturingMetastore = new CachingHiveMetastore(
                    new HiveMetastore(capturingClient, "hive_catalog", null), capturingExecutor, capturingExecutor,
                    expireAfterWriteSec, refreshAfterWriteSec, 1000, false);
            HiveMetastoreOperations ops = new HiveMetastoreOperations(capturingMetastore, true,
                    new Configuration(), MetastoreType.HMS, "hive_catalog") {
                @Override
                public Path getDefaultLocation(String dbName, String tableName) {
                    return new Path("mytable_location");
                }
            };

            // The source table's partition columns arrive beside the CREATE TABLE, the statement names no
            // PARTITION BY of its own. A legacy Hive mapping may list a partition column before a data column.
            CreateTableStmt stmt = new CreateTableStmt(
                    false, false,
                    new TableRef(QualifiedName.of(Lists.newArrayList("hive_catalog", "hive_db", "hive_table_1")),
                            null, NodePosition.ZERO),
                    Lists.newArrayList(
                            new ColumnDef("col1", new TypeDef(TypeFactory.createType(PrimitiveType.INT))),
                            new ColumnDef("col2", new TypeDef(TypeFactory.createType(PrimitiveType.INT)))),
                    "hive", null, null, null, new HashMap<>(), new HashMap<>(), "my table comment");
            List<Column> columns = stmt.getColumnDefs().stream()
                    .map(def -> ColumnBuilder.buildGeneratedColumn(null, def))
                    .collect(Collectors.toList());
            stmt.setColumns(columns);

            CreateTableLikeStmt createTableLikeStmt = new CreateTableLikeStmt(
                    false,
                    new TableRef(QualifiedName.of(Lists.newArrayList("hive_catalog", "hive_db", "hive_table_1")),
                            null, NodePosition.ZERO),
                    new TableRef(QualifiedName.of(Lists.newArrayList("hive_catalog", "hive_db", "hive_table")),
                            null, NodePosition.ZERO),
                    null, null, new HashMap<>(), NodePosition.ZERO);
            createTableLikeStmt.setCreateTableStmt(stmt);
            createTableLikeStmt.setInheritedPartitionColumns(Lists.newArrayList(columns.get(0)));
            Assertions.assertTrue(ops.createTableLike(createTableLikeStmt));

            Assertions.assertEquals(1, created.size());
            Assertions.assertEquals(1, created.get(0).getPartitionKeys().size());
            Assertions.assertEquals("col1", created.get(0).getPartitionKeys().get(0).getName());
            Assertions.assertEquals(1, created.get(0).getSd().getCols().size());
            Assertions.assertEquals("col2", created.get(0).getSd().getCols().get(0).getName());
        } finally {
            capturingExecutor.shutdown();
        }
    }
}
