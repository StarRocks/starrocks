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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.analysis.BinaryType;
import com.starrocks.analysis.ColumnPosition;
import com.starrocks.analysis.DescriptorTable;
import com.starrocks.analysis.FunctionCallExpr;
import com.starrocks.analysis.IntLiteral;
import com.starrocks.analysis.NullLiteral;
import com.starrocks.analysis.SlotRef;
import com.starrocks.analysis.TableName;
import com.starrocks.analysis.TypeDef;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.IcebergPartitionKey;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.PrimitiveType;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Type;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.connector.ConnectorMetadatRequestContext;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorProperties;
import com.starrocks.connector.ConnectorTableVersion;
import com.starrocks.connector.ConnectorType;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.PlanMode;
import com.starrocks.connector.PointerType;
import com.starrocks.connector.PredicateSearchKey;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.RemoteMetaSplit;
import com.starrocks.connector.SerializedMetaSpec;
import com.starrocks.connector.TableVersionRange;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.hive.IcebergHiveCatalog;
import com.starrocks.connector.metadata.MetadataCollectJob;
import com.starrocks.connector.metadata.MetadataTableType;
import com.starrocks.connector.metadata.iceberg.IcebergMetadataCollectJob;
import com.starrocks.metric.Metric;
import com.starrocks.metric.MetricLabel;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.EditLog;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.MetadataMgr;
import com.starrocks.server.TemporaryTableMgr;
import com.starrocks.sql.analyzer.AnalyzeTestUtil;
import com.starrocks.sql.analyzer.AstToStringBuilder;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AddColumnClause;
import com.starrocks.sql.ast.AddColumnsClause;
import com.starrocks.sql.ast.AddPartitionColumnClause;
import com.starrocks.sql.ast.AlterClause;
import com.starrocks.sql.ast.AlterTableCommentClause;
import com.starrocks.sql.ast.AlterTableOperationClause;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.ColumnRenameClause;
import com.starrocks.sql.ast.DropColumnClause;
import com.starrocks.sql.ast.DropPartitionColumnClause;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.sql.ast.ModifyColumnClause;
import com.starrocks.sql.ast.ModifyTablePropertiesClause;
import com.starrocks.sql.ast.TableRenameClause;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.statistic.AnalyzeJob;
import com.starrocks.statistic.AnalyzeMgr;
import com.starrocks.statistic.ExternalAnalyzeJob;
import com.starrocks.statistic.ExternalBasicStatsMeta;
import com.starrocks.statistic.ExternalHistogramStatsMeta;
import com.starrocks.statistic.StatisticExecutor;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.thrift.TIcebergColumnStats;
import com.starrocks.thrift.TIcebergDataFile;
import com.starrocks.thrift.TIcebergTable;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.thrift.TSinkCommitInfo;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import mockit.Verifications;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetricsModes;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.hive.HiveTableOperations;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.TableScanUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static com.starrocks.catalog.Table.TableType.ICEBERG;
import static com.starrocks.catalog.Type.DATE;
import static com.starrocks.catalog.Type.DATETIME;
import static com.starrocks.catalog.Type.INT;
import static com.starrocks.catalog.Type.STRING;
import static com.starrocks.catalog.Type.VARCHAR;
import static com.starrocks.connector.iceberg.IcebergCatalogProperties.ENABLE_DISTRIBUTED_PLAN_LOAD_DATA_FILE_COLUMN_STATISTICS_WITH_EQ_DELETE;
import static com.starrocks.connector.iceberg.IcebergCatalogProperties.HIVE_METASTORE_URIS;
import static com.starrocks.connector.iceberg.IcebergCatalogProperties.ICEBERG_CATALOG_TYPE;
import static com.starrocks.connector.iceberg.IcebergMetadata.COMPRESSION_CODEC;
import static com.starrocks.connector.iceberg.IcebergMetadata.FILE_FORMAT;
import static com.starrocks.connector.iceberg.IcebergMetadata.LOCATION_PROPERTY;
import static com.starrocks.connector.iceberg.IcebergTableOperation.REMOVE_ORPHAN_FILES;
import static com.starrocks.connector.iceberg.IcebergTableOperation.ROLLBACK_TO_SNAPSHOT;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class IcebergMetadataTest extends TableTestBase {
    private static final String CATALOG_NAME = "iceberg_catalog";
    public static final HdfsEnvironment HDFS_ENVIRONMENT = new HdfsEnvironment();

    public static final IcebergCatalogProperties DEFAULT_CATALOG_PROPERTIES;
    public static final Map<String, String> DEFAULT_CONFIG = new HashMap<>();
    public static ConnectContext connectContext;

    public static GetRemoteFilesParams emptyParams = GetRemoteFilesParams.newBuilder()
            .setSnapshotId(1)
            .setPredicate(ConstantOperator.TRUE)
            .build();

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
    public void testListDatabaseNames(@Mocked IcebergCatalog icebergCatalog) {
        new Expectations() {
            {
                icebergCatalog.listAllDatabases(connectContext);
                result = Lists.newArrayList("db1", "db2");
                minTimes = 0;
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        List<String> expectResult = Lists.newArrayList("db1", "db2");
        Assertions.assertEquals(expectResult, metadata.listDbNames(connectContext));
    }

    @Test
    public void testTableVersionRangeRejectsLostCurrentSnapshot(@Mocked IcebergCatalog icebergCatalog) {
        org.apache.iceberg.Table nativeTable = CachingIcebergCatalogTest.createTableWithBrokenLazySnapshots();
        IcebergTable table = IcebergTable.builder()
                .setSrTableName("t")
                .setCatalogName(CATALOG_NAME)
                .setCatalogDBName("db")
                .setCatalogTableName("t")
                .setFullSchema(IcebergApiConverter.toFullSchemas(nativeTable.schema()))
                .setNativeTable(nativeTable)
                .build();
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        long current = nativeTable.currentSnapshot().snapshotId();
        Assertions.assertEquals(TableVersionRange.withEnd(Optional.of(current)),
                metadata.getTableVersionRange("db", table, Optional.empty(), Optional.empty()));

        Assertions.assertThrows(IllegalArgumentException.class, nativeTable::snapshots);
        // A lost current snapshot must fail the query, not plan the table as empty.
        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.getTableVersionRange("db", table, Optional.empty(), Optional.empty()));
        Assertions.assertTrue(e.getMessage().contains("lost its current snapshot"), e.getMessage());
    }

    @Test
    public void testTableVersionRangeReadsCurrentSnapshotOnce(@Mocked IcebergCatalog icebergCatalog) {
        // Another query's failed lazy snapshot load lands right after the first read of the shared metadata.
        TableMetadata lazy = CachingIcebergCatalogTest.createBrokenLazyMetadata();
        long current = lazy.currentSnapshot().snapshotId();
        // Armed only for the call under test, not for building the table.
        AtomicInteger reads = new AtomicInteger(Integer.MIN_VALUE / 2);
        TableOperations ops = Mockito.mock(TableOperations.class);
        Mockito.when(ops.current()).thenAnswer(invocation -> {
            if (reads.incrementAndGet() == 2) {
                Assertions.assertThrows(IllegalArgumentException.class, lazy::snapshots);
            }
            return lazy;
        });
        org.apache.iceberg.Table nativeTable = new BaseTable(ops, "db.t");
        IcebergTable table = IcebergTable.builder()
                .setSrTableName("t")
                .setCatalogName(CATALOG_NAME)
                .setCatalogDBName("db")
                .setCatalogTableName("t")
                .setFullSchema(IcebergApiConverter.toFullSchemas(lazy.schema()))
                .setNativeTable(nativeTable)
                .build();
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        reads.set(0);
        Assertions.assertEquals(TableVersionRange.withEnd(Optional.of(current)),
                metadata.getTableVersionRange("db", table, Optional.empty(), Optional.empty()));
    }

    @Test
    public void testMetadataTableScanRejectsLostCurrentSnapshot(@Mocked IcebergCatalog icebergCatalog) {
        org.apache.iceberg.Table nativeTable = CachingIcebergCatalogTest.createTableWithBrokenLazySnapshots();
        IcebergTable table = IcebergTable.builder()
                .setSrTableName("t")
                .setCatalogName(CATALOG_NAME)
                .setCatalogDBName("db")
                .setCatalogTableName("t")
                .setFullSchema(IcebergApiConverter.toFullSchemas(nativeTable.schema()))
                .setNativeTable(nativeTable)
                .build();
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        new MockUp<IcebergMetadata>() {
            @Mock
            public com.starrocks.catalog.Table getTable(ConnectContext context, String dbName, String tblName) {
                return table;
            }
        };
        ConnectContext.set(connectContext);

        Assertions.assertThrows(IllegalArgumentException.class, nativeTable::snapshots);
        // An unversioned metadata table scan must not read a lost current snapshot as a table without snapshots.
        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.getSerializedMetaSpec("db", "t", -1, null, MetadataTableType.FILES));
        Assertions.assertTrue(e.getMessage().contains("lost its current snapshot"), e.getMessage());
    }

    @Test
    public void testGetDB(@Mocked IcebergHiveCatalog icebergHiveCatalog) {
        String db = "db";

        new Expectations() {
            {
                icebergHiveCatalog.getDB(connectContext, db);
                result = new Database(0, db);
                minTimes = 0;
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        Database expectResult = new Database(0, db);
        Assertions.assertEquals(expectResult, metadata.getDb(connectContext, db));
    }

    @Test
    public void testGetNotExistDB(@Mocked IcebergHiveCatalog icebergHiveCatalog) {
        String db = "db";

        new Expectations() {
            {
                icebergHiveCatalog.getDB(connectContext, db);
                result = new NoSuchNamespaceException("database not found");
                minTimes = 0;
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        Assertions.assertNull(metadata.getDb(connectContext, db));
    }

    @Test
    public void testListTableNames(@Mocked IcebergHiveCatalog icebergHiveCatalog) {
        String db1 = "db1";
        String tbl1 = "tbl1";
        String tbl2 = "tbl2";

        new Expectations() {
            {
                icebergHiveCatalog.listTables(connectContext, db1);
                result = Lists.newArrayList(tbl1, tbl2);
                minTimes = 0;
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        List<String> expectResult = Lists.newArrayList("tbl1", "tbl2");
        Assertions.assertEquals(expectResult, metadata.listTableNames(connectContext, db1));
    }

    @Test
    public void testGetTable(@Mocked IcebergHiveCatalog icebergHiveCatalog,
                             @Mocked HiveTableOperations hiveTableOperations) {

        new Expectations() {
            {
                icebergHiveCatalog.getTable(connectContext, "db", "tbl");
                result = new BaseTable(hiveTableOperations, "tbl");
                minTimes = 0;
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        Table actual = metadata.getTable(new ConnectContext(), "db", "tbl");
        Assertions.assertEquals("tbl", actual.getName());
        Assertions.assertEquals(ICEBERG, actual.getType());
    }

    @Test
    public void testGetTableWithUpperName(@Mocked IcebergHiveCatalog icebergHiveCatalog,
                                          @Mocked HiveTableOperations hiveTableOperations) {
        new Expectations() {
            {
                icebergHiveCatalog.getIcebergCatalogType();
                result = IcebergCatalogType.HIVE_CATALOG;
                minTimes = 0;

                icebergHiveCatalog.getTable(connectContext, "DB", "TBL");
                result = new BaseTable(hiveTableOperations, "tbl");
                minTimes = 0;
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        Table actual = metadata.getTable(new ConnectContext(), "DB", "TBL");
        Assertions.assertTrue(actual instanceof IcebergTable);
        IcebergTable icebergTable = (IcebergTable) actual;
        Assertions.assertEquals("db", icebergTable.getCatalogDBName());
        Assertions.assertEquals("tbl", icebergTable.getCatalogTableName());
        Assertions.assertEquals(ICEBERG, icebergTable.getType());
    }

    @Test
    public void testShowCreateTableWithSortOrder(@Mocked IcebergHiveCatalog icebergHiveCatalog,
                                                 @Mocked HiveTableOperations hiveTableOperations) {
        new Expectations() {
            {
                icebergHiveCatalog.getIcebergCatalogType();
                result = IcebergCatalogType.HIVE_CATALOG;
                minTimes = 0;

                icebergHiveCatalog.getTable(connectContext, "DB", "TBL");
                result = new BaseTable(hiveTableOperations, "tbl");
                minTimes = 0;
            }
        };

        new MockUp<Table>() {
            @Mock
            public List<Column> getFullSchema() {
                return ImmutableList.of(new Column("c1", Type.INT, true), new Column("c2", STRING, true));
            }

            @Mock
            public Table.TableType getType() {
                return ICEBERG;
            }
        };

        new MockUp<IcebergTable>() {
            @Mock
            public boolean isUnPartitioned() {
                return false;
            }

            @Mock
            public List<Integer> getSortKeyIndexes() {
                return ImmutableList.of(0, 1);
            }

            @Mock
            public List<String> getPartitionColumnNamesWithTransform() {
                return ImmutableList.of("hour(`c1`)");
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        Table actual = metadata.getTable(new ConnectContext(), "DB", "TBL");
        Assertions.assertTrue(actual instanceof IcebergTable);
        IcebergTable icebergTable = (IcebergTable) actual;

        Schema schema = IcebergApiConverter.toIcebergApiSchema(actual.getFullSchema());
        SortOrder.Builder builder = SortOrder.builderFor(schema);
        builder.asc("c1", NullOrder.NULLS_FIRST);
        builder.desc("c2", NullOrder.NULLS_LAST);
        SortOrder sortOrder = builder.build();

        org.apache.iceberg.Table nativeTable = icebergTable.getNativeTable();

        new Expectations() {
            {
                nativeTable.sortOrder();
                result = sortOrder;
                minTimes = 0;
            }
        };

        Assertions.assertEquals("db", icebergTable.getCatalogDBName());
        Assertions.assertEquals("tbl", icebergTable.getCatalogTableName());
        String createSql = AstToStringBuilder.getExternalCatalogTableDdlStmt(actual);
        Assertions.assertEquals("CREATE TABLE `tbl` (\n" +
                        "  `c1` int(11) DEFAULT NULL,\n" +
                        "  `c2` varchar(1048576) DEFAULT NULL\n" +
                        ")\n" +
                        "PARTITION BY hour(`c1`)\n" +
                        "ORDER BY (c1 ASC NULLS FIRST,c2 DESC NULLS LAST);",
                createSql);
    }

    @Test
    public void testIcebergHiveCatalogTableExists(@Mocked IcebergHiveCatalog icebergHiveCatalog) {
        new Expectations() {
            {
                icebergHiveCatalog.tableExists(connectContext, "db", "tbl");
                result = true;
                minTimes = 0;
            }
        };
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        Assertions.assertTrue(metadata.tableExists(connectContext, "db", "tbl"));
    }

    @Test
    public void testIcebergCatalogTableExists(@Mocked IcebergCatalog icebergCatalog) {
        new Expectations() {
            {
                icebergCatalog.getTable(connectContext, "db", "tbl");
                result = null;
                minTimes = 0;
            }
        };
        MockIcebergCatalog mockIcebergCatalog = new MockIcebergCatalog();
        Assertions.assertTrue(mockIcebergCatalog.tableExists(connectContext, "db", "tbl"));
    }

    @Test
    public void testNotExistTable(@Mocked IcebergHiveCatalog icebergHiveCatalog,
                                  @Mocked HiveTableOperations hiveTableOperations) {
        new Expectations() {
            {
                icebergHiveCatalog.getTable(connectContext, "db", "tbl");
                result = new BaseTable(hiveTableOperations, "tbl");
                minTimes = 0;

                icebergHiveCatalog.getTable(connectContext, "db", "tbl2");
                result = new StarRocksConnectorException("not found");
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.getTable(connectContext, "db", "tbl2"));
    }

    @Test
    public void testCreateDuplicatedDb(@Mocked IcebergHiveCatalog icebergHiveCatalog) {
        assertThrows(AlreadyExistsException.class, () -> {
            IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                    Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
            new Expectations() {
                {
                    icebergHiveCatalog.listAllDatabases(connectContext);
                    result = Lists.newArrayList("iceberg_db");
                    minTimes = 0;
                }
            };

            metadata.createDb(connectContext, "iceberg_db", new HashMap<>());
        });
    }

    @Test
    public void testCreateDbWithErrorConfig() {
        assertThrows(IllegalArgumentException.class, () -> {
            IcebergHiveCatalog hiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), new HashMap<>());
            IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, hiveCatalog,
                    Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);

            new Expectations(hiveCatalog) {
                {
                    hiveCatalog.listAllDatabases(connectContext);
                    result = Lists.newArrayList();
                    minTimes = 0;
                }
            };

            metadata.createDb(connectContext, "iceberg_db", ImmutableMap.of("error_key", "error_value"));
        });
    }

    @Test
    public void testCreateDbInvalidateLocation() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);

        new Expectations(icebergHiveCatalog) {
            {
                icebergHiveCatalog.listAllDatabases(connectContext);
                result = Lists.newArrayList();
                minTimes = 0;
            }
        };

        try {
            metadata.createDb(connectContext, "iceberg_db", ImmutableMap.of("location", "hdfs:xx/aaaxx"));
            Assertions.fail();
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof StarRocksConnectorException);
            Assertions.assertTrue(e.getMessage().contains("Invalid location URI"));
        }
    }

    @Test
    public void testNormalCreateDb() throws AlreadyExistsException, DdlException {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);

        new Expectations(icebergHiveCatalog) {
            {
                icebergHiveCatalog.listAllDatabases(connectContext);
                result = Lists.newArrayList();
                minTimes = 0;
            }
        };

        new MockUp<HiveCatalog>() {
            @Mock
            public void createNamespace(Namespace namespace, Map<String, String> meta) {

            }
        };

        metadata.createDb(connectContext, "iceberg_db", new HashMap<>());
    }

    @Test
    public void testDropNotEmptyTable() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        List<TableIdentifier> mockTables = new ArrayList<>();
        mockTables.add(TableIdentifier.of("table1"));
        mockTables.add(TableIdentifier.of("table2"));

        new Expectations(icebergHiveCatalog) {
            {
                icebergHiveCatalog.listTables(connectContext, "iceberg_db");
                result = mockTables;
                minTimes = 0;
            }
        };

        try {
            metadata.dropDb(connectContext, "iceberg_db", true);
            Assertions.fail();
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof StarRocksConnectorException);
            Assertions.assertTrue(e.getMessage().contains("Database iceberg_db not empty"));
        }
    }

    @Test
    public void testDropTable() throws AlreadyExistsException {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        List<TableIdentifier> mockTables = new ArrayList<>();
        mockTables.add(TableIdentifier.of("table1"));
        mockTables.add(TableIdentifier.of("table2"));

        new MockUp<GlobalStateMgr>() {
            @Mock
            public long getNextId() {
                return 1;
            }
        };

        // Keep the statistics cleanup off the real DML path. The DELETE would begin a transaction, and
        // TransactionIdGenerator#getNextTransactionId writes the edit log while holding its own monitor,
        // so a stalled journal wedges every thread that needs a transaction id - this test included.
        // Do NOT "fix" that by handing out a private EditLog from a GlobalStateMgr mock: a class mock-up
        // answers every thread in the JVM, and a queue no JournalWriter drains strands the leader daemons
        // that write the journal concurrently with this test.
        new MockUp<StatisticExecutor>() {
            @Mock
            public void dropExternalTableStatistics(ConnectContext statsConnectCtx, String catalogName,
                                                    String dbName, String tableName) {
            }

            @Mock
            public void dropExternalHistogram(ConnectContext statsConnectCtx, String catalogName, String dbName,
                                              String tableName, List<String> columnNames) {
            }
        };

        new MockUp<EditLog>() {
            @Mock
            public void logAddAnalyzeJob(AnalyzeJob job) {
                return;
            }

            @Mock
            public void logRemoveAnalyzeJob(AnalyzeJob job) {
                return;
            }
        };

        GlobalStateMgr.getCurrentState().getAnalyzeMgr().addAnalyzeJob(new ExternalAnalyzeJob(CATALOG_NAME,
                "iceberg_db", "table1", Lists.newArrayList(), Lists.newArrayList(),
                StatsConstants.AnalyzeType.FULL, StatsConstants.ScheduleType.ONCE, Maps.newHashMap(),
                StatsConstants.ScheduleStatus.PENDING, LocalDateTime.MIN));

        new MockUp<IcebergMetadata>() {
            @Mock
            Table getTable(ConnectContext context, String dbName, String tblName) {
                return new IcebergTable(1, "table1", CATALOG_NAME,
                        CATALOG_NAME, "iceberg_db",
                        "table1", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

            }
        };

        new Expectations(icebergHiveCatalog) {
            {
                icebergHiveCatalog.dropTable(connectContext, "iceberg_db", "table1", true);
                result = true;
                minTimes = 0;
            }
        };

        try {
            metadata.dropTable(connectContext, new DropTableStmt(false, new TableName(CATALOG_NAME,
                    "iceberg_db", "table1"), true));
        } catch (Exception e) {
            Assertions.fail();
        }

        new MockUp<IcebergMetadata>() {
            // mock table not exist
            @Mock
            Table getTable(String dbName, String tblName) {
                return null;

            }
        };
        try {
            metadata.dropTable(connectContext, new DropTableStmt(false, new TableName(CATALOG_NAME,
                    "iceberg_db", "table1"), true));
        } catch (Exception e) {
            Assertions.fail();
        }
    }

    @Test
    public void testDropTableWithMissingMetadataFile() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);

        String missingMetadata = "File does not exist: oss://bucket/db/table1/metadata/00000-abc.metadata.json";

        // The statistics cleanup issues real DML, which has no warehouse to run in here; it has a test
        // of its own below.
        new MockUp<AnalyzeMgr>() {
            @Mock
            public void dropExternalBasicStatsMetaAndData(String catalogName, String dbName, String tableName) {
            }

            @Mock
            public void dropExternalHistogramStatsMetaAndData(String catalogName, String dbName, String tableName) {
            }
        };

        // CachingIcebergCatalog wraps the load failure, so NotFoundException only shows up as a cause.
        new Expectations(icebergHiveCatalog) {
            {
                icebergHiveCatalog.getTable((ConnectContext) any, "iceberg_db", "table1");
                result = new StarRocksConnectorException("Failed to get iceberg table",
                        new NotFoundException(missingMetadata));
                minTimes = 1;

                // FORCE was asked for, but the fallback never purges: the table's files are unknown.
                icebergHiveCatalog.dropTable((ConnectContext) any, "iceberg_db", "table1", false);
                result = true;
                times = 1;
            }
        };

        metadata.dropTable(connectContext, new DropTableStmt(true,
                new TableName(CATALOG_NAME, "iceberg_db", "table1"), true));
    }

    @Test
    public void testDropTableWithMissingMetadataFileNotWrapped() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);

        // Without the caching catalog the raw NotFoundException reaches IcebergMetadata.

        // The statistics cleanup issues real DML, which has no warehouse to run in here; it has a test
        // of its own below.
        new MockUp<AnalyzeMgr>() {
            @Mock
            public void dropExternalBasicStatsMetaAndData(String catalogName, String dbName, String tableName) {
            }

            @Mock
            public void dropExternalHistogramStatsMetaAndData(String catalogName, String dbName, String tableName) {
            }
        };
        new Expectations(icebergHiveCatalog) {
            {
                icebergHiveCatalog.getTable((ConnectContext) any, "iceberg_db", "table1");
                result = new NotFoundException("File does not exist: oss://bucket/db/table1/metadata/00000-abc.metadata.json");
                minTimes = 1;

                icebergHiveCatalog.dropTable((ConnectContext) any, "iceberg_db", "table1", false);
                result = true;
                times = 1;
            }
        };

        metadata.dropTable(connectContext, new DropTableStmt(false,
                new TableName(CATALOG_NAME, "iceberg_db", "table1"), false));
    }

    @Test
    public void testDropViewKeepsFailingWhenMetadataFileIsMissing() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);

        new Expectations(icebergHiveCatalog) {
            {
                icebergHiveCatalog.getTable((ConnectContext) any, "iceberg_db", "table1");
                result = new StarRocksConnectorException("Failed to get iceberg table",
                        new NotFoundException("File does not exist: oss://bucket/db/table1/metadata/00000-abc.metadata.json"));
                minTimes = 1;

                icebergHiveCatalog.dropTable((ConnectContext) any, anyString, anyString, anyBoolean);
                times = 0;
            }
        };

        Assertions.assertThrows(StarRocksConnectorException.class, () ->
                metadata.dropTable(connectContext, new DropTableStmt(true,
                        new TableName(CATALOG_NAME, "iceberg_db", "table1"), true, false)));
    }

    @Test
    public void testDropTableKeepsFailingWhenMetadataIsUnreadable() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);

        // Unreadable, not missing: the metadata may be intact, so dropping the entry would orphan the data.
        new Expectations(icebergHiveCatalog) {
            {
                icebergHiveCatalog.getTable((ConnectContext) any, "iceberg_db", "table1");
                result = new StarRocksConnectorException("Failed to get iceberg table",
                        new IOException("Access denied"));
                minTimes = 1;

                icebergHiveCatalog.dropTable((ConnectContext) any, anyString, anyString, anyBoolean);
                times = 0;
            }
        };

        Assertions.assertThrows(StarRocksConnectorException.class, () ->
                metadata.dropTable(connectContext, new DropTableStmt(true,
                        new TableName(CATALOG_NAME, "iceberg_db", "table1"), true)));
    }

    @Test
    public void testDropTableWithMissingMetadataFileDropsStatistics() throws AlreadyExistsException {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        String dbName = "iceberg_db";
        String tableName = "table_missing_meta";

        new MockUp<GlobalStateMgr>() {
            @Mock
            public long getNextId() {
                return 1;
            }
        };

        // Keep the statistics cleanup off the real DML path. The DELETE would begin a transaction, and
        // TransactionIdGenerator#getNextTransactionId writes the edit log while holding its own monitor,
        // so a stalled journal wedges every thread that needs a transaction id - this test included.
        // Do NOT "fix" that by handing out a private EditLog from a GlobalStateMgr mock: a class mock-up
        // answers every thread in the JVM, and a queue no JournalWriter drains strands the leader daemons
        // that write the journal concurrently with this test.
        new MockUp<StatisticExecutor>() {
            @Mock
            public void dropExternalTableStatistics(ConnectContext statsConnectCtx, String catalogName,
                                                    String dbName, String tableName) {
            }

            @Mock
            public void dropExternalHistogram(ConnectContext statsConnectCtx, String catalogName, String dbName,
                                              String tableName, List<String> columnNames) {
            }
        };

        new MockUp<EditLog>() {
            @Mock
            public void logAddAnalyzeJob(AnalyzeJob job) {
            }

            @Mock
            public void logRemoveAnalyzeJob(AnalyzeJob job) {
            }

            @Mock
            public void logAddExternalBasicStatsMeta(ExternalBasicStatsMeta meta) {
            }

            @Mock
            public void logRemoveExternalBasicStatsMeta(ExternalBasicStatsMeta meta) {
            }

            @Mock
            public void logAddExternalHistogramStatsMeta(ExternalHistogramStatsMeta meta) {
            }

            @Mock
            public void logRemoveExternalHistogramStatsMeta(ExternalHistogramStatsMeta meta) {
            }
        };

        AnalyzeMgr analyzeMgr = GlobalStateMgr.getCurrentState().getAnalyzeMgr();
        analyzeMgr.addAnalyzeJob(new ExternalAnalyzeJob(CATALOG_NAME, dbName, tableName,
                Lists.newArrayList(), Lists.newArrayList(), StatsConstants.AnalyzeType.FULL,
                StatsConstants.ScheduleType.ONCE, Maps.newHashMap(),
                StatsConstants.ScheduleStatus.PENDING, LocalDateTime.MIN));
        analyzeMgr.addExternalBasicStatsMeta(new ExternalBasicStatsMeta(CATALOG_NAME, dbName, tableName,
                Lists.newArrayList(), StatsConstants.AnalyzeType.FULL, LocalDateTime.MIN, Maps.newHashMap()));
        analyzeMgr.addExternalHistogramStatsMeta(new ExternalHistogramStatsMeta(CATALOG_NAME, dbName, tableName,
                "c1", StatsConstants.AnalyzeType.HISTOGRAM, LocalDateTime.MIN, Maps.newHashMap()));

        new Expectations(icebergHiveCatalog) {
            {
                icebergHiveCatalog.getTable((ConnectContext) any, dbName, tableName);
                result = new StarRocksConnectorException("Failed to get iceberg table",
                        new NotFoundException("File does not exist: oss://bucket/db/t/metadata/00000-abc.metadata.json"));
                minTimes = 1;

                icebergHiveCatalog.dropTable((ConnectContext) any, dbName, tableName, false);
                result = true;
                times = 1;
            }
        };

        metadata.dropTable(connectContext, new DropTableStmt(true,
                new TableName(CATALOG_NAME, dbName, tableName), true));

        // A table recreated under the same name must not inherit the leftovers of the broken one.
        Assertions.assertTrue(analyzeMgr.getAllAnalyzeJobList().stream()
                        .noneMatch(job -> tableName.equals(((ExternalAnalyzeJob) job).getTableName())),
                "the analyze job of the dropped table should be gone");
        Assertions.assertTrue(analyzeMgr.getExternalBasicStatsMetaMap().keySet().stream()
                        .noneMatch(key -> tableName.equals(key.getTableName())),
                "the basic stats meta of the dropped table should be gone");
        Assertions.assertTrue(analyzeMgr.getExternalHistogramStatsMetaMap().keySet().stream()
                        .noneMatch(key -> tableName.equals(key.getTableKey().getTableName())),
                "the histogram stats meta of the dropped table should be gone");
    }

    @Test
    public void testDropTableKeepsFailingWhenAnotherTableMetadataIsMissing() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);

        // The table being dropped is healthy; the missing file belongs to a table its foreign key
        // constraint refers to, which getTable() loads too.
        new Expectations(icebergHiveCatalog) {
            {
                icebergHiveCatalog.getTable((ConnectContext) any, "iceberg_db", "table1");
                result = new StarRocksConnectorException("Failed to get iceberg table",
                        new NotFoundException("File does not exist: oss://bucket/db/other/metadata/00000-abc.metadata.json"));
                result = mockedNativeTableA;

                icebergHiveCatalog.dropTable((ConnectContext) any, anyString, anyString, anyBoolean);
                times = 0;
            }
        };

        Assertions.assertThrows(StarRocksConnectorException.class, () ->
                metadata.dropTable(connectContext, new DropTableStmt(true,
                        new TableName(CATALOG_NAME, "iceberg_db", "table1"), true)));
    }

    @Test
    public void testDropDbFailed() {
        Config.hive_meta_store_timeout_s = 1;
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);

        new Expectations(icebergHiveCatalog) {
            {
                icebergHiveCatalog.listTables(connectContext, "iceberg_db");
                result = Lists.newArrayList();
                minTimes = 0;
            }
        };

        try {
            metadata.dropDb(connectContext, "iceberg_db", true);
            Assertions.fail();
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof MetaNotFoundException);
            Assertions.assertTrue(e.getMessage().contains("Failed to access database"));
        }

        new Expectations(icebergHiveCatalog) {
            {
                icebergHiveCatalog.getDB(connectContext, "iceberg_db");
                result = null;
                minTimes = 0;
            }
        };

        try {
            metadata.dropDb(connectContext, "iceberg_db", true);
            Assertions.fail();
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof MetaNotFoundException);
            Assertions.assertTrue(e.getMessage().contains("Not found database"));
        }

        new Expectations(icebergHiveCatalog) {
            {
                icebergHiveCatalog.getDB(connectContext, "iceberg_db");
                result = new Database();
                minTimes = 0;
            }
        };

        try {
            metadata.dropDb(connectContext, "iceberg_db", true);
            Assertions.fail();
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof MetaNotFoundException);
            Assertions.assertTrue(e.getMessage().contains("Database location is empty"));
        }
    }

    @Test
    public void testNormalDropDb() throws MetaNotFoundException {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);

        new Expectations(icebergHiveCatalog) {
            {
                icebergHiveCatalog.listTables(connectContext, "iceberg_db");
                result = Lists.newArrayList();
                minTimes = 0;

                icebergHiveCatalog.getDB(connectContext, "iceberg_db");
                result = new Database(1, "db", "hdfs:namenode:9000/user/hive/iceberg_location");
                minTimes = 0;
            }
        };

        new MockUp<HiveCatalog>() {
            @Mock
            public boolean dropNamespace(Namespace namespace) {
                return true;
            }
        };

        metadata.dropDb(connectContext, "iceberg_db", true);
    }

    @Test
    public void testFinishSink() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        TIcebergDataFile tIcebergDataFile = new TIcebergDataFile();
        String path = mockedNativeTableA.location() + "/data/data_bucket=0/c.parquet";
        String format = "parquet";
        long recordCount = 10;
        long fileSize = 2000;
        String partitionPath = mockedNativeTableA.location() + "/data/data_bucket=0/";
        List<Long> splitOffsets = Lists.newArrayList(4L);
        tIcebergDataFile.setPath(path);
        tIcebergDataFile.setFormat(format);
        tIcebergDataFile.setRecord_count(recordCount);
        tIcebergDataFile.setSplit_offsets(splitOffsets);
        tIcebergDataFile.setPartition_path(partitionPath);
        tIcebergDataFile.setFile_size_in_bytes(fileSize);
        tIcebergDataFile.setPartition_null_fingerprint("0");

        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);

        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null);

        List<FileScanTask> fileScanTasks = Lists.newArrayList(mockedNativeTableA.newScan().planFiles());
        Assertions.assertEquals(1, fileScanTasks.size());
        FileScanTask task = fileScanTasks.get(0);
        Assertions.assertEquals(0, task.deletes().size());
        DataFile dataFile = task.file();
        Assertions.assertEquals(path, dataFile.path());
        Assertions.assertEquals(format, dataFile.format().name().toLowerCase(Locale.ROOT));
        Assertions.assertEquals(1, dataFile.partition().size());
        Assertions.assertEquals(recordCount, dataFile.recordCount());
        Assertions.assertEquals(fileSize, dataFile.fileSizeInBytes());
        Assertions.assertEquals(4, dataFile.splitOffsets().get(0).longValue());

        tSinkCommitInfo.setIs_overwrite(true);
        recordCount = 22;
        fileSize = 3333;
        tIcebergDataFile.setRecord_count(recordCount);
        tIcebergDataFile.setFile_size_in_bytes(fileSize);
        Map<Integer, Long> valueCounts = new HashMap<>();
        valueCounts.put(1, 111L);
        TIcebergColumnStats columnStats = new TIcebergColumnStats();
        columnStats.setColumn_sizes(new HashMap<>());
        columnStats.setValue_counts(valueCounts);
        columnStats.setNull_value_counts(new HashMap<>());
        columnStats.setLower_bounds(new HashMap<>());
        columnStats.setUpper_bounds(new HashMap<>());
        tIcebergDataFile.setColumn_stats(columnStats);

        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);

        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null);
        mockedNativeTableA.refresh();
        TableScan scan = mockedNativeTableA.newScan().includeColumnStats();
        fileScanTasks = Lists.newArrayList(scan.planFiles());

        Assertions.assertEquals(1, fileScanTasks.size());
        task = fileScanTasks.get(0);
        Assertions.assertEquals(0, task.deletes().size());
        dataFile = task.file();
        Assertions.assertEquals(path, dataFile.path());
        Assertions.assertEquals(format, dataFile.format().name().toLowerCase(Locale.ROOT));
        Assertions.assertEquals(1, dataFile.partition().size());
        Assertions.assertEquals(recordCount, dataFile.recordCount());
        Assertions.assertEquals(fileSize, dataFile.fileSizeInBytes());
        Assertions.assertEquals(4, dataFile.splitOffsets().get(0).longValue());
        Assertions.assertEquals(111L, dataFile.valueCounts().get(1).longValue());
    }

    @Test
    public void testFinishSink2() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableJ, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        TIcebergDataFile tIcebergDataFile = new TIcebergDataFile();
        String path = mockedNativeTableJ.location() + "/data/ts_month=2022-01/c.parquet";
        String format = "parquet";
        long recordCount = 10;
        long fileSize = 2000;
        String partitionPath = mockedNativeTableJ.location() + "/data/ts_month=2022-01/";
        List<Long> splitOffsets = Lists.newArrayList(4L);
        tIcebergDataFile.setPath(path);
        tIcebergDataFile.setFormat(format);
        tIcebergDataFile.setRecord_count(recordCount);
        tIcebergDataFile.setSplit_offsets(splitOffsets);
        tIcebergDataFile.setPartition_path(partitionPath);
        tIcebergDataFile.setFile_size_in_bytes(fileSize);
        tIcebergDataFile.setPartition_null_fingerprint("0");

        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);

        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null);

        List<FileScanTask> fileScanTasks = Lists.newArrayList(mockedNativeTableJ.newScan().planFiles());
        Assertions.assertEquals(1, fileScanTasks.size());
        FileScanTask task = fileScanTasks.get(0);
        Assertions.assertEquals(0, task.deletes().size());
        DataFile dataFile = task.file();
        Assertions.assertEquals(path, dataFile.path());
        Assertions.assertEquals(format, dataFile.format().name().toLowerCase(Locale.ROOT));
        Assertions.assertEquals(1, dataFile.partition().size());
        Assertions.assertEquals(recordCount, dataFile.recordCount());
        Assertions.assertEquals(fileSize, dataFile.fileSizeInBytes());
        Assertions.assertEquals(4, dataFile.splitOffsets().get(0).longValue());

        tSinkCommitInfo.setIs_overwrite(true);
        recordCount = 22;
        fileSize = 3333;
        tIcebergDataFile.setRecord_count(recordCount);
        tIcebergDataFile.setFile_size_in_bytes(fileSize);
        Map<Integer, Long> valueCounts = new HashMap<>();
        valueCounts.put(1, 111L);
        TIcebergColumnStats columnStats = new TIcebergColumnStats();
        columnStats.setColumn_sizes(new HashMap<>());
        columnStats.setValue_counts(valueCounts);
        columnStats.setNull_value_counts(new HashMap<>());
        columnStats.setLower_bounds(new HashMap<>());
        columnStats.setUpper_bounds(new HashMap<>());
        tIcebergDataFile.setColumn_stats(columnStats);

        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);

        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null);
        mockedNativeTableJ.refresh();
        TableScan scan = mockedNativeTableJ.newScan().includeColumnStats();
        fileScanTasks = Lists.newArrayList(scan.planFiles());

        Assertions.assertEquals(1, fileScanTasks.size());
        task = fileScanTasks.get(0);
        Assertions.assertEquals(0, task.deletes().size());
        dataFile = task.file();
        Assertions.assertEquals(path, dataFile.path());
        Assertions.assertEquals(format, dataFile.format().name().toLowerCase(Locale.ROOT));
        Assertions.assertEquals(1, dataFile.partition().size());
        Assertions.assertEquals(recordCount, dataFile.recordCount());
        Assertions.assertEquals(fileSize, dataFile.fileSizeInBytes());
        Assertions.assertEquals(4, dataFile.splitOffsets().get(0).longValue());
        Assertions.assertEquals(111L, dataFile.valueCounts().get(1).longValue());
    }

<<<<<<< HEAD
=======
    private static TSinkCommitInfo appendCommitInfo(org.apache.iceberg.Table nativeTable, String partition) {
        TIcebergDataFile dataFile = new TIcebergDataFile();
        dataFile.setPath(nativeTable.location() + "/data/" + partition + "/c.parquet");
        dataFile.setFormat("parquet");
        dataFile.setRecord_count(10);
        dataFile.setSplit_offsets(Lists.newArrayList(4L));
        dataFile.setPartition_path(nativeTable.location() + "/data/" + partition + "/");
        dataFile.setFile_size_in_bytes(2000);
        dataFile.setPartition_null_fingerprint("0");
        TSinkCommitInfo commitInfo = new TSinkCommitInfo();
        commitInfo.setIs_overwrite(false);
        commitInfo.setIceberg_data_file(dataFile);
        return commitInfo;
    }

    @Test
    public void testFinishSinkInvalidatesOtherFesOnceCommitted() {
        // A commit writes no edit log: the other FEs must drop the pre-commit table before the statement returns
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableJ, Maps.newHashMap());
        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };
        List<TableName> invalidated = new ArrayList<>();
        List<Integer> timeouts = new ArrayList<>();
        List<Boolean> committedWhenInvalidated = new ArrayList<>();
        Snapshot before = mockedNativeTableJ.currentSnapshot();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public void invalidateOthersFeTable(TableName tableName, int timeoutMs) {
                invalidated.add(tableName);
                timeouts.add(timeoutMs);
                mockedNativeTableJ.refresh();
                Snapshot now = mockedNativeTableJ.currentSnapshot();
                committedWhenInvalidated.add(now != null && (before == null || now.snapshotId() != before.snapshotId()));
            }
        };

        metadata.finishSink("iceberg_db", "iceberg_table",
                Lists.newArrayList(appendCommitInfo(mockedNativeTableJ, "ts_month=2022-01")), null);

        Assertions.assertEquals(List.of(new TableName(CATALOG_NAME, "iceberg_db", "iceberg_table")), invalidated);
        Assertions.assertEquals(List.of(Config.external_table_commit_invalidate_other_fe_timeout_ms), timeouts);
        Assertions.assertEquals(List.of(true), committedWhenInvalidated);
    }

    @Test
    public void testFinishSinkDoesNotInvalidateOtherFesWhenCommitIsRefused() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());
        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };
        AtomicInteger invalidations = new AtomicInteger();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public void invalidateOthersFeTable(TableName tableName, int timeoutMs) {
                invalidations.incrementAndGet();
            }
        };
        TSinkCommitInfo eqDelete = appendCommitInfo(mockedNativeTableA, "data_bucket=0");
        eqDelete.getIceberg_data_file().setFile_content(TIcebergFileContent.EQUALITY_DELETES);

        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(eqDelete), null));
        Assertions.assertEquals(0, invalidations.get());
    }

    // What a statement tells the other FEs, in order: the background refresh and the drop it waits for
    private static List<String> recordOtherFeNotifications() {
        List<String> told = new ArrayList<>();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public Future<?> refreshOthersFeTableAsync(TableName tableName, List<String> partitions) {
                told.add("refresh " + tableName.getCatalog() + "." + tableName.getDb() + "." + tableName.getTbl());
                return CompletableFuture.completedFuture(null);
            }

            @Mock
            public void invalidateOthersFeTable(TableName tableName, int timeoutMs) {
                told.add("drop " + tableName.getCatalog() + "." + tableName.getDb() + "." + tableName.getTbl() + "@"
                        + timeoutMs);
            }
        };
        return told;
    }

    private static List<String> notificationsOf(String dbName, String tableName) {
        return List.of("refresh " + CATALOG_NAME + "." + dbName + "." + tableName,
                "drop " + CATALOG_NAME + "." + dbName + "." + tableName + "@"
                        + Config.external_table_commit_invalidate_other_fe_timeout_ms);
    }

    @Test
    public void testFinishSinkTellsOtherFesWhenCommitStateIsUnknown() {
        // The commit may have landed although it reported an unknown state: tell the other FEs, as on success
        TestTables.TestTable stateUnknownTable = TestTables.tableWithCommitSucceedButStateUnknown(tableDir, "tj");
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), stateUnknownTable, Maps.newHashMap());
        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };
        List<String> told = recordOtherFeNotifications();

        StarRocksConnectorException exception = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.finishSink("iceberg_db", "iceberg_table",
                        Lists.newArrayList(appendCommitInfo(stateUnknownTable, "ts_month=2022-01")), null));

        stateUnknownTable.refresh();
        Assertions.assertAll(
                () -> Assertions.assertNotNull(stateUnknownTable.currentSnapshot(), "the commit landed"),
                () -> Assertions.assertTrue(exception.getCause() instanceof CommitStateUnknownException,
                        String.valueOf(exception.getCause())),
                () -> Assertions.assertEquals(notificationsOf("iceberg_db", "iceberg_table"), told));
    }

    @Test
    public void testFinishSinkTellsOtherFesWhenTheCommitQueueLosesTheCommit() {
        // The queue reports an unknown state when it stops waiting (timeout, interrupt) while the commit may still land
        IcebergCommitQueueManager queue = Mockito.mock(IcebergCommitQueueManager.class);
        Mockito.when(queue.isEnabled()).thenReturn(true);
        Mockito.doThrow(new CommitStateUnknownException(new RuntimeException("Commit timeout after 30 seconds")))
                .when(queue).submitCommitAndRethrow(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null, new ConnectorProperties(ConnectorType.ICEBERG),
                new IcebergProcedureRegistry(), queue);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableJ, Maps.newHashMap());
        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };
        List<String> told = recordOtherFeNotifications();

        Assertions.assertThrows(CommitStateUnknownException.class,
                () -> metadata.finishSink("iceberg_db", "iceberg_table",
                        Lists.newArrayList(appendCommitInfo(mockedNativeTableJ, "ts_month=2022-01")), null));

        Assertions.assertEquals(notificationsOf("iceberg_db", "iceberg_table"), told);
    }

    @Test
    public void testFinishSinkKeepsTheFilesOfACommitThatLandedButLostItsResponse() throws IOException {
        // The catalog applied the commit, then the connection reset while the response was read: Iceberg reports a
        // plain RESTException, not CommitStateUnknownException, and the new snapshot references the BE's file
        TestTables.TestTable table = TestTables.tableWithCommitSucceedButThrowing(tableDir, "tj",
                new RESTException("Failed to convert HTTP response body to string"));
        TSinkCommitInfo commitInfo = appendCommitInfo(table, "ts_month=2022-01");
        File written = writtenFile(commitInfo);
        List<String> told = recordOtherFeNotifications();

        StarRocksConnectorException exception = finishSinkFails(table, commitInfo);

        table.refresh();
        Assertions.assertAll(
                () -> Assertions.assertNotNull(table.currentSnapshot(), "the commit landed"),
                () -> Assertions.assertTrue(written.exists(), "a file of the committed snapshot was deleted"),
                () -> Assertions.assertTrue(exception.getCause() instanceof CommitStateUnknownException,
                        String.valueOf(exception.getCause())),
                () -> Assertions.assertEquals(notificationsOf("iceberg_db", "iceberg_table"), told));
    }

    @Test
    public void testFinishSinkDeletesTheFilesWhenTheCatalogRefusesTheCommit() throws IOException {
        // Every attempt is refused with CommitFailedException: nothing landed, so the BE's file is not needed
        TestTables.TestTable table = TestTables.load(tableDir, "tj");
        ((TestTables.TestTableOperations) table.operations()).failCommits(Integer.MAX_VALUE);
        TSinkCommitInfo commitInfo = appendCommitInfo(table, "ts_month=2022-01");
        File written = writtenFile(commitInfo);

        StarRocksConnectorException exception = finishSinkFails(table, commitInfo);

        table.refresh();
        Assertions.assertAll(
                () -> Assertions.assertNull(table.currentSnapshot(), "nothing was committed"),
                () -> Assertions.assertFalse(written.exists(), "the refused commit left its file behind"),
                () -> Assertions.assertTrue(exception.getMessage().contains("Injected failure"), exception.getMessage()));
    }

    @Test
    public void testFinishSinkDeletesTheFilesWhenAnUpgradeToV3DuringThePublishRefusesThem() throws Exception {
        // Staged against format-version-2 metadata; another engine upgrades the table to v3 just before the publish.
        // Replaying the staged RowDelta on the refreshed table, Iceberg refuses the Parquet position delete before
        // anything reaches the catalog: a definite failure, so the file goes and the upgrade is explained.
        String name = "ta_v2_upgraded_during_publish";
        TestTables.TestTable table = create(SCHEMA_A, SPEC_A, name, 2);
        table.newFastAppend().appendFile(FILE_A).commit();
        long snapshotId = table.currentSnapshot().snapshotId();
        File written = new File(table.location() + "/data/data_bucket=0/delete.parquet");
        written.getParentFile().mkdirs();
        Assertions.assertTrue(written.createNewFile());
        new MockUp<BaseTransaction>() {
            @Mock
            public void commitTransaction(Invocation invocation) {
                TestTables.load(tableDir, name).updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit();
                invocation.proceed();
            }
        };

        StarRocksConnectorException exception = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> commitPositionDeleteOfFileA(table, table.spec().specId(), "data_bucket=0/", "0"));

        table.refresh();
        Assertions.assertAll(
                () -> Assertions.assertTrue(exception.getMessage().contains("was upgraded to a newer format version"),
                        exception.getMessage()),
                () -> Assertions.assertFalse(written.exists(), "the refused position delete file was left behind"),
                () -> Assertions.assertEquals(snapshotId, table.currentSnapshot().snapshotId()));
    }

    // The file the BE wrote, on local disk at the path the commit info names
    private static File writtenFile(TSinkCommitInfo commitInfo) throws IOException {
        File file = new File(commitInfo.getIceberg_data_file().getPath());
        file.getParentFile().mkdirs();
        Assertions.assertTrue(file.createNewFile());
        return file;
    }

    // finishSink on the table, without a commit queue; it must fail
    private StarRocksConnectorException finishSinkFails(org.apache.iceberg.Table nativeTable, TSinkCommitInfo commitInfo) {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), nativeTable, Maps.newHashMap());
        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };
        return Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(commitInfo), null));
    }

    @Test
    public void testInvalidateCachedTableDropsTheCachedTable() {
        String dbName = "iceberg_db";
        String tableName = "iceberg_table";
        AtomicInteger catalogGetTableCalls = new AtomicInteger();
        IcebergCatalog icebergCatalog = Mockito.mock(IcebergCatalog.class);
        Mockito.when(icebergCatalog.getTable(Mockito.any(), Mockito.eq(dbName), Mockito.eq(tableName)))
                .thenAnswer(invocation -> {
                    catalogGetTableCalls.incrementAndGet();
                    return mockedNativeTableB;
                });
        Mockito.when(icebergCatalog.getDB(Mockito.any(), Mockito.eq(dbName))).thenReturn(new Database(1, dbName));
        Mockito.when(icebergCatalog.getIcebergCatalogType()).thenReturn(IcebergCatalogType.HIVE_CATALOG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        metadata.getTable(connectContext, dbName, tableName);
        metadata.getTable(connectContext, dbName, tableName);
        Assertions.assertEquals(1, catalogGetTableCalls.get());

        metadata.invalidateCachedTable(dbName, tableName);
        Mockito.verify(icebergCatalog).invalidateTableCache(dbName, tableName);
        metadata.getTable(connectContext, dbName, tableName);
        Assertions.assertEquals(2, catalogGetTableCalls.get());
    }

    // What a statement asks the other FEs to drop, as catalog.db.table@timeoutMs; atCall runs inside the call
    private static List<String> recordOtherFeInvalidations(Runnable atCall) {
        List<String> invalidated = new ArrayList<>();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public void invalidateOthersFeTable(TableName tableName, int timeoutMs) {
                invalidated.add(tableName.getCatalog() + "." + tableName.getDb() + "." + tableName.getTbl() + "@"
                        + timeoutMs);
                atCall.run();
            }
        };
        return invalidated;
    }

    // What a statement asks the other FEs, in call order: the background refresh it dispatches to them, as
    // refreshOf(db, table), and the drop it waits for, as invalidationOf(db, table)
    private static List<String> recordOtherFeRequests() {
        List<String> requests = new ArrayList<>();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public Future<?> refreshOthersFeTableAsync(TableName tableName, List<String> partitionNames) {
                requests.add("refresh " + tableName.getCatalog() + "." + tableName.getDb() + "." + tableName.getTbl());
                return CompletableFuture.completedFuture(null);
            }

            @Mock
            public void invalidateOthersFeTable(TableName tableName, int timeoutMs) {
                requests.add(tableName.getCatalog() + "." + tableName.getDb() + "." + tableName.getTbl() + "@"
                        + timeoutMs);
            }
        };
        return requests;
    }

    private static String refreshOf(String dbName, String tableName) {
        return "refresh " + CATALOG_NAME + "." + dbName + "." + tableName;
    }

    // IcebergMetadata's own cache of the native tables it has loaded
    @SuppressWarnings("unchecked")
    private static Map<TableIdentifier, org.apache.iceberg.Table> cachedNativeTables(IcebergMetadata metadata)
            throws ReflectiveOperationException {
        java.lang.reflect.Field field = IcebergMetadata.class.getDeclaredField("tables");
        field.setAccessible(true);
        return (Map<TableIdentifier, org.apache.iceberg.Table>) field.get(metadata);
    }

    private static void mockCommitInfoFrontend() {
        new MockUp<NodeMgr>() {
            @Mock
            public Frontend getMySelf() {
                return new Frontend(FrontendNodeType.LEADER, "test-fe", "127.0.0.1", 9010);
            }
        };
        new MockUp<Frontend>() {
            @Mock
            public String getFeVersion() {
                return "test-version";
            }
        };
    }

    private static String invalidationOf(String dbName, String tableName) {
        return CATALOG_NAME + "." + dbName + "." + tableName + "@" + Config.external_table_commit_invalidate_other_fe_timeout_ms;
    }

    @Test
    public void testTruncateTableInvalidatesOtherFes() throws Exception {
        // A TRUNCATE writes no edit log: the other FEs must drop the pre-truncate table before the statement returns
        String dbName = "iceberg_db";
        String tableName = "iceberg_table";
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();
        IcebergCatalog icebergCatalog = Mockito.mock(IcebergCatalog.class);
        Mockito.when(icebergCatalog.getTable(Mockito.any(), Mockito.eq(dbName), Mockito.eq(tableName)))
                .thenReturn(mockedNativeTableB);
        Mockito.when(icebergCatalog.getIcebergCatalogType()).thenReturn(IcebergCatalogType.HIVE_CATALOG);
        mockCommitInfoFrontend();
        List<Integer> filesLeftWhenInvalidated = new ArrayList<>();
        List<String> invalidated = recordOtherFeInvalidations(() -> {
            mockedNativeTableB.refresh();
            filesLeftWhenInvalidated.add(Lists.newArrayList(mockedNativeTableB.newScan().planFiles()).size());
        });
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        metadata.truncateTable(new TruncateTableStmt(createTableRef(new TableName(CATALOG_NAME, dbName, tableName))),
                connectContext);

        Assertions.assertEquals(List.of(invalidationOf(dbName, tableName)), invalidated);
        Assertions.assertEquals(List.of(0), filesLeftWhenInvalidated);
    }

    @Test
    public void testExecuteMetadataDeleteInvalidatesOtherFes() throws Exception {
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).appendFile(FILE_B_2).commit();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, INT, "k2", true), ConstantOperator.createInt(2));
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        mockCommitInfoFrontend();
        List<Integer> filesLeftWhenInvalidated = new ArrayList<>();
        List<String> invalidated = recordOtherFeInvalidations(() -> {
            mockedNativeTableB.refresh();
            filesLeftWhenInvalidated.add(Lists.newArrayList(mockedNativeTableB.newScan().planFiles()).size());
        });

        metadata.executeMetadataDelete(icebergTable, predicate, connectContext);

        Assertions.assertEquals(List.of(invalidationOf("iceberg_db", "iceberg_table")), invalidated);
        Assertions.assertEquals(List.of(1), filesLeftWhenInvalidated);
    }

    @Test
    public void testExecuteMetadataDeleteInvalidatesOtherFesWhenCommitStateIsUnknown() throws Exception {
        // The delete may have been applied although the commit reported an unknown state, as in truncateTable
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).appendFile(FILE_B_2).commit();
        TestTables.TestTable stateUnknownTable = TestTables.tableWithCommitSucceedButStateUnknown(tableDir, "tb");
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), stateUnknownTable, Maps.newHashMap());
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, INT, "k2", true), ConstantOperator.createInt(2));
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        mockCommitInfoFrontend();
        AtomicBoolean durationRecorded = new AtomicBoolean(false);
        new MockUp<ConnectorMetricsMgr>() {
            @Mock
            public void increaseDeleteDurationMs(String connectorType, long durationMs, String deleteType) {
                durationRecorded.set(true);
            }
        };
        List<Integer> filesLeftWhenInvalidated = new ArrayList<>();
        List<Boolean> durationRecordedWhenInvalidated = new ArrayList<>();
        List<String> invalidated = recordOtherFeInvalidations(() -> {
            mockedNativeTableB.refresh();
            filesLeftWhenInvalidated.add(Lists.newArrayList(mockedNativeTableB.newScan().planFiles()).size());
            durationRecordedWhenInvalidated.add(durationRecorded.get());
        });

        StarRocksConnectorException exception = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.executeMetadataDelete(icebergTable, predicate, connectContext));

        Assertions.assertTrue(exception.getCause() instanceof CommitStateUnknownException);
        Assertions.assertEquals(List.of(invalidationOf("iceberg_db", "iceberg_table")), invalidated);
        Assertions.assertEquals(List.of(1), filesLeftWhenInvalidated);
        // as on success, the delete duration does not include the wait for the other FEs
        Assertions.assertEquals(List.of(true), durationRecordedWhenInvalidated);
    }

    @Test
    public void testAlterTableDoesNotWaitTwiceForRewriteDataFiles(@Mocked IcebergHiveCatalog icebergHiveCatalog)
            throws StarRocksException {
        // rewrite_data_files commits through finishSink, which already waits for the other FEs
        new MockUp<ConnectorAlterTableExecutor>() {
            @Mock
            public ShowResultSet execute() {
                return null;
            }
        };
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        List<String> invalidated = recordOtherFeInvalidations(() -> {
        });
        TableName tableName = new TableName("db", "tbl");
        AlterTableOperationClause rewrite = new AlterTableOperationClause(NodePosition.ZERO,
                "rewrite_data_files", List.of(), null);
        rewrite.setTableProcedure(RewriteDataFilesProcedure.getInstance());
        AlterTableOperationClause rollback = new AlterTableOperationClause(NodePosition.ZERO,
                "rollback_to_snapshot", List.of(), null);
        rollback.setTableProcedure(RollbackToSnapshotProcedure.getInstance());

        metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName),
                Lists.newArrayList(rewrite)));
        Assertions.assertEquals(List.of(), invalidated);

        metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName),
                Lists.newArrayList(rollback)));
        Assertions.assertEquals(List.of(invalidationOf("db", "tbl")), invalidated);
    }

    @Test
    public void testAlterTableInvalidatesOtherFesOnceApplied(@Mocked IcebergHiveCatalog icebergHiveCatalog)
            throws StarRocksException {
        // Schema changes, branches, tags and table procedures (rollback, expire snapshots, ...) go through here
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        List<String> invalidated = recordOtherFeInvalidations(() -> {
        });
        TableName tableName = new TableName("db", "tbl");

        // a column that must be nullable is refused before anything is changed
        ColumnDef notNull = new ColumnDef("c0", new TypeDef(TypeFactory.createType(PrimitiveType.INT)), false);
        AlterTableStmt refused = new AlterTableStmt(createTableRef(tableName),
                Lists.newArrayList(new AddColumnClause(notNull, null, null, new HashMap<>())));
        Assertions.assertThrows(DdlException.class, () -> metadata.alterTable(new ConnectContext(), refused));
        Assertions.assertEquals(List.of(), invalidated);

        ColumnDef added = new ColumnDef("c1", new TypeDef(TypeFactory.createType(PrimitiveType.INT)), true);
        metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName),
                Lists.newArrayList(new AddColumnClause(added, null, null, new HashMap<>()))));
        Assertions.assertEquals(List.of(invalidationOf("db", "tbl")), invalidated);
    }

    @Test
    public void testAlterTableRenameInvalidatesBothNamesOnOtherFes(@Mocked IcebergHiveCatalog icebergHiveCatalog)
            throws Exception {
        // This FE or a peer may still cache a table that had the new name before, dropped by another engine. The
        // peers get the background refresh of both names too, for when the wait misses them or is turned off.
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        Map<TableIdentifier, org.apache.iceberg.Table> cached = cachedNativeTables(metadata);
        cached.put(TableIdentifier.of("db", "newTbl"), mockedNativeTableA);
        List<String> requests = recordOtherFeRequests();

        metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(new TableName("db", "tbl")),
                Lists.newArrayList(new TableRenameClause("newTbl"))));

        Assertions.assertAll(
                () -> Assertions.assertFalse(cached.containsKey(TableIdentifier.of("db", "newTbl"))),
                () -> Assertions.assertEquals(List.of(refreshOf("db", "tbl"), invalidationOf("db", "tbl"),
                        refreshOf("db", "newTbl"), invalidationOf("db", "newTbl")), requests));
    }

    @Test
    public void testAlterTableRenameThatFailsDropsBothNames(@Mocked IcebergHiveCatalog icebergHiveCatalog)
            throws Exception {
        // The rename may have landed although the statement fails: what this FE or a peer caches under either name
        // can be stale. A rename is no commit, so nothing reports that as an unknown state: a REST catalog that
        // applied it and answered 5xx fails the call with a RESTException, wrapped as IcebergRESTCatalog does
        AtomicReference<RuntimeException> failure = new AtomicReference<>();
        new MockUp<ConnectorAlterTableExecutor>() {
            @Mock
            public ShowResultSet execute() {
                throw failure.get();
            }
        };
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        Map<TableIdentifier, org.apache.iceberg.Table> cached = cachedNativeTables(metadata);
        List<String> requests = recordOtherFeRequests();
        AlterTableStmt rename = new AlterTableStmt(createTableRef(new TableName("db", "tbl")),
                Lists.newArrayList(new TableRenameClause("newTbl")));

        for (RuntimeException renameFailure : List.of(
                new CommitStateUnknownException(new RuntimeException("503 from the catalog")),
                new StarRocksConnectorException("Failed to rename table using REST Catalog",
                        new RESTException("Server error: %s", "503 Service Unavailable")))) {
            failure.set(renameFailure);
            requests.clear();
            cached.put(TableIdentifier.of("db", "tbl"), mockedNativeTableA);
            cached.put(TableIdentifier.of("db", "newTbl"), mockedNativeTableA);

            Assertions.assertSame(renameFailure, Assertions.assertThrows(RuntimeException.class,
                    () -> metadata.alterTable(new ConnectContext(), rename)));

            Assertions.assertAll(renameFailure.toString(),
                    () -> Assertions.assertFalse(cached.containsKey(TableIdentifier.of("db", "tbl"))),
                    () -> Assertions.assertFalse(cached.containsKey(TableIdentifier.of("db", "newTbl"))),
                    () -> Assertions.assertEquals(List.of(refreshOf("db", "tbl"), invalidationOf("db", "tbl"),
                            refreshOf("db", "newTbl"), invalidationOf("db", "newTbl")), requests));
        }
    }

    @Test
    public void testAlterTableLooksForAnUnknownCommitStateInTheCauseChain(
            @Mocked IcebergHiveCatalog icebergHiveCatalog) throws Exception {
        // A wrapped unknown state drops the cached table too, a failure known not to be applied does not. Either way
        // the statement fails with the exception it got, also when that exception's causes form a loop.
        AtomicReference<RuntimeException> failure = new AtomicReference<>();
        new MockUp<ConnectorAlterTableExecutor>() {
            @Mock
            public ShowResultSet execute() {
                throw failure.get();
            }
        };
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        Map<TableIdentifier, org.apache.iceberg.Table> cached = cachedNativeTables(metadata);
        List<String> requests = recordOtherFeRequests();
        ColumnDef added = new ColumnDef("c1", new TypeDef(TypeFactory.createType(PrimitiveType.INT)), true);
        AlterTableStmt stmt = new AlterTableStmt(createTableRef(new TableName("db", "tbl")),
                Lists.newArrayList(new AddColumnClause(added, null, null, new HashMap<>())));
        RuntimeException first = new RuntimeException("first");
        RuntimeException loop = new RuntimeException("second", first);
        first.initCause(loop);

        RuntimeException wrapped = new StarRocksConnectorException("Failed to alter table",
                new CommitStateUnknownException(new RuntimeException("503 from the catalog")));
        failure.set(wrapped);
        cached.put(TableIdentifier.of("db", "tbl"), mockedNativeTableA);
        Assertions.assertSame(wrapped, Assertions.assertThrows(RuntimeException.class,
                () -> metadata.alterTable(new ConnectContext(), stmt)));
        Assertions.assertFalse(cached.containsKey(TableIdentifier.of("db", "tbl")));
        Assertions.assertEquals(List.of(refreshOf("db", "tbl"), invalidationOf("db", "tbl")), requests);

        for (RuntimeException otherFailure : List.of(new CommitFailedException("Commit conflict"), loop)) {
            requests.clear();
            failure.set(otherFailure);
            cached.put(TableIdentifier.of("db", "tbl"), mockedNativeTableA);
            Assertions.assertSame(otherFailure, Assertions.assertThrows(RuntimeException.class,
                    () -> metadata.alterTable(new ConnectContext(), stmt)));
            Assertions.assertTrue(cached.containsKey(TableIdentifier.of("db", "tbl")), otherFailure.toString());
            Assertions.assertEquals(List.of(), requests, otherFailure.toString());
        }
    }

    @Test
    public void testAlterTableInvalidatesCachesWhenCommitStateIsUnknown() throws Exception {
        // The ALTER may have been applied although its commit reported an unknown state, as in truncateTable
        String dbName = "iceberg_db";
        String tableName = "iceberg_table";
        TestTables.TestTable stateUnknownTable = TestTables.tableWithCommitSucceedButStateUnknown(tableDir, "tb");
        IcebergCatalog icebergCatalog = Mockito.mock(IcebergCatalog.class);
        Mockito.when(icebergCatalog.getTable(Mockito.any(), Mockito.eq(dbName), Mockito.eq(tableName)))
                .thenReturn(stateUnknownTable);
        Mockito.when(icebergCatalog.getIcebergCatalogType()).thenReturn(IcebergCatalogType.HIVE_CATALOG);
        List<String> requests = recordOtherFeRequests();
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        Map<TableIdentifier, org.apache.iceberg.Table> cached = cachedNativeTables(metadata);
        cached.put(TableIdentifier.of(dbName, tableName), stateUnknownTable);

        ColumnDef added = new ColumnDef("c1", new TypeDef(TypeFactory.createType(PrimitiveType.INT)), true);
        AlterTableStmt stmt = new AlterTableStmt(createTableRef(new TableName(CATALOG_NAME, dbName, tableName)),
                Lists.newArrayList(new AddColumnClause(added, null, null, new HashMap<>())));
        Exception exception = Assertions.assertThrows(Exception.class, () -> metadata.alterTable(connectContext, stmt));

        stateUnknownTable.refresh();
        Assertions.assertAll(
                () -> Assertions.assertTrue(exception instanceof CommitStateUnknownException
                        || exception.getCause() instanceof CommitStateUnknownException, exception.toString()),
                () -> Assertions.assertNotNull(stateUnknownTable.schema().findField("c1"), "the ALTER was applied"),
                () -> Assertions.assertFalse(cached.containsKey(TableIdentifier.of(dbName, tableName))),
                () -> Mockito.verify(icebergCatalog).invalidateTableCache(dbName, tableName),
                () -> Mockito.verify(icebergCatalog).invalidatePartitionCache(dbName, tableName),
                () -> Assertions.assertEquals(List.of(refreshOf(dbName, tableName), invalidationOf(dbName, tableName)),
                        requests));
    }

    @Test
    public void testDropTableInvalidatesOtherFes() {
        // Otherwise the other FEs keep serving the dropped table, also to a query of a table re-created under its name
        String dbName = "iceberg_db";
        String tableName = "iceberg_table";
        IcebergCatalog icebergCatalog = Mockito.mock(IcebergCatalog.class);
        Mockito.when(icebergCatalog.getTable(Mockito.any(), Mockito.eq(dbName), Mockito.eq(tableName)))
                .thenReturn(mockedNativeTableB);
        Mockito.when(icebergCatalog.getDB(Mockito.any(), Mockito.eq(dbName))).thenReturn(new Database(1, dbName));
        Mockito.when(icebergCatalog.getIcebergCatalogType()).thenReturn(IcebergCatalogType.HIVE_CATALOG);
        new MockUp<StatisticUtils>() {
            @Mock
            public void dropStatisticsAfterDropTable(Table table) {
            }
        };
        List<Long> dropsWhenInvalidated = new ArrayList<>();
        List<String> invalidated = recordOtherFeInvalidations(() -> dropsWhenInvalidated.add(
                Mockito.mockingDetails(icebergCatalog).getInvocations().stream()
                        .filter(invocation -> invocation.getMethod().getName().equals("dropTable")).count()));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        metadata.dropTable(connectContext, new DropTableStmt(false,
                createTableRef(new TableName(CATALOG_NAME, dbName, tableName)), true));

        Mockito.verify(icebergCatalog).dropTable(Mockito.any(), Mockito.eq(dbName), Mockito.eq(tableName),
                Mockito.eq(true));
        Assertions.assertEquals(List.of(invalidationOf(dbName, tableName)), invalidated);
        Assertions.assertEquals(List.of(1L), dropsWhenInvalidated);
    }

>>>>>>> 5498d57 ([BugFix] Keep Iceberg data files when a commit may have landed (#87997))
    // End-to-end regression for the decimal manifest bound encoding bug: BE reports raw, fixed-width
    // Parquet statistics (little-endian INT32/INT64 for decimal32/64, sign-extended 16-byte
    // FIXED_LEN_BYTE_ARRAY for decimal128) exactly as it does in production; this drives them through the
    // real commit path (IcebergMetadata.finishSink -> IcebergApiConverter.buildDataFileMetrics -> a real
    // Iceberg append/commit) and reads the committed DataFile back from a real manifest via
    // TableScan#includeColumnStats, so it fails the same way a strict REST catalog (e.g. Unity Catalog)
    // would if the bounds were not minimally encoded per spec Appendix D.
    @Test
    public void testFinishSinkDecimalManifestBoundsAreSpecCompliant() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableDecimal, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        // decimal(9,2) -> decimal32, physical type INT32
        long d32Lower = -12345L;
        long d32Upper = 123456L;
        // decimal(18,5) -> decimal64, physical type INT64
        long d64Lower = 150000L;
        long d64Upper = 999999999999L;
        // decimal(38,5) -> decimal128, physical type FIXED_LEN_BYTE_ARRAY(16); values match the
        // 1.50000 / 2.50000 case from the reported Unity Catalog commit failure.
        long d128Lower = 150000L;
        long d128Upper = 250000L;

        Map<Integer, ByteBuffer> lowerBounds = new HashMap<>();
        Map<Integer, ByteBuffer> upperBounds = new HashMap<>();
        lowerBounds.put(2, rawLittleEndianStat(d32Lower, 4));
        upperBounds.put(2, rawLittleEndianStat(d32Upper, 4));
        lowerBounds.put(3, rawLittleEndianStat(d64Lower, 8));
        upperBounds.put(3, rawLittleEndianStat(d64Upper, 8));
        lowerBounds.put(4, rawPaddedBigEndianStat(d128Lower, 16));
        upperBounds.put(4, rawPaddedBigEndianStat(d128Upper, 16));

        TIcebergColumnStats columnStats = new TIcebergColumnStats();
        columnStats.setColumn_sizes(new HashMap<>());
        columnStats.setValue_counts(new HashMap<>());
        columnStats.setNull_value_counts(new HashMap<>());
        columnStats.setLower_bounds(lowerBounds);
        columnStats.setUpper_bounds(upperBounds);

        TIcebergDataFile tIcebergDataFile = new TIcebergDataFile();
        tIcebergDataFile.setPath(mockedNativeTableDecimal.location() + "/data/decimal-bounds.parquet");
        tIcebergDataFile.setFormat("parquet");
        tIcebergDataFile.setRecord_count(2);
        tIcebergDataFile.setFile_size_in_bytes(1000);
        tIcebergDataFile.setColumn_stats(columnStats);

        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);

        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null);
        mockedNativeTableDecimal.refresh();

        TableScan scan = mockedNativeTableDecimal.newScan().includeColumnStats();
        List<FileScanTask> fileScanTasks = Lists.newArrayList(scan.planFiles());
        Assertions.assertEquals(1, fileScanTasks.size());
        DataFile committed = fileScanTasks.get(0).file();

        assertMinimalDecimalBound(committed.lowerBounds().get(2), 9, 2, d32Lower);
        assertMinimalDecimalBound(committed.upperBounds().get(2), 9, 2, d32Upper);
        assertMinimalDecimalBound(committed.lowerBounds().get(3), 18, 5, d64Lower);
        assertMinimalDecimalBound(committed.upperBounds().get(3), 18, 5, d64Upper);
        assertMinimalDecimalBound(committed.lowerBounds().get(4), 38, 5, d128Lower);
        assertMinimalDecimalBound(committed.upperBounds().get(4), 38, 5, d128Upper);
    }

    // Mimics ParquetFileWriter::_statistics' EncodeMin/EncodeMax for decimal32/decimal64: the raw
    // native-endian (little-endian) fixed-width Parquet INT32/INT64 physical statistic.
    private static ByteBuffer rawLittleEndianStat(long unscaledValue, int width) {
        ByteBuffer buf = ByteBuffer.allocate(width).order(ByteOrder.LITTLE_ENDIAN);
        if (width == 4) {
            buf.putInt((int) unscaledValue);
        } else {
            buf.putLong(unscaledValue);
        }
        buf.flip();
        return buf;
    }

    // Mimics ParquetFileWriter::_statistics' EncodeMin/EncodeMax for decimal128: the raw, sign-extended,
    // fixed-width big-endian Parquet FIXED_LEN_BYTE_ARRAY physical statistic.
    private static ByteBuffer rawPaddedBigEndianStat(long unscaledValue, int width) {
        byte[] minimal = BigInteger.valueOf(unscaledValue).toByteArray();
        byte[] padded = new byte[width];
        Arrays.fill(padded, (byte) (unscaledValue < 0 ? 0xFF : 0x00));
        System.arraycopy(minimal, 0, padded, width - minimal.length, minimal.length);
        return ByteBuffer.wrap(padded);
    }

    // Asserts a committed Iceberg manifest decimal bound follows spec Appendix D: the unscaled value as
    // two's-complement big-endian binary using the minimum number of bytes, and decodes to the right value.
    private static void assertMinimalDecimalBound(ByteBuffer bound, int precision, int scale, long expectedUnscaled) {
        Assertions.assertNotNull(bound);
        byte[] expectedMinimal = BigInteger.valueOf(expectedUnscaled).toByteArray();
        byte[] actual = new byte[bound.remaining()];
        bound.duplicate().get(actual);
        Assertions.assertArrayEquals(expectedMinimal, actual,
                "decimal(" + precision + "," + scale + ") bound must use the minimum number of bytes");
        BigDecimal decoded = (BigDecimal) Conversions.fromByteBuffer(Types.DecimalType.of(precision, scale), bound);
        Assertions.assertEquals(new BigDecimal(BigInteger.valueOf(expectedUnscaled), scale), decoded);
    }

    @Test
    public void testFinishSink3() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableJ, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        TIcebergDataFile tIcebergDataFile = new TIcebergDataFile();
        String path = mockedNativeTableJ.location() + "/data/ts_month=2022-01/c.parquet";
        String format = "parquet";
        long recordCount = 10;
        long fileSize = 2000;
        String partitionPath = mockedNativeTableJ.location() + "/data/ts_month=2022-01/";
        List<Long> splitOffsets = Lists.newArrayList(4L);
        tIcebergDataFile.setPath(path);
        tIcebergDataFile.setFormat(format);
        tIcebergDataFile.setRecord_count(recordCount);
        tIcebergDataFile.setSplit_offsets(splitOffsets);
        tIcebergDataFile.setPartition_path(partitionPath);
        tIcebergDataFile.setFile_size_in_bytes(fileSize);
        tIcebergDataFile.setPartition_null_fingerprint("1234124");

        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);

        ExceptionChecker.expectThrowsWithMsg(InternalError.class,
                "Invalid partition and fingerprint size",
                () -> metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null));

    }

    @Test
    public void testFinishSink4() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableF, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        TIcebergDataFile tIcebergDataFile = new TIcebergDataFile();
        String path = mockedNativeTableF.location() + "/data/dt_day=2022-01-02/c.parquet";
        String format = "parquet";
        long recordCount = 10;
        long fileSize = 2000;
        String partitionPath = mockedNativeTableF.location() + "/data/dt_day=2022-01-02/";
        List<Long> splitOffsets = Lists.newArrayList(4L);
        tIcebergDataFile.setPath(path);
        tIcebergDataFile.setFormat(format);
        tIcebergDataFile.setRecord_count(recordCount);
        tIcebergDataFile.setSplit_offsets(splitOffsets);
        tIcebergDataFile.setPartition_path(partitionPath);
        tIcebergDataFile.setFile_size_in_bytes(fileSize);
        tIcebergDataFile.setPartition_null_fingerprint("0");

        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);
        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null);
    }

    @Test
    public void testFinishSink5() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableD, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        TIcebergDataFile tIcebergDataFile = new TIcebergDataFile();
        String path = mockedNativeTableD.location() + "/data/ts_hour=2022-01-02-11/c.parquet";
        String format = "parquet";
        long recordCount = 10;
        long fileSize = 2000;
        String partitionPath = mockedNativeTableD.location() + "/data/ts_hour=2022-01-02-11/";
        List<Long> splitOffsets = Lists.newArrayList(4L);
        tIcebergDataFile.setPath(path);
        tIcebergDataFile.setFormat(format);
        tIcebergDataFile.setRecord_count(recordCount);
        tIcebergDataFile.setSplit_offsets(splitOffsets);
        tIcebergDataFile.setPartition_path(partitionPath);
        tIcebergDataFile.setFile_size_in_bytes(fileSize);
        tIcebergDataFile.setPartition_null_fingerprint("0");

        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);
        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null);
        tIcebergDataFile.setPartition_null_fingerprint("1");
        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null);
    }

    @Test
    public void testFinishSink6() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableK, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        TIcebergDataFile tIcebergDataFile = new TIcebergDataFile();
        String path = mockedNativeTableK.location() + "/data/ts_year=2022/c.parquet";
        String format = "parquet";
        long recordCount = 10;
        long fileSize = 2000;
        String partitionPath = mockedNativeTableK.location() + "/data/ts_year=2022/";
        List<Long> splitOffsets = Lists.newArrayList(4L);
        tIcebergDataFile.setPath(path);
        tIcebergDataFile.setFormat(format);
        tIcebergDataFile.setRecord_count(recordCount);
        tIcebergDataFile.setSplit_offsets(splitOffsets);
        tIcebergDataFile.setPartition_path(partitionPath);
        tIcebergDataFile.setFile_size_in_bytes(fileSize);
        tIcebergDataFile.setPartition_null_fingerprint("0");

        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);
        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null);
        tIcebergDataFile.setPartition_null_fingerprint("1");
        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null);
    }

    @Test
    public void testFinishSinkWithCommitFailed(@Mocked IcebergMetadata.Append append) throws IOException {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        new Expectations(append) {
            {
                append.commit();
                result = new Exception("commit failed");
                minTimes = 0;

                append.addFile((DataFile) any);
                result = null;
                minTimes = 0;
            }
        };

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;

                metadata.getBatchWrite((Transaction) any, anyBoolean, anyBoolean);
                result = append;
                minTimes = 0;
            }
        };

        File fakeFile = File.createTempFile("junit", null, temp);
        fakeFile.createNewFile();
        Assertions.assertTrue(fakeFile.exists());
        String path = fakeFile.getPath();
        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        TIcebergDataFile tIcebergDataFile = new TIcebergDataFile();
        String format = "parquet";
        long recordCount = 10;
        long fileSize = 2000;
        String partitionPath = mockedNativeTableA.location() + "/data/data_bucket=0/";
        List<Long> splitOffsets = Lists.newArrayList(4L);
        tIcebergDataFile.setPath(path);
        tIcebergDataFile.setFormat(format);
        tIcebergDataFile.setRecord_count(recordCount);
        tIcebergDataFile.setSplit_offsets(splitOffsets);
        tIcebergDataFile.setPartition_path(partitionPath);
        tIcebergDataFile.setFile_size_in_bytes(fileSize);

        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);

        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "commit failed",
                () -> metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null));
        Assertions.assertFalse(fakeFile.exists());
    }

    @Test
    public void testGetRemoteFile() throws IOException {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("k2", INT));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, mockedNativeTableB, Maps.newHashMap());

        mockedNativeTableB.newAppend().appendFile(FILE_B_1).appendFile(FILE_B_2).commit();
        mockedNativeTableB.refresh();

        long snapshotId = mockedNativeTableB.currentSnapshot().snapshotId();
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.GE,
                new ColumnRefOperator(1, INT, "k2", true), ConstantOperator.createInt(1));
        List<RemoteFileInfo> res = metadata.getRemoteFiles(icebergTable,
                GetRemoteFilesParams.newBuilder().setTableVersionRange(TableVersionRange.withEnd(Optional.of(snapshotId)))
                        .setPredicate(predicate).setFieldNames(Lists.newArrayList()).setLimit(10).build());
        Assertions.assertEquals(7, res.stream()
                .map(f -> (IcebergRemoteFileInfo) f)
                .map(fileInfo -> fileInfo.getFileScanTask().file().recordCount()).reduce(0L, Long::sum), 0.001);

        StarRocksAssert starRocksAssert = new StarRocksAssert();
        starRocksAssert.getCtx().getSessionVariable().setEnablePruneIcebergManifest(true);
        mockedNativeTableB.refresh();
        snapshotId = mockedNativeTableB.currentSnapshot().snapshotId();
        predicate = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, INT, "k2", true), ConstantOperator.createInt(2));
        res = metadata.getRemoteFiles(icebergTable,
                GetRemoteFilesParams.newBuilder().setTableVersionRange(TableVersionRange.withEnd(Optional.of(snapshotId)))
                        .setPredicate(predicate).setFieldNames(Lists.newArrayList()).setLimit(10).build());
        Assertions.assertEquals(1, res.size());
        Assertions.assertEquals(3, ((IcebergRemoteFileInfo) res.get(0)).getFileScanTask().file().recordCount());

        PredicateSearchKey filter = PredicateSearchKey.of("db", "table", emptyParams);
        Assertions.assertEquals(
                "Filter{databaseName='db', tableName='table', snapshotId=1, predicate=true, enableColumnStats=false}",
                filter.toString());
    }

    @Test
    public void testGetTableStatistics() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES,
                new ConnectorProperties(ConnectorType.ICEBERG,
                        Map.of(ConnectorProperties.ENABLE_GET_STATS_FROM_EXTERNAL_METADATA, "true")));
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).appendFile(FILE_A_1).commit();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());
        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<ColumnRefOperator, Column>();
        ColumnRefOperator columnRefOperator1 = new ColumnRefOperator(3, Type.INT, "id", true);
        ColumnRefOperator columnRefOperator2 = new ColumnRefOperator(4, Type.STRING, "data", true);
        colRefToColumnMetaMap.put(columnRefOperator1, new Column("id", Type.INT));
        colRefToColumnMetaMap.put(columnRefOperator2, new Column("data", Type.STRING));
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        Assertions.assertFalse(context.getSessionVariable().enableIcebergColumnStatistics());
        Assertions.assertTrue(context.getSessionVariable().enableReadIcebergPuffinNdv());
        TableVersionRange versionRange = TableVersionRange.withEnd(Optional.of(
                mockedNativeTableA.currentSnapshot().snapshotId()));
        Statistics statistics = metadata.getTableStatistics(
                context, icebergTable, colRefToColumnMetaMap, null, null, -1, versionRange);
        Assertions.assertEquals(4.0, statistics.getOutputRowCount(), 0.001);
        Assertions.assertEquals(2, statistics.getColumnStatistics().size());
        Assertions.assertTrue(statistics.getColumnStatistic(columnRefOperator1).isUnknown());
        Assertions.assertTrue(statistics.getColumnStatistic(columnRefOperator2).isUnknown());
    }

    @Test
    public void testGetTableStatisticsManifestPrunedKeepsIncrementalDelivery() throws Exception {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES,
                new ConnectorProperties(ConnectorType.ICEBERG,
                        Map.of(ConnectorProperties.ENABLE_GET_STATS_FROM_EXTERNAL_METADATA, "true")));
        // Two separate commits => two data manifests. Manifest-pruned row count must sum across manifests
        // (FILE_A=2 + FILE_A_2=2 = 4).
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        mockedNativeTableA.newFastAppend().appendFile(FILE_A_2).commit();
        mockedNativeTableA.refresh();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());
        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<ColumnRefOperator, Column>();
        ColumnRefOperator columnRefOperator1 = new ColumnRefOperator(3, Type.INT, "id", true);
        colRefToColumnMetaMap.put(columnRefOperator1, new Column("id", Type.INT));
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        Assertions.assertFalse(context.getSessionVariable().enableIcebergColumnStatistics());
        TableVersionRange versionRange = TableVersionRange.withEnd(Optional.of(
                mockedNativeTableA.currentSnapshot().snapshotId()));
        Statistics statistics = metadata.getTableStatistics(
                context, icebergTable, colRefToColumnMetaMap, null, null, -1, versionRange);
        Assertions.assertEquals(4.0, statistics.getOutputRowCount(), 0.001);

        // The default (manifest-pruned) path must NOT enumerate DataFiles, i.e. it must not pre-populate
        // splitTasks. Otherwise getRemoteFilesAsync would replay an eager full list and incremental scan
        // range delivery would be defeated.
        java.lang.reflect.Field splitTasksField = IcebergMetadata.class.getDeclaredField("splitTasks");
        splitTasksField.setAccessible(true);
        Map<?, ?> splitTasks = (Map<?, ?>) splitTasksField.get(metadata);
        Assertions.assertTrue(splitTasks.isEmpty());
    }

    @Test
    public void testGetTableStatisticsWithColumnStats() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("k2", INT));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES,
                new ConnectorProperties(ConnectorType.ICEBERG,
                        Map.of(ConnectorProperties.ENABLE_GET_STATS_FROM_EXTERNAL_METADATA, "true")));
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_3).commit();
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_4).commit();
        mockedNativeTableB.refresh();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableB, Maps.newHashMap());
        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<ColumnRefOperator, Column>();
        ColumnRefOperator columnRefOperator1 = new ColumnRefOperator(3, Type.INT, "k1", true);
        ColumnRefOperator columnRefOperator2 = new ColumnRefOperator(4, INT, "k2", true);
        colRefToColumnMetaMap.put(columnRefOperator1, new Column("k1", Type.INT));
        colRefToColumnMetaMap.put(columnRefOperator2, new Column("k2", Type.INT));
        new ConnectContext().setThreadLocalInfo();
        ConnectContext.get().getSessionVariable().setEnableIcebergColumnStatistics(true);
        TableVersionRange versionRange = TableVersionRange.withEnd(Optional.of(
                mockedNativeTableB.currentSnapshot().snapshotId()));
        Statistics statistics = metadata.getTableStatistics(
                OptimizerFactory.mockContext(ConnectContext.get(), null),
                icebergTable, colRefToColumnMetaMap, null, null, -1, versionRange);
        Assertions.assertEquals(4.0, statistics.getOutputRowCount(), 0.001);
        Assertions.assertEquals(2, statistics.getColumnStatistics().size());
        Assertions.assertTrue(statistics.getColumnStatistic(columnRefOperator1).isUnknown());
        ColumnStatistic columnStatistic = statistics.getColumnStatistic(columnRefOperator1);
        Assertions.assertEquals(1.0, columnStatistic.getMinValue(), 0.001);
        Assertions.assertEquals(2.0, columnStatistic.getMaxValue(), 0.001);
        Assertions.assertEquals(0, columnStatistic.getNullsFraction(), 0.001);

        Assertions.assertFalse(statistics.getColumnStatistic(columnRefOperator2).isUnknown());
    }

    @Test
    public void testPartitionPrune() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("id", INT), new Column("data", STRING));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableA, Maps.newHashMap());
        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<ColumnRefOperator, Column>();
        ColumnRefOperator columnRefOperator1 = new ColumnRefOperator(3, Type.INT, "id", true);
        ColumnRefOperator columnRefOperator2 = new ColumnRefOperator(4, Type.STRING, "data", true);
        colRefToColumnMetaMap.put(columnRefOperator1, new Column("id", Type.INT));
        colRefToColumnMetaMap.put(columnRefOperator2, new Column("data", Type.STRING));
        new ConnectContext().setThreadLocalInfo();

        TableVersionRange version = TableVersionRange.withEnd(Optional.of(
                mockedNativeTableA.currentSnapshot().snapshotId()));
        List<PartitionKey> partitionKeys = metadata.getPrunedPartitions(icebergTable, null, 1, version);
        Assertions.assertEquals(1, partitionKeys.size());
        Assertions.assertTrue(partitionKeys.get(0) instanceof IcebergPartitionKey);
        IcebergPartitionKey partitionKey = (IcebergPartitionKey) partitionKeys.get(0);
        Assertions.assertEquals("types: [INT]; keys: [0]; ", partitionKey.toString());

        mockedNativeTableA.newFastAppend().appendFile(FILE_A_2).commit();
        mockedNativeTableA.refresh();
        icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableA, Maps.newHashMap());
        TableVersionRange versionRange = TableVersionRange.withEnd(Optional.of(
                mockedNativeTableA.currentSnapshot().snapshotId()));
        partitionKeys = metadata.getPrunedPartitions(icebergTable, null, 100, versionRange);
        Assertions.assertEquals(2, partitionKeys.size());
    }

    @Test
    public void testPruneNullPartition() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("dt", DATE));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableI, Maps.newHashMap());

        org.apache.iceberg.PartitionKey partitionKey = new org.apache.iceberg.PartitionKey(SPEC_F_1, SCHEMA_F);
        partitionKey.set(0, null);
        DataFile tsDataFiles = DataFiles.builder(SPEC_F_1)
                .withPath("/path/to/data-f1.parquet")
                .withFileSizeInBytes(20)
                .withPartition(partitionKey)
                .withRecordCount(2)
                .build();
        mockedNativeTableI.newAppend().appendFile(tsDataFiles).commit();
        mockedNativeTableI.refresh();
        TableVersionRange versionRange = TableVersionRange.withEnd(Optional.of(
                mockedNativeTableI.currentSnapshot().snapshotId()));
        List<PartitionKey> partitionKeys = metadata.getPrunedPartitions(icebergTable, null, -1, versionRange);
        Assertions.assertTrue(partitionKeys.get(0).getKeys().get(0) instanceof NullLiteral);
    }

    @Test
    public void testPartitionPruneWithDuplicated() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("id", INT), new Column("data", STRING));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).appendFile(FILE_A_1).commit();
        mockedNativeTableA.refresh();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableA, Maps.newHashMap());
        TableVersionRange versionRange = TableVersionRange.withEnd(Optional.of(
                mockedNativeTableA.currentSnapshot().snapshotId()));
        List<PartitionKey> partitionKeys = metadata.getPrunedPartitions(icebergTable, null, 1, versionRange);
        Assertions.assertEquals(1, partitionKeys.size());
        Assertions.assertTrue(partitionKeys.get(0) instanceof IcebergPartitionKey);
        PartitionKey partitionKey = partitionKeys.get(0);
        Assertions.assertEquals("types: [INT]; keys: [0]; ", partitionKey.toString());
    }

    @Test
    public void testGetRepeatedTableStats() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES,
                new ConnectorProperties(ConnectorType.ICEBERG,
                        Map.of(ConnectorProperties.ENABLE_GET_STATS_FROM_EXTERNAL_METADATA, "true")));
        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<ColumnRefOperator, Column>();
        ColumnRefOperator columnRefOperator1 = new ColumnRefOperator(3, Type.INT, "id", true);
        ColumnRefOperator columnRefOperator2 = new ColumnRefOperator(4, Type.STRING, "data", true);
        colRefToColumnMetaMap.put(columnRefOperator1, new Column("id", Type.INT));
        colRefToColumnMetaMap.put(columnRefOperator2, new Column("data", Type.STRING));
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        mockedNativeTableA.refresh();

        new ConnectContext().setThreadLocalInfo();
        OptimizerContext context = OptimizerFactory.mockContext(ConnectContext.get(), new ColumnRefFactory());
        context.getSessionVariable().setEnableIcebergColumnStatistics(true);

        TableVersionRange version = TableVersionRange.withEnd(Optional.of(
                mockedNativeTableA.currentSnapshot().snapshotId()));
        Statistics statistics = metadata.getTableStatistics(context, icebergTable,
                colRefToColumnMetaMap, null, null, -1, version);
        Assertions.assertEquals(2.0, statistics.getOutputRowCount(), 0.001);
    }

    @Test
    public void testTimeStampIdentityPartitionPrune() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("ts", DATETIME));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableE, Maps.newHashMap());

        org.apache.iceberg.PartitionKey partitionKey = new org.apache.iceberg.PartitionKey(SPEC_D_1, SCHEMA_D);
        partitionKey.set(0, 1698608756000000L);
        DataFile tsDataFiles =
                DataFiles.builder(SPEC_D_1)
                        .withPath("/path/to/data-b4.parquet")
                        .withFileSizeInBytes(20)
                        .withPartition(partitionKey)
                        .withRecordCount(2)
                        .build();
        mockedNativeTableE.newAppend().appendFile(tsDataFiles).commit();
        mockedNativeTableE.refresh();
        TableVersionRange version = TableVersionRange.withEnd(Optional.of(
                mockedNativeTableE.currentSnapshot().snapshotId()));
        List<PartitionKey> partitionKeys = metadata.getPrunedPartitions(icebergTable, null, 1, version);
        Assertions.assertEquals("2023-10-30 03:45:56", partitionKeys.get(0).getKeys().get(0).getStringValue());
    }

    @Test
    public void testTransformedPartitionPrune() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("ts", DATETIME));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableD, Maps.newHashMap());

        org.apache.iceberg.PartitionKey partitionKey = new org.apache.iceberg.PartitionKey(SPEC_D_5, SCHEMA_D);
        partitionKey.set(0, 438292);
        DataFile tsDataFiles =
                DataFiles.builder(SPEC_D_5)
                        .withPath("/path/to/data-d.parquet")
                        .withFileSizeInBytes(20)
                        .withPartition(partitionKey)
                        .withRecordCount(2)
                        .build();
        mockedNativeTableD.newAppend().appendFile(tsDataFiles).commit();
        mockedNativeTableD.refresh();
        TableVersionRange version = TableVersionRange.withEnd(Optional.of(
                mockedNativeTableD.currentSnapshot().snapshotId()));
        List<PartitionKey> partitionKeys = metadata.getPrunedPartitions(icebergTable, null, -1, version);
        Assertions.assertEquals("438292", partitionKeys.get(0).getKeys().get(0).getStringValue());
    }

    @Test
    public void testDateDayPartitionPrune() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("dt", DATE));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableF, Maps.newHashMap());

        org.apache.iceberg.PartitionKey partitionKey = new org.apache.iceberg.PartitionKey(SPEC_F, SCHEMA_F);
        partitionKey.set(0, 19660);
        DataFile tsDataFiles = DataFiles.builder(SPEC_F)
                .withPath("/path/to/data-f.parquet")
                .withFileSizeInBytes(20)
                .withPartition(partitionKey)
                .withRecordCount(2)
                .build();
        mockedNativeTableF.newAppend().appendFile(tsDataFiles).commit();
        mockedNativeTableF.refresh();
        TableVersionRange version = TableVersionRange.withEnd(Optional.of(
                mockedNativeTableF.currentSnapshot().snapshotId()));
        List<PartitionKey> partitionKeys = metadata.getPrunedPartitions(icebergTable, null, -1, version);
        Assertions.assertEquals("19660", partitionKeys.get(0).getKeys().get(0).getStringValue());
    }

    @Test
    public void testIcebergFilter() {
        List<ScalarOperator> arguments = new ArrayList<>(2);
        arguments.add(ConstantOperator.createVarchar("day"));
        arguments.add(new ColumnRefOperator(2, Type.INT, "date_col", true));
        ScalarOperator callOperator = new CallOperator("date_trunc", Type.DATE, arguments);

        List<ScalarOperator> newArguments = new ArrayList<>(2);
        newArguments.add(ConstantOperator.createVarchar("day"));
        newArguments.add(new ColumnRefOperator(22, Type.INT, "date_col", true));
        ScalarOperator newCallOperator = new CallOperator("date_trunc", Type.DATE, newArguments);

        GetRemoteFilesParams callParams = GetRemoteFilesParams.newBuilder()
                .setSnapshotId(1)
                .setPredicate(callOperator)
                .setFieldNames(Lists.newArrayList())
                .setLimit(10)
                .build();

        GetRemoteFilesParams newCallParams = GetRemoteFilesParams.newBuilder()
                .setSnapshotId(1)
                .setPredicate(newCallOperator)
                .setFieldNames(Lists.newArrayList())
                .setLimit(10)
                .build();

        PredicateSearchKey filter = PredicateSearchKey.of("db", "table", callParams);
        PredicateSearchKey newFilter = PredicateSearchKey.of("db", "table", newCallParams);
        Assertions.assertEquals(filter, newFilter);

        Assertions.assertEquals(newFilter, PredicateSearchKey.of("db", "table", newCallParams));
        Assertions.assertNotEquals(newFilter, PredicateSearchKey.of("db", "table", emptyParams));
    }

    @Test
    public void testListPartitionNames() {
        mockedNativeTableB.newAppend().appendFile(FILE_B_1).appendFile(FILE_B_2).appendFile(FILE_B_3).commit();
        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tableName)
                    throws StarRocksConnectorException {
                return mockedNativeTableB;
            }

            @Mock
            Database getDB(ConnectContext context, String dbName) {
                return new Database(0, dbName);
            }
        };
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergHiveCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, cachingIcebergCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        TableVersionRange version = TableVersionRange.withEnd(Optional.of(
                mockedNativeTableB.currentSnapshot().snapshotId()));
        ConnectorMetadatRequestContext requestContext = new ConnectorMetadatRequestContext();
        requestContext.setTableVersionRange(version);
        List<String> partitionNames = metadata.listPartitionNames("db", "table", requestContext);
        Assertions.assertEquals(2, partitionNames.size());
        Assertions.assertTrue(partitionNames.contains("k2=2"));
        Assertions.assertTrue(partitionNames.contains("k2=3"));
    }

    @Test
    public void testGetPartitions1() {
        mockedNativeTableB.newAppend().appendFile(FILE_B_1).appendFile(FILE_B_2).commit();
        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tableName)
                    throws StarRocksConnectorException {
                return mockedNativeTableB;
            }
        };

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergHiveCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, cachingIcebergCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME,
                "resource_name", "db",
                "table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        List<PartitionInfo> partitions = metadata.getPartitions(icebergTable, ImmutableList.of("k2=2", "k2=3"));
        Assertions.assertEquals(2, partitions.size());
    }

    @Test
    public void testGetPartitions2() {
        mockedNativeTableG.newAppend().appendFile(FILE_B_5).commit();

        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tableName)
                    throws StarRocksConnectorException {
                return mockedNativeTableG;
            }
        };

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergHiveCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, cachingIcebergCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME,
                "resource_name", "db",
                "table", "", Lists.newArrayList(), mockedNativeTableG, Maps.newHashMap());

        List<PartitionInfo> partitions = metadata.getPartitions(icebergTable, Lists.newArrayList());
        Assertions.assertEquals(1, partitions.size());
    }

    @Test
    public void testGetPartitionsWithExpireSnapshot() {
        mockedNativeTableB.newAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableB.refresh();
        mockedNativeTableB.newAppend().appendFile(FILE_B_2).commit();
        mockedNativeTableB.refresh();
        mockedNativeTableB.expireSnapshots().expireOlderThan(System.currentTimeMillis()).commit();
        mockedNativeTableB.refresh();

        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tableName)
                    throws StarRocksConnectorException {
                return mockedNativeTableB;
            }
        };

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(
                CATALOG_NAME, icebergHiveCatalog, DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, cachingIcebergCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME,
                "resource_name", "db",
                "table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        List<PartitionInfo> partitions = metadata.getPartitions(icebergTable, ImmutableList.of("k2=2", "k2=3"));
        Assertions.assertEquals(2, partitions.size());
        // When snapshot has been expired, last_updated_at can be null and modifiedTime will be -1.
        // version (stats fingerprint) must be non-negative for DefaultTraits version comparison path.
        Assertions.assertTrue(partitions.stream().noneMatch(x -> x.getVersion() == -1));
    }

    @Test
    public void testExpiredSnapshotPartitionsHaveDistinctVersions() {
        // FILE_B_1: k2=2, recordCount=3, fileSize=20
        // FILE_B_2: k2=3, recordCount=4, fileSize=20
        // Append each to separate snapshots, then expire both.
        mockedNativeTableB.newAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableB.refresh();
        mockedNativeTableB.newAppend().appendFile(FILE_B_2).commit();
        mockedNativeTableB.refresh();
        mockedNativeTableB.expireSnapshots().expireOlderThan(System.currentTimeMillis()).commit();
        mockedNativeTableB.refresh();

        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tableName)
                    throws StarRocksConnectorException {
                return mockedNativeTableB;
            }
        };

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME,
                "resource_name", "db",
                "table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        Map<String, Partition> partitionMap = icebergHiveCatalog.getPartitions(icebergTable, -1, null);
        Assertions.assertEquals(2, partitionMap.size());
        Partition p1 = partitionMap.get("k2=2");
        Partition p2 = partitionMap.get("k2=3");
        Assertions.assertNotNull(p1);
        Assertions.assertNotNull(p2);
        // Both versions must be >= 0 (valid for DefaultTraits comparison)
        Assertions.assertTrue(p1.getVersion() >= 0,
                "Expired snapshot partition k2=2 must have non-negative version, got: " + p1.getVersion());
        Assertions.assertTrue(p2.getVersion() >= 0,
                "Expired snapshot partition k2=3 must have non-negative version, got: " + p2.getVersion());
        // Partitions with different stats (different recordCount) must have distinct versions
        Assertions.assertNotEquals(p1.getVersion(), p2.getVersion(),
                "Partitions with different record counts should have distinct version fingerprints");
    }

    @Test
    public void testExpiredSnapshotVersionStableWhenUnrelatedPartitionChanges() {
        // Append FILE_B_1 (k2=2, recordCount=3) and expire that snapshot.
        mockedNativeTableB.newAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableB.refresh();
        mockedNativeTableB.expireSnapshots().expireOlderThan(System.currentTimeMillis()).commit();
        mockedNativeTableB.refresh();

        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tableName)
                    throws StarRocksConnectorException {
                return mockedNativeTableB;
            }
        };

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME,
                "resource_name", "db",
                "table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        // Capture the version of k2=2 when its snapshot is expired.
        Map<String, Partition> partitionMapBefore = icebergHiveCatalog.getPartitions(icebergTable, -1, null);
        Partition p1Before = partitionMapBefore.get("k2=2");
        Assertions.assertNotNull(p1Before);
        long versionBefore = p1Before.getVersion();
        Assertions.assertTrue(versionBefore >= 0,
                "Expired snapshot partition must have non-negative version, got: " + versionBefore);

        // Now write to a different partition (k2=3) — this creates a new non-expired snapshot for the table.
        // FILE_B_2: k2=3, recordCount=4, fileSize=20
        mockedNativeTableB.newAppend().appendFile(FILE_B_2).commit();
        mockedNativeTableB.refresh();

        // Capture version of k2=2 again — its stats are unchanged, so the fingerprint must be stable.
        Map<String, Partition> partitionMapAfter = icebergHiveCatalog.getPartitions(icebergTable, -1, null);
        Partition p1After = partitionMapAfter.get("k2=2");
        Assertions.assertNotNull(p1After);
        long versionAfter = p1After.getVersion();

        // Core regression test: writing to k2=3 must NOT change k2=2's version.
        Assertions.assertEquals(versionBefore, versionAfter,
                "Writing to an unrelated partition (k2=3) must not change the version of k2=2's expired-snapshot fingerprint");
    }

    @Test
    public void testPartitionWithReservedName() {
        // Create a schema with a column named "partition" (which is a reserved word)
        Schema schemaWithPartitionColumn = new Schema(
                required(1, "id", Types.IntegerType.get()),
                required(2, "partition", Types.StringType.get())
        );

        PartitionSpec specWithPartitionColumn = PartitionSpec.builderFor(schemaWithPartitionColumn)
                .identity("partition")
                .bucket("partition", 32)
                .truncate("partition", 32)
                .build();

        TestTables.TestTable testTable = create(schemaWithPartitionColumn, specWithPartitionColumn, "test_partition_table", 1);

        List<Column> columns = Lists.newArrayList(
                new Column("id", INT),
                new Column("partition", STRING)
        );

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, testTable, Maps.newHashMap());

        List<String> partitionColumnNames = icebergTable.getPartitionColumnNames();

        Assertions.assertNotNull(partitionColumnNames);
        Assertions.assertEquals(3, partitionColumnNames.size());
        Assertions.assertEquals("partition", partitionColumnNames.get(0));
        Assertions.assertEquals("partition", partitionColumnNames.get(1));
        Assertions.assertEquals("partition", partitionColumnNames.get(2));

        List<String> partitionColumnNamesWithTransform = icebergTable.getPartitionColumnNamesWithTransform();
        Assertions.assertNotNull(partitionColumnNamesWithTransform);
        Assertions.assertEquals(3, partitionColumnNamesWithTransform.size());
        Assertions.assertEquals("`partition`", partitionColumnNamesWithTransform.get(0));
        Assertions.assertEquals("bucket(`partition`, 32)", partitionColumnNamesWithTransform.get(1));
        Assertions.assertEquals("truncate(`partition`, 32)", partitionColumnNamesWithTransform.get(2));

        // convert the icebergTable into a thrift value 
        List<DescriptorTable.ReferencedPartitionInfo> partitions = Lists.newArrayList();
        TTableDescriptor tableDescriptor = icebergTable.toThrift(partitions);
        Assertions.assertNotNull(tableDescriptor);
        TIcebergTable tIcebergTable = tableDescriptor.icebergTable;
        Assertions.assertEquals(3, tIcebergTable.getPartition_column_names().size());
        Assertions.assertEquals("partition", tIcebergTable.getPartition_column_names().get(0));
        Assertions.assertEquals("partition", tIcebergTable.getPartition_column_names().get(1));
        Assertions.assertEquals("partition", tIcebergTable.getPartition_column_names().get(2));
    }

    @Test
    public void testRefreshTableException(@Mocked CachingIcebergCatalog icebergCatalog) {
        ConnectContext ctx = new ConnectContext();
        new Expectations() {
            {
                icebergCatalog.refreshTable(anyString, anyString, (ConnectContext) any, null);
                result = new StarRocksConnectorException("refresh failed");
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", new ArrayList<>(), mockedNativeTableD, Maps.newHashMap());
        metadata.refreshTable("db", icebergTable, null, true);
    }

    @Test
    public void testAlterTable(@Mocked IcebergHiveCatalog icebergHiveCatalog) throws StarRocksException {
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), null);

        TableName tableName = new TableName("db", "tbl");
        ColumnDef c1 = new ColumnDef("col1", TypeDef.create(PrimitiveType.INT), true);
        AddColumnClause addColumnClause = new AddColumnClause(c1, null, null, new HashMap<>());

        ColumnDef c2 = new ColumnDef("col2", TypeDef.create(PrimitiveType.BIGINT), true);
        ColumnDef c3 = new ColumnDef("col3", TypeDef.create(PrimitiveType.VARCHAR), true);
        ColumnDef cdt = new ColumnDef("dt", TypeDef.create(PrimitiveType.DATE), true);
        List<ColumnDef> cols = new ArrayList<>();
        cols.add(c2);
        cols.add(c3);
        cols.add(cdt);
        AddColumnsClause addColumnsClause = new AddColumnsClause(cols, null, new HashMap<>());

        List<AlterClause> clauses = Lists.newArrayList();
        clauses.add(addColumnClause);
        clauses.add(addColumnsClause);
        AlterTableStmt stmt = new AlterTableStmt(tableName, clauses);
        metadata.alterTable(new ConnectContext(), stmt);
        clauses.clear();

        // must be default null
        ColumnDef c4 = new ColumnDef("col4", TypeDef.create(PrimitiveType.INT), false);
        AddColumnClause addC4 = new AddColumnClause(c4, null, null, new HashMap<>());
        clauses.add(addC4);
        AlterTableStmt stmtC4 = new AlterTableStmt(tableName, clauses);
        Assertions.assertThrows(DdlException.class, () -> metadata.alterTable(new ConnectContext(), stmtC4));
        clauses.clear();

        // drop/rename/modify column
        DropColumnClause dropColumnClause = new DropColumnClause("col1", null, new HashMap<>());
        ColumnRenameClause columnRenameClause = new ColumnRenameClause("col2", "col22");
        ColumnDef newCol = new ColumnDef("col1", TypeDef.create(PrimitiveType.BIGINT), true);
        Map<String, String> properties = new HashMap<>();
        ModifyColumnClause modifyColumnClause =
                new ModifyColumnClause(newCol, ColumnPosition.FIRST, null, properties);
        clauses.add(dropColumnClause);
        clauses.add(columnRenameClause);
        clauses.add(modifyColumnClause);
        metadata.alterTable(new ConnectContext(), new AlterTableStmt(tableName, clauses));

        // rename table
        clauses.clear();
        TableRenameClause tableRenameClause = new TableRenameClause("newTbl");
        clauses.add(tableRenameClause);
        metadata.alterTable(new ConnectContext(), new AlterTableStmt(tableName, clauses));

        new Verifications() {
            {
                List<ConnectContext> renameContexts = new ArrayList<>();
                icebergHiveCatalog.renameTable(withCapture(renameContexts), anyString, anyString, anyString);
                Assertions.assertFalse(renameContexts.isEmpty(), "renameTable should have been invoked");
                renameContexts.forEach(renameContext ->
                        Assertions.assertNotNull(renameContext, "rename must pass a non-null ConnectContext"));
            }
        };

        // modify table properties/comment
        clauses.clear();
        Map<String, String> newProperties = new HashMap<>();
        newProperties.put(FILE_FORMAT, "orc");
        newProperties.put(LOCATION_PROPERTY, "new location");
        newProperties.put(COMPRESSION_CODEC, "gzip");
        newProperties.put(TableProperties.ORC_BATCH_SIZE, "10240");
        ModifyTablePropertiesClause modifyTablePropertiesClause = new ModifyTablePropertiesClause(newProperties);
        AlterTableCommentClause alterTableCommentClause = new AlterTableCommentClause("new comment", NodePosition.ZERO);
        clauses.add(modifyTablePropertiesClause);
        clauses.add(alterTableCommentClause);
        metadata.alterTable(new ConnectContext(), new AlterTableStmt(tableName, clauses));

        // modify empty properties
        clauses.clear();
        Map<String, String> emptyProperties = new HashMap<>();
        ModifyTablePropertiesClause emptyPropertiesClause = new ModifyTablePropertiesClause(emptyProperties);
        clauses.add(emptyPropertiesClause);
        Assertions.assertThrows(DdlException.class,
                () -> metadata.alterTable(new ConnectContext(), new AlterTableStmt(tableName, clauses)));

        // modify unsupported properties
        clauses.clear();
        Map<String, String> invalidProperties = new HashMap<>();
        invalidProperties.put(FILE_FORMAT, "parquet");
        invalidProperties.put(COMPRESSION_CODEC, "zzz");
        ModifyTablePropertiesClause invalidCompressionClause = new ModifyTablePropertiesClause(invalidProperties);
        clauses.add(invalidCompressionClause);
        Assertions.assertThrows(DdlException.class,
                () -> metadata.alterTable(new ConnectContext(), new AlterTableStmt(tableName, clauses)));

        // add & drop partition columns
        {
            SlotRef partitionSlot = new SlotRef(tableName, "dt");
            clauses.clear();
            AddPartitionColumnClause addPartitionColumnClause =
                    new AddPartitionColumnClause(List.of(partitionSlot), NodePosition.ZERO);
            clauses.add(addPartitionColumnClause);
            metadata.alterTable(new ConnectContext(), new AlterTableStmt(tableName, clauses));

            clauses.clear();
            DropPartitionColumnClause dropPartitionColumnClause = new DropPartitionColumnClause(List.of(partitionSlot),
                    NodePosition.ZERO);
            clauses.add(dropPartitionColumnClause);
            metadata.alterTable(new ConnectContext(), new AlterTableStmt(tableName, clauses));
        }
        // add & drop transformed partition columns
        {
            List<String> functions =
                    Lists.newArrayList("year", "month", "day", "truncate", "bucket", "identity", "void", "unknown", "trunc");
            Set<String> badFunctions = new HashSet<>(Lists.newArrayList("void", "unknown", "trunc"));
            SlotRef partitionSlot = new SlotRef(tableName, "dt");
            for (String fn : functions) {
                FunctionCallExpr functionCallExpr = null;
                if (fn.equals("truncate") || fn.equals("bucket")) {
                    functionCallExpr = new FunctionCallExpr(fn, Lists.newArrayList(partitionSlot,
                            new IntLiteral(16)));
                } else {
                    functionCallExpr = new FunctionCallExpr(fn, Lists.newArrayList(partitionSlot));
                }

                clauses.clear();
                AddPartitionColumnClause addPartitionColumnClause =
                        new AddPartitionColumnClause(List.of(functionCallExpr), NodePosition.ZERO);
                clauses.add(addPartitionColumnClause);

                if (badFunctions.contains(fn)) {
                    Assertions.assertThrows(SemanticException.class,
                            () -> metadata.alterTable(new ConnectContext(),
                                    new AlterTableStmt(tableName, clauses)));
                    continue;
                } else {
                    metadata.alterTable(new ConnectContext(), new AlterTableStmt(tableName, clauses));
                }

                clauses.clear();
                DropPartitionColumnClause dropPartitionColumnClause =
                        new DropPartitionColumnClause(List.of(functionCallExpr), NodePosition.ZERO);
                clauses.add(dropPartitionColumnClause);
                if (badFunctions.contains(fn)) {
                    Assertions.assertThrows(SemanticException.class,
                            () -> metadata.alterTable(new ConnectContext(),
                                    new AlterTableStmt(tableName, clauses)));
                } else {
                    metadata.alterTable(new ConnectContext(), new AlterTableStmt(tableName, clauses));
                }
            }
        }
    }

    @Test
    public void testGetIcebergMetricsConfig() {
        List<Column> columns = Lists.newArrayList(new Column("k1", INT),
                new Column("k2", STRING),
                new Column("k3", STRING),
                new Column("k4", STRING),
                new Column("k5", STRING));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableH, Maps.newHashMap());
        Assertions.assertEquals(0, IcebergMetadata.traceIcebergMetricsConfig(mockedNativeTableH).size());
        Map<String, String> icebergProperties = Maps.newHashMap();
        icebergProperties.put("write.metadata.metrics.column.k1", "none");
        icebergProperties.put("write.metadata.metrics.column.k2", "counts");
        icebergProperties.put("write.metadata.metrics.column.k3", "truncate(16)");
        icebergProperties.put("write.metadata.metrics.column.k4", "truncate(32)");
        icebergProperties.put("write.metadata.metrics.column.k5", "full");
        UpdateProperties updateProperties = mockedNativeTableH.updateProperties();
        icebergProperties.forEach(updateProperties::set);
        updateProperties.commit();
        Map<String, MetricsModes.MetricsMode> actual2 = IcebergMetadata.traceIcebergMetricsConfig(mockedNativeTableH);
        Assertions.assertEquals(4, actual2.size());
        Map<String, MetricsModes.MetricsMode> expected2 = Maps.newHashMap();
        expected2.put("k1", MetricsModes.None.get());
        expected2.put("k2", MetricsModes.Counts.get());
        expected2.put("k4", MetricsModes.Truncate.withLength(32));
        expected2.put("k5", MetricsModes.Full.get());
        Assertions.assertEquals(expected2, actual2);
    }

    @Test
    public void testPlanMode() {
        assertThrows(IllegalArgumentException.class, () -> {
            Assertions.assertEquals(PlanMode.AUTO.modeName(), PlanMode.fromName("AUTO").modeName());
            Assertions.assertEquals(PlanMode.AUTO.modeName(), PlanMode.fromName("auto").modeName());
            Assertions.assertEquals(PlanMode.LOCAL.modeName(), PlanMode.fromName("local").modeName());
            Assertions.assertEquals(PlanMode.LOCAL.modeName(), PlanMode.fromName("LOCAL").modeName());
            Assertions.assertEquals(PlanMode.DISTRIBUTED.modeName(), PlanMode.fromName("distributed").modeName());
            Assertions.assertEquals(PlanMode.DISTRIBUTED.modeName(), PlanMode.fromName("DISTRIBUTED").modeName());

            PlanMode.fromName("unknown");
        });
    }

    @Test
    public void testGetMetaSpec(@Mocked LocalMetastore localMetastore, @Mocked TemporaryTableMgr temporaryTableMgr) {
        mockedNativeTableG.newAppend().appendFile(FILE_B_5).commit();
        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tableName)
                    throws StarRocksConnectorException {
                return mockedNativeTableG;
            }

            @Mock
            Database getDB(ConnectContext context, String dbName) {
                return new Database(0, dbName);
            }
        };

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(
                CATALOG_NAME, icebergHiveCatalog, DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, cachingIcebergCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(),
                new IcebergCatalogProperties(DEFAULT_CONFIG));
        ConnectContext.get().getSessionVariable().setEnableIcebergColumnStatistics(false);

        MetadataMgr metadataMgr = new MetadataMgr(localMetastore, temporaryTableMgr, null, null);
        new MockUp<MetadataMgr>() {
            @Mock
            public Optional<ConnectorMetadata> getOptionalMetadata(String catalogName) {
                return Optional.of(metadata);
            }
        };

        SerializedMetaSpec metaSpec = metadataMgr.getSerializedMetaSpec(
                "catalog", "db", "tg", -1, null, MetadataTableType.LOGICAL_ICEBERG_METADATA);
        Assertions.assertTrue(metaSpec instanceof IcebergMetaSpec);
        IcebergMetaSpec icebergMetaSpec = metaSpec.cast();
        List<RemoteMetaSplit> splits = icebergMetaSpec.getSplits();
        Assertions.assertFalse(icebergMetaSpec.loadColumnStats());
        Assertions.assertEquals(1, splits.size());
    }

    @Test
    public void testGetMetaSpecWithDeleteFile(@Mocked LocalMetastore localMetastore,
                                              @Mocked TemporaryTableMgr temporaryTableMgr) {
        mockedNativeTableA.newAppend().appendFile(FILE_A).commit();
        // FILE_A_DELETES = positionalDelete / FILE_A2_DELETES = equalityDelete
        mockedNativeTableA.newRowDelta().addDeletes(FILE_A_DELETES).addDeletes(FILE_A2_DELETES).commit();

        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tableName)
                    throws StarRocksConnectorException {
                return mockedNativeTableA;
            }

            @Mock
            Database getDB(ConnectContext context, String dbName) {
                return new Database(0, dbName);
            }
        };

        Map<String, String> copiedMap = new HashMap<>(DEFAULT_CONFIG);
        copiedMap.put(ENABLE_DISTRIBUTED_PLAN_LOAD_DATA_FILE_COLUMN_STATISTICS_WITH_EQ_DELETE, "false");
        IcebergCatalogProperties catalogProperties = new IcebergCatalogProperties(copiedMap);
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(
                CATALOG_NAME, icebergHiveCatalog, DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, cachingIcebergCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), catalogProperties);

        MetadataMgr metadataMgr = new MetadataMgr(localMetastore, temporaryTableMgr, null, null);
        new MockUp<MetadataMgr>() {
            @Mock
            public Optional<ConnectorMetadata> getOptionalMetadata(String catalogName) {
                return Optional.of(metadata);
            }
        };

        SerializedMetaSpec metaSpec = metadataMgr.getSerializedMetaSpec(
                "catalog", "db", "tg", -1, null, MetadataTableType.LOGICAL_ICEBERG_METADATA);
        Assertions.assertTrue(metaSpec instanceof IcebergMetaSpec);
        IcebergMetaSpec icebergMetaSpec = metaSpec.cast();
        Assertions.assertFalse(icebergMetaSpec.loadColumnStats());
    }

    @Test
    public void testIcebergMetadataTableQueryMetric(@Mocked LocalMetastore localMetastore,
                                                    @Mocked TemporaryTableMgr temporaryTableMgr) {
        mockedNativeTableG.newAppend().appendFile(FILE_B_5).commit();
        mockedNativeTableG.refresh();
        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tableName)
                    throws StarRocksConnectorException {
                return mockedNativeTableG;
            }

            @Mock
            Database getDB(ConnectContext context, String dbName) {
                return new Database(0, dbName);
            }
        };

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(
                CATALOG_NAME, icebergHiveCatalog, DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, cachingIcebergCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(),
                new IcebergCatalogProperties(DEFAULT_CONFIG));
        ConnectContext.set(connectContext);
        ConnectContext.get().setMetadataContext(false);

        MetadataMgr metadataMgr = new MetadataMgr(localMetastore, temporaryTableMgr, null, null);
        new MockUp<MetadataMgr>() {
            @Mock
            public Optional<ConnectorMetadata> getOptionalMetadata(String catalogName) {
                return Optional.of(metadata);
            }
        };

        long before = getMetricValue("iceberg_metadata_table_query_total", "logical_iceberg_metadata");
        metadataMgr.getSerializedMetaSpec("catalog", "db", "tg", -1, null, MetadataTableType.LOGICAL_ICEBERG_METADATA);
        long after = getMetricValue("iceberg_metadata_table_query_total", "logical_iceberg_metadata");

        Assertions.assertEquals(before + 1, after);

        ConnectContext.get().setMetadataContext(true);
        metadataMgr.getSerializedMetaSpec("catalog", "db", "tg", -1, null, MetadataTableType.LOGICAL_ICEBERG_METADATA);
        long internalQueryAfter = getMetricValue("iceberg_metadata_table_query_total", "logical_iceberg_metadata");
        Assertions.assertEquals(after, internalQueryAfter);
        ConnectContext.get().setMetadataContext(false);
    }

    @Test
    public void testIcebergMetadataCollectJob() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
        String createCatalog = "CREATE EXTERNAL CATALOG iceberg_catalog PROPERTIES(\"type\"=\"iceberg\", " +
                "\"iceberg.catalog.hive.metastore.uris\"=\"thrift://127.0.0.1:9083\", \"iceberg.catalog.type\"=\"hive\")";
        StarRocksAssert starRocksAssert = new StarRocksAssert();
        starRocksAssert.withCatalog(createCatalog);
        mockedNativeTableC.newAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableC.refresh();

        new MockUp<IcebergMetadata>() {
            @Mock
            public Database getDb(ConnectContext context, String dbName) {
                return new Database(1, "db");
            }
        };

        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tableName)
                    throws StarRocksConnectorException {
                return mockedNativeTableC;
            }

            @Mock
            boolean tableExists(ConnectContext context, String dbName, String tableName) {
                return true;
            }
        };

        long snapshotId = mockedNativeTableC.currentSnapshot().snapshotId();
        MetadataCollectJob collectJob = new IcebergMetadataCollectJob("iceberg_catalog", "db", "table",
                TResultSinkType.METADATA_ICEBERG, snapshotId, "");
        collectJob.init(starRocksAssert.getCtx().getSessionVariable());
        String expectedSql = "SELECT content, file_path, file_format, spec_id, partition_data, record_count," +
                " file_size_in_bytes, split_offsets, sort_id, equality_ids, file_sequence_number," +
                " data_sequence_number , column_stats , key_metadata FROM" +
                " `iceberg_catalog`.`db`.`table$logical_iceberg_metadata` FOR VERSION AS OF 1 WHERE 1=1'";
        Assertions.assertEquals(expectedSql, collectJob.getSql());
        Assertions.assertNotNull(collectJob.getContext());
        Assertions.assertTrue(collectJob.getContext().isMetadataContext());
        collectJob.asyncCollectMetadata();
        Assertions.assertNotNull(collectJob.getMetadataJobCoord());
        Assertions.assertTrue(collectJob.getResultQueue().isEmpty());
    }

    private long getMetricValue(String name, String metadataTable) {
        for (Metric<?> metric : MetricRepo.getMetricsByName(name)) {
            boolean matched = false;
            for (MetricLabel label : metric.getLabels()) {
                if ("metadata_table".equals(label.getKey()) && metadataTable.equals(label.getValue())) {
                    matched = true;
                    break;
                }
            }
            if (matched) {
                return (Long) metric.getValue();
            }
        }
        return 0L;
    }

    @Test
    public void testFileWrapper() {
        DataFileWrapper wrapper = DataFileWrapper.wrap(FILE_B_1);
        Assertions.assertEquals(wrapper.pos(), FILE_B_1.pos());
        Assertions.assertEquals(wrapper.specId(), FILE_B_1.specId());
        Assertions.assertEquals(wrapper.pos(), FILE_B_1.pos());
        Assertions.assertEquals(wrapper.path(), FILE_B_1.path());
        Assertions.assertEquals(wrapper.format(), FILE_B_1.format());
        Assertions.assertEquals(wrapper.partition(), FILE_B_1.partition());
        Assertions.assertEquals(wrapper.recordCount(), FILE_B_1.recordCount());
        Assertions.assertEquals(wrapper.fileSizeInBytes(), FILE_B_1.fileSizeInBytes());
        Assertions.assertEquals(wrapper.columnSizes(), FILE_B_1.columnSizes());
        Assertions.assertEquals(wrapper.valueCounts(), FILE_B_1.valueCounts());
        Assertions.assertEquals(wrapper.nullValueCounts(), FILE_B_1.nullValueCounts());
        Assertions.assertEquals(wrapper.nanValueCounts(), FILE_B_1.nanValueCounts());
        Assertions.assertEquals(wrapper.lowerBounds(), FILE_B_1.lowerBounds());
        Assertions.assertEquals(wrapper.upperBounds(), FILE_B_1.upperBounds());
        Assertions.assertEquals(wrapper.splitOffsets(), FILE_B_1.splitOffsets());
        Assertions.assertEquals(wrapper.keyMetadata(), FILE_B_1.keyMetadata());

        DeleteFileWrapper deleteFileWrapper = DeleteFileWrapper.wrap(FILE_C_1);
        Assertions.assertEquals(deleteFileWrapper.pos(), FILE_C_1.pos());
        Assertions.assertEquals(deleteFileWrapper.specId(), FILE_C_1.specId());
        Assertions.assertEquals(deleteFileWrapper.pos(), FILE_C_1.pos());
        Assertions.assertEquals(deleteFileWrapper.path(), FILE_C_1.path());
        Assertions.assertEquals(deleteFileWrapper.format(), FILE_C_1.format());
        Assertions.assertEquals(deleteFileWrapper.partition(), FILE_C_1.partition());
        Assertions.assertEquals(deleteFileWrapper.recordCount(), FILE_C_1.recordCount());
        Assertions.assertEquals(deleteFileWrapper.fileSizeInBytes(), FILE_C_1.fileSizeInBytes());
        Assertions.assertEquals(deleteFileWrapper.columnSizes(), FILE_C_1.columnSizes());
        Assertions.assertEquals(deleteFileWrapper.valueCounts(), FILE_C_1.valueCounts());
        Assertions.assertEquals(deleteFileWrapper.nullValueCounts(), FILE_C_1.nullValueCounts());
        Assertions.assertEquals(deleteFileWrapper.nanValueCounts(), FILE_C_1.nanValueCounts());
        Assertions.assertEquals(deleteFileWrapper.lowerBounds(), FILE_C_1.lowerBounds());
        Assertions.assertEquals(deleteFileWrapper.upperBounds(), FILE_C_1.upperBounds());
        Assertions.assertEquals(deleteFileWrapper.splitOffsets(), FILE_C_1.splitOffsets());
        Assertions.assertEquals(deleteFileWrapper.keyMetadata(), FILE_C_1.keyMetadata());
        Assertions.assertEquals(deleteFileWrapper.content(), FILE_C_1.content());
        Assertions.assertEquals(deleteFileWrapper.dataSequenceNumber(), FILE_C_1.dataSequenceNumber());
        Assertions.assertEquals(deleteFileWrapper.fileSequenceNumber(), FILE_C_1.fileSequenceNumber());
    }

    @Test
    public void testVersionRange() {
        TableVersionRange versionRange = TableVersionRange.empty();
        Assertions.assertTrue(versionRange.isEmpty());
        Assertions.assertTrue(versionRange.start().isEmpty());
        versionRange = TableVersionRange.withEnd(Optional.of(1L));
        Assertions.assertFalse(versionRange.isEmpty());
        Assertions.assertNotNull(versionRange.toString());
    }

    @Test
    public void testGetSnapshotIdFromVersion() {
        ConstantOperator constantOperator = new ConstantOperator("2023-01-01", VARCHAR);
        ConnectorTableVersion tableVersion = new ConnectorTableVersion(PointerType.TEMPORAL, constantOperator);
        ConnectorTableVersion finalTableVersion = tableVersion;
        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Invalid temporal version",
                () -> IcebergMetadata.getSnapshotIdFromVersion(mockedNativeTableB, finalTableVersion));

        constantOperator = new ConstantOperator(LocalDateTime.now(), DATE);
        tableVersion = new ConnectorTableVersion(PointerType.TEMPORAL, constantOperator);
        ConnectorTableVersion finalTableVersion1 = tableVersion;
        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Invalid temporal version",
                () -> IcebergMetadata.getSnapshotIdFromVersion(mockedNativeTableB, finalTableVersion1));

        constantOperator = new ConstantOperator("2000-01-01 00:00:00", VARCHAR);
        tableVersion = new ConnectorTableVersion(PointerType.TEMPORAL, constantOperator);
        ConnectorTableVersion finalTableVersion2 = tableVersion;
        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Invalid temporal version",
                () -> IcebergMetadata.getSnapshotIdFromVersion(mockedNativeTableB, finalTableVersion2));

        constantOperator = new ConstantOperator("not_exist", VARCHAR);
        tableVersion = new ConnectorTableVersion(PointerType.VERSION, constantOperator);
        ConnectorTableVersion finalTableVersion3 = tableVersion;
        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Cannot find snapshot with reference name",
                () -> IcebergMetadata.getSnapshotIdFromVersion(mockedNativeTableB, finalTableVersion3));

        constantOperator = new ConstantOperator(123, INT);
        tableVersion = new ConnectorTableVersion(PointerType.VERSION, constantOperator);
        ConnectorTableVersion finalTableVersion4 = tableVersion;
        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Unsupported type for table version",
                () -> IcebergMetadata.getSnapshotIdFromVersion(mockedNativeTableB, finalTableVersion4));
    }

    public void testNullTableUUID() {
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());
        Assertions.assertEquals(2, icebergTable.getTableIdentifier().split(":").length);
        Assertions.assertEquals(4, icebergTable.getUUID().split("\\.").length);

        new MockUp<TableMetadata>() {
            @Mock
            public String uuid() {
                return null;
            }
        };
        Assertions.assertEquals(1, icebergTable.getTableIdentifier().split(":").length);
        Assertions.assertEquals(3, icebergTable.getUUID().split("\\.").length);
    }

    @Test
    public void testAlterTableExecuteRemoveOrphanFiles(@Mocked IcebergHiveCatalog icebergHiveCatalog,
                                                       @Mocked Snapshot snapshot) throws Exception {
        new MockUp<IcebergMetadata>() {
            @Mock
            public Database getDb(ConnectContext context, String dbName) {
                return new Database(1, "db");
            }
        };

        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tableName)
                    throws StarRocksConnectorException {
                return mockedNativeTableA;
            }

            @Mock
            boolean tableExists(ConnectContext context, String dbName, String tableName) {
                return true;
            }
        };

        // Normalize Date
        TableName tableName = new TableName(CATALOG_NAME, "db", "table");
        AlterTableOperationClause clause = new AlterTableOperationClause(NodePosition.ZERO,
                REMOVE_ORPHAN_FILES.toString(), List.of(), null);
        clause.setArgs(List.of(ConstantOperator.createChar("2024-01-01 00:00:00")));

        IcebergAlterTableExecutor executor = new IcebergAlterTableExecutor(new AlterTableStmt(
                tableName,
                List.of(clause)),
                icebergHiveCatalog.getTable(connectContext, tableName.getDb(), tableName.getTbl()), icebergHiveCatalog,
                connectContext,
                HDFS_ENVIRONMENT);
        executor.execute();

        // Illegal date
        tableName = new TableName(CATALOG_NAME, "db", "table");
        clause = new AlterTableOperationClause(NodePosition.ZERO, REMOVE_ORPHAN_FILES.toString(), List.of(), null);
        clause.setArgs(List.of(ConstantOperator.createChar("illegal date")));

        executor = new IcebergAlterTableExecutor(new AlterTableStmt(
                tableName,
                List.of(clause)),
                icebergHiveCatalog.getTable(connectContext, tableName.getDb(), tableName.getTbl()), icebergHiveCatalog,
                connectContext,
                HDFS_ENVIRONMENT);
        IcebergAlterTableExecutor finalExecutor = executor;
        Assertions.assertThrows(DdlException.class, finalExecutor::execute);

        // Default retention interval
        tableName = new TableName(CATALOG_NAME, "db", "table");
        clause = new AlterTableOperationClause(NodePosition.ZERO, REMOVE_ORPHAN_FILES.toString(), List.of(), null);
        clause.setArgs(List.of(ConstantOperator.createChar("")));

        executor = new IcebergAlterTableExecutor(new AlterTableStmt(
                tableName,
                List.of(clause)),
                icebergHiveCatalog.getTable(connectContext, tableName.getDb(), tableName.getTbl()), icebergHiveCatalog,
                connectContext,
                HDFS_ENVIRONMENT);
        finalExecutor = executor;
        Assertions.assertThrows(DdlException.class, finalExecutor::execute);

        // Mock snapshot behavior
        new Expectations() {{
                snapshot.snapshotId();
                result = 1L;
                minTimes = 0;

                snapshot.timestampMillis();
                result = System.currentTimeMillis();
                minTimes = 0;

                snapshot.parentId();
                result = 0L;
                minTimes = 0;
            }};

        new MockUp<org.apache.iceberg.BaseTable>() {
            @Mock
            public org.apache.iceberg.Snapshot currentSnapshot() {
                return snapshot;
            }

            @Mock
            public Iterable<org.apache.iceberg.Snapshot> snapshots() {
                return List.of(snapshot, snapshot, snapshot);
            }
        };

        // inject snapshot
        tableName = new TableName(CATALOG_NAME, "db", "table");
        clause = new AlterTableOperationClause(NodePosition.ZERO, REMOVE_ORPHAN_FILES.toString(), List.of(), null);
        clause.setArgs(List.of(ConstantOperator.createChar("2024-01-01 00:00:00")));

        executor = new IcebergAlterTableExecutor(new AlterTableStmt(
                tableName,
                List.of(clause)),
                icebergHiveCatalog.getTable(connectContext, tableName.getDb(), tableName.getTbl()), icebergHiveCatalog,
                connectContext,
                HDFS_ENVIRONMENT);
        executor.execute();
    }

    @Test
    public void testRollbackToSnapshot(@Mocked IcebergHiveCatalog icebergHiveCatalog,
                                       @Mocked org.apache.iceberg.BaseTable table,
                                       @Mocked Snapshot snapshot) throws Exception {
        new MockUp<IcebergMetadata>() {
            @Mock
            public Database getDb(ConnectContext context, String dbName) {
                return new Database(1, "db");
            }
        };

        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tableName)
                    throws StarRocksConnectorException {
                return table;
            }

            @Mock
            boolean tableExists(ConnectContext context, String dbName, String tableName) {
                return true;
            }
        };

        new Expectations() {{
                snapshot.snapshotId(); 
                result = 1L;
                minTimes = 0;
                snapshot.parentId(); 
                result = null;
                minTimes = 0;
                snapshot.timestampMillis(); 
                result = System.currentTimeMillis();
                minTimes = 0;

                table.currentSnapshot(); 
                result = snapshot;
                minTimes = 0;
                table.snapshot(1L); 
                result = snapshot;
                minTimes = 0;
                table.snapshots(); 
                result = List.of(snapshot);
                minTimes = 0;
            }};

        TableName tableName = new TableName(CATALOG_NAME, "db", "table");
        AlterTableOperationClause clause = new AlterTableOperationClause(
                NodePosition.ZERO, ROLLBACK_TO_SNAPSHOT.toString(),
                List.of(new IntLiteral(1, NodePosition.ZERO)), null);
        clause.setArgs(List.of(ConstantOperator.createBigint(1)));
        IcebergAlterTableExecutor executor = new IcebergAlterTableExecutor(
                new AlterTableStmt(tableName, List.of(clause)),
                icebergHiveCatalog.getTable(connectContext, tableName.getDb(), tableName.getTbl()),
                icebergHiveCatalog,
                connectContext,
                HDFS_ENVIRONMENT);
        executor.execute();
    }

    @Test
    public void testIcebergV1FormatVersionSupported() {
        // mockedNativeTableB is created with formatVersion=1
        IcebergTable icebergTable = new IcebergTable(1, "test_table_v1", CATALOG_NAME, "resource_name",
                "test_db", "test_table_v1", "s3://bucket/tbl_v1", Lists.newArrayList(),
                mockedNativeTableB, Maps.newHashMap());

        // V1 format should not throw exception
        Assertions.assertDoesNotThrow(icebergTable::checkSupportedFormat);
    }

    @Test
    public void testIcebergV2FormatVersionSupported() {
        // mockedNativeTableA is created with formatVersion=2
        IcebergTable icebergTable = new IcebergTable(1, "test_table_v2", CATALOG_NAME, "resource_name",
                "test_db", "test_table_v2", "s3://bucket/tbl_v2", Lists.newArrayList(),
                mockedNativeTableA, Maps.newHashMap());

        // V2 format should not throw exception
        Assertions.assertDoesNotThrow(icebergTable::checkSupportedFormat);
    }

    @Test
    public void testIcebergV3FormatVersionThrowsException() {
        // Use MockUp to change mockedNativeTableA to return V3 format version
        new MockUp<TableMetadata>() {
            @Mock
            public int formatVersion() {
                return 3;  // V3 format version
            }
        };

        // Use existing mockedNativeTableA which has V2 format by default
        IcebergTable icebergTable = new IcebergTable(1, "test_table", CATALOG_NAME, "resource_name",
                "test_db", "test_table", "s3://bucket/tbl", Lists.newArrayList(),
                mockedNativeTableA, Maps.newHashMap());

        // Verify V3 table throws exception when checking format
        Assertions.assertThrows(StarRocksConnectorException.class, icebergTable::checkSupportedFormat);
    }

    @Test
    public void testSplitFileScanTaskCoalescesPositionDeleteTasks() throws Exception {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        FileScanTask task = Mockito.mock(FileScanTask.class);
        DeleteFile deleteFile = Mockito.mock(DeleteFile.class);
        Mockito.when(deleteFile.content()).thenReturn(FileContent.POSITION_DELETES);
        Mockito.when(task.deletes()).thenReturn(List.of(deleteFile));
        Mockito.when(task.start()).thenReturn(0L);
        Mockito.when(task.length()).thenReturn(180L);

        FileScanTask splitTask1 = Mockito.mock(FileScanTask.class);
        Mockito.when(splitTask1.start()).thenReturn(0L);
        Mockito.when(splitTask1.length()).thenReturn(64L);

        FileScanTask splitTask2 = Mockito.mock(FileScanTask.class);
        Mockito.when(splitTask2.start()).thenReturn(64L);
        Mockito.when(splitTask2.length()).thenReturn(64L);

        FileScanTask splitTask3 = Mockito.mock(FileScanTask.class);
        Mockito.when(splitTask3.start()).thenReturn(128L);
        Mockito.when(splitTask3.length()).thenReturn(52L);

        Mockito.when(task.split(128L)).thenReturn(List.of(splitTask1, splitTask2, splitTask3));

        Method splitMethod = IcebergMetadata.class.getDeclaredMethod("splitFileScanTask",
                FileScanTask.class, long.class);
        splitMethod.setAccessible(true);

        CloseableIterable<FileScanTask> iterable =
                (CloseableIterable<FileScanTask>) splitMethod.invoke(metadata, task, 128L);
        List<FileScanTask> actualTasks = Lists.newArrayList(iterable);

        Assertions.assertEquals(2, actualTasks.size());
        Assertions.assertEquals(0L, actualTasks.get(0).start());
        Assertions.assertEquals(128L, actualTasks.get(0).length());
        Assertions.assertEquals(128L, actualTasks.get(1).start());
        Assertions.assertEquals(52L, actualTasks.get(1).length());
        Assertions.assertSame(task.deletes(), actualTasks.get(0).deletes());
        Assertions.assertSame(task.deletes(), actualTasks.get(1).deletes());
    }

    @Test
    public void testSplitFileScanTaskUsesTableScanUtilForNonPositionDeleteTasks() throws Exception {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        FileScanTask task = Mockito.mock(FileScanTask.class);
        DeleteFile deleteFile = Mockito.mock(DeleteFile.class);
        Mockito.when(deleteFile.content()).thenReturn(FileContent.EQUALITY_DELETES);
        Mockito.when(task.deletes()).thenReturn(List.of(deleteFile));

        CloseableIterable<FileScanTask> expectedIterable = CloseableIterable.withNoopClose(List.of(task));
        Method splitMethod = IcebergMetadata.class.getDeclaredMethod("splitFileScanTask",
                FileScanTask.class, long.class);
        splitMethod.setAccessible(true);

        try (MockedStatic<TableScanUtil> tableScanUtilMock = Mockito.mockStatic(TableScanUtil.class)) {
            tableScanUtilMock.when(() -> TableScanUtil.splitFiles(Mockito.any(), Mockito.eq(128L)))
                    .thenReturn(expectedIterable);

            CloseableIterable<FileScanTask> actualIterable =
                    (CloseableIterable<FileScanTask>) splitMethod.invoke(metadata, task, 128L);

            Assertions.assertSame(expectedIterable, actualIterable);
            tableScanUtilMock.verify(() -> TableScanUtil.splitFiles(Mockito.any(), Mockito.eq(128L)),
                    Mockito.times(1));
        }
    }
}
