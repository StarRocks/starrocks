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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnBuilder;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.IcebergPartitionKey;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.tvr.TvrTableDelta;
import com.starrocks.common.tvr.TvrTableDeltaTrait;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersion;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.ConnectorAlterTableExecutor;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorMetadataRequestContext;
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
import com.starrocks.connector.RemoteFileInfoSource;
import com.starrocks.connector.RemoteMetaSplit;
import com.starrocks.connector.SerializedMetaSpec;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.cost.IcebergStatisticProvider;
import com.starrocks.connector.iceberg.hive.IcebergHiveCatalog;
import com.starrocks.connector.iceberg.procedure.IcebergProcedureRegistry;
import com.starrocks.connector.iceberg.procedure.RemoveOrphanFilesProcedure;
import com.starrocks.connector.iceberg.procedure.RewriteDataFilesProcedure;
import com.starrocks.connector.iceberg.procedure.RollbackToSnapshotProcedure;
import com.starrocks.connector.metadata.MetadataCollectJob;
import com.starrocks.connector.metadata.MetadataTableType;
import com.starrocks.connector.metadata.iceberg.IcebergMetadataCollectJob;
import com.starrocks.connector.share.iceberg.IcebergPartitionUtils;
import com.starrocks.connector.share.iceberg.IcebergTablePayload;
import com.starrocks.connector.share.iceberg.SerializableTable;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.metric.ConnectorMetricsMgr;
import com.starrocks.metric.LongCounterMetric;
import com.starrocks.metric.Metric;
import com.starrocks.metric.MetricLabel;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.WALApplier;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.IcebergMetadataDeleteNode;
import com.starrocks.planner.PlanNodeId;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.MetadataMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.TemporaryTableMgr;
import com.starrocks.sql.analyzer.AnalyzeTestUtil;
import com.starrocks.sql.analyzer.AstToStringBuilder;
import com.starrocks.sql.analyzer.QueryAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AddColumnClause;
import com.starrocks.sql.ast.AddColumnsClause;
import com.starrocks.sql.ast.AddPartitionColumnClause;
import com.starrocks.sql.ast.AlterClause;
import com.starrocks.sql.ast.AlterTableCommentClause;
import com.starrocks.sql.ast.AlterTableOperationClause;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.ColumnPosition;
import com.starrocks.sql.ast.ColumnRenameClause;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.DropColumnClause;
import com.starrocks.sql.ast.DropPartitionColumnClause;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.sql.ast.ModifyColumnClause;
import com.starrocks.sql.ast.ModifyTablePropertiesClause;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.ReplacePartitionColumnClause;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.TableRenameClause;
import com.starrocks.sql.ast.TruncateTableStmt;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.ConnectorSinkShuffleSpec;
import com.starrocks.sql.optimizer.base.IcebergSinkShuffleSpec;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalValuesOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatisticsPredicates;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsCombiner;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.statistic.AnalyzeJob;
import com.starrocks.statistic.AnalyzeMgr;
import com.starrocks.statistic.ExternalAnalyzeJob;
import com.starrocks.statistic.ExternalBasicStatsMeta;
import com.starrocks.statistic.ExternalHistogramStatsMeta;
import com.starrocks.statistic.StatisticExecutor;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.Frontend;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TIcebergColumnStats;
import com.starrocks.thrift.TIcebergDataFile;
import com.starrocks.thrift.TIcebergFileContent;
import com.starrocks.thrift.TIcebergTable;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.thrift.TSinkCommitInfo;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.StringType;
import com.starrocks.type.TypeFactory;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import mockit.Verifications;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DataTableScan;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.GenericBlobMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsModes;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.StarRocksKeyMetadata;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.hive.HiveTableOperations;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.starrocks.catalog.Table.TableType.ICEBERG;
import static com.starrocks.connector.iceberg.IcebergCatalogProperties.ENABLE_DISTRIBUTED_PLAN_LOAD_DATA_FILE_COLUMN_STATISTICS_WITH_EQ_DELETE;
import static com.starrocks.connector.iceberg.IcebergCatalogProperties.HIVE_METASTORE_URIS;
import static com.starrocks.connector.iceberg.IcebergCatalogProperties.ICEBERG_CATALOG_TYPE;
import static com.starrocks.connector.iceberg.IcebergMetadata.COMPRESSION_CODEC;
import static com.starrocks.connector.iceberg.IcebergMetadata.FILE_FORMAT;
import static com.starrocks.connector.iceberg.IcebergMetadata.LOCATION_PROPERTY;
import static com.starrocks.connector.iceberg.IcebergTableOperation.REMOVE_ORPHAN_FILES;
import static com.starrocks.type.BooleanType.BOOLEAN;
import static com.starrocks.type.DateType.DATE;
import static com.starrocks.type.DateType.DATETIME;
import static com.starrocks.type.IntegerType.INT;
import static com.starrocks.type.IntegerType.SMALLINT;
import static com.starrocks.type.IntegerType.TINYINT;
import static com.starrocks.type.StringType.STRING;
import static com.starrocks.type.VarcharType.VARCHAR;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class IcebergMetadataTest extends TableTestBase {
    private long previousStatsBudget;

    // No limit: the manifests these tests write are in no cache, so the file-level statistics read them.
    @BeforeEach
    public void readManifestsFromStorage() {
        previousStatsBudget = Config.iceberg_scan_stats_planning_budget_ms;
        Config.iceberg_scan_stats_planning_budget_ms = -1;
    }

    @AfterEach
    public void restoreStatsBudget() {
        Config.iceberg_scan_stats_planning_budget_ms = previousStatsBudget;
    }

    private static final String CATALOG_NAME = "iceberg_catalog";
    public static final HdfsEnvironment HDFS_ENVIRONMENT = new HdfsEnvironment();

    public static final IcebergCatalogProperties DEFAULT_CATALOG_PROPERTIES;
    public static final Map<String, String> DEFAULT_CONFIG = new HashMap<>();
    public static ConnectContext connectContext;

    public static GetRemoteFilesParams emptyParams = GetRemoteFilesParams.newBuilder()
            .setTableVersionRange(TvrTableSnapshot.of((long) 1))
            .setPredicate(ConstantOperator.TRUE)
            .build();

    static {
        DEFAULT_CONFIG.put(HIVE_METASTORE_URIS, "thrift://188.122.12.1:8732"); // non-exist ip, prevent to connect local service
        DEFAULT_CONFIG.put(ICEBERG_CATALOG_TYPE, "hive");
        DEFAULT_CATALOG_PROPERTIES = new IcebergCatalogProperties(DEFAULT_CONFIG);
    }

    // The statistics of a scan from the connector's estimate (the manifest-list row count).
    private static Statistics scanStatistics(IcebergMetadata metadata, OptimizerContext context, IcebergTable table,
                                             Map<ColumnRefOperator, Column> columns, ScalarOperator predicate,
                                             TvrVersionRange version) {
        return metadata.getTableStatistics(context, table, columns, null, predicate, -1, version);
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
                Executors.newSingleThreadExecutor(), null);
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
                Executors.newSingleThreadExecutor(), null);
        long current = nativeTable.currentSnapshot().snapshotId();
        Assertions.assertEquals(TvrTableSnapshot.of(Optional.of(current)),
                metadata.getTableVersionRange("db", table, Optional.empty(), Optional.empty()));
        Assertions.assertEquals(TvrTableSnapshot.of(Optional.of(current)), metadata.getCurrentTvrSnapshot("db", table));

        Assertions.assertThrows(IllegalArgumentException.class, nativeTable::snapshots);
        // A lost current snapshot must fail the query, not plan the table as empty.
        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.getTableVersionRange("db", table, Optional.empty(), Optional.empty()));
        Assertions.assertTrue(e.getMessage().contains("lost its current snapshot"), e.getMessage());
        // Nor may MV lineage read it as a table without a current snapshot.
        e = Assertions.assertThrows(StarRocksConnectorException.class, () -> metadata.getCurrentTvrSnapshot("db", table));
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
                Executors.newSingleThreadExecutor(), null);
        reads.set(0);
        Assertions.assertEquals(TvrTableSnapshot.of(Optional.of(current)),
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
                Executors.newSingleThreadExecutor(), null);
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
    public void testGetVersionCommitTimeMillis() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        mockedNativeTableA.newAppend().appendFile(FILE_A).commit();
        mockedNativeTableA.refresh();
        Snapshot snapshot = mockedNativeTableA.currentSnapshot();
        IcebergTable table = new IcebergTable(1, "tableA", CATALOG_NAME, CATALOG_NAME, "iceberg_db",
                "tableA", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        Assertions.assertEquals(Optional.of(snapshot.timestampMillis()),
                metadata.getVersionCommitTimeMillis("iceberg_db", table, snapshot.snapshotId()));
        Assertions.assertEquals(Optional.empty(),
                metadata.getVersionCommitTimeMillis("iceberg_db", table, snapshot.snapshotId() + 1));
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
                Executors.newSingleThreadExecutor(), null);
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
                Executors.newSingleThreadExecutor(), null);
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
                Executors.newSingleThreadExecutor(), null);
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
                Executors.newSingleThreadExecutor(), null);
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
                Executors.newSingleThreadExecutor(), null);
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
                return ImmutableList.of(new Column("c1", IntegerType.INT, true), new Column("c2", STRING, true));
            }

            @Mock
            public List<Column> getFullVisibleSchema() {
                return ImmutableList.of(new Column("c1", IntegerType.INT, true), new Column("c2", STRING, true));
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

            @Mock
            public int getFormatVersion() {
                return 1;
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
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
        Assertions.assertEquals("CREATE TABLE `tbl` (\n"
                        + "  `c1` int(11) DEFAULT NULL,\n"
                        + "  `c2` varchar(1048576) DEFAULT NULL\n"
                        + ")\n"
                        + "PARTITION BY hour(`c1`)\n"
                        + "ORDER BY (c1 ASC NULLS FIRST,c2 DESC NULLS LAST)\n"
                        + "PROPERTIES (\"format-version\" = \"1\");",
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
                Executors.newSingleThreadExecutor(), null);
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
                Executors.newSingleThreadExecutor(), null);
        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.getTable(connectContext, "db", "tbl2"));
    }

    @Test
    public void testCreateDuplicatedDb(@Mocked IcebergHiveCatalog icebergHiveCatalog) {
        assertThrows(AlreadyExistsException.class, () -> {
            IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                    Executors.newSingleThreadExecutor(), null);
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
                    Executors.newSingleThreadExecutor(), null);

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
                Executors.newSingleThreadExecutor(), null);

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

    private TableRef createTableRef(TableName tableName) {
        List<String> parts = Lists.newArrayList();
        if (tableName.getCatalog() != null) {
            parts.add(tableName.getCatalog());
        }
        parts.add(tableName.getDb());
        parts.add(tableName.getTbl());
        return new TableRef(QualifiedName.of(parts), null, NodePosition.ZERO);
    }

    @Test
    public void testTruncateTableInvalidatesCachesAfterCommit() throws Exception {
        String dbName = "iceberg_db";
        String tableName = "iceberg_table";
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();

        AtomicInteger catalogGetTableCalls = new AtomicInteger();
        IcebergCatalog icebergCatalog = Mockito.mock(IcebergCatalog.class);
        Mockito.when(icebergCatalog.getTable(Mockito.any(), Mockito.eq(dbName), Mockito.eq(tableName)))
                .thenAnswer(invocation -> {
                    catalogGetTableCalls.incrementAndGet();
                    return mockedNativeTableB;
                });
        Mockito.when(icebergCatalog.getDB(Mockito.any(), Mockito.eq(dbName)))
                .thenReturn(new Database(1, dbName));
        Mockito.when(icebergCatalog.getIcebergCatalogType()).thenReturn(IcebergCatalogType.HIVE_CATALOG);

        AtomicInteger refreshOtherFeCalls = new AtomicInteger();
        AtomicReference<TableName> refreshedTable = new AtomicReference<>();
        AtomicReference<List<String>> refreshedPartitions = new AtomicReference<>();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public Future<?> refreshOthersFeTableAsync(TableName table, List<String> partitionNames) {
                refreshOtherFeCalls.incrementAndGet();
                refreshedTable.set(table);
                refreshedPartitions.set(partitionNames);
                return CompletableFuture.completedFuture(null);
            }
        };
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

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        metadata.getTable(connectContext, dbName, tableName);

        TruncateTableStmt stmt = new TruncateTableStmt(
                createTableRef(new TableName(CATALOG_NAME, dbName, tableName)));
        metadata.truncateTable(stmt, connectContext);
        metadata.getTable(connectContext, dbName, tableName);

        mockedNativeTableB.refresh();
        List<FileScanTask> remainingFiles = Lists.newArrayList(mockedNativeTableB.newScan().planFiles());
        Assertions.assertAll(
                () -> Assertions.assertEquals(0, remainingFiles.size()),
                () -> Assertions.assertEquals(3, catalogGetTableCalls.get(),
                        "getTable must reload after the IcebergMetadata.tables entry is removed"),
                () -> Mockito.verify(icebergCatalog).invalidateTableCache(dbName, tableName),
                () -> Mockito.verify(icebergCatalog).invalidatePartitionCache(dbName, tableName),
                () -> Assertions.assertEquals(1, refreshOtherFeCalls.get()),
                () -> Assertions.assertEquals(new TableName(CATALOG_NAME, dbName, tableName), refreshedTable.get()),
                () -> Assertions.assertEquals(List.of(), refreshedPartitions.get()));
    }

    @Test
    public void testTruncateTableInvalidatesCachesWhenCommitStateIsUnknown() throws Exception {
        String dbName = "iceberg_db";
        String tableName = "iceberg_table";
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();
        TestTables.TestTable stateUnknownTable = TestTables.tableWithCommitSucceedButStateUnknown(tableDir, "tb");

        AtomicInteger catalogGetTableCalls = new AtomicInteger();
        IcebergCatalog icebergCatalog = Mockito.mock(IcebergCatalog.class);
        Mockito.when(icebergCatalog.getTable(Mockito.any(), Mockito.eq(dbName), Mockito.eq(tableName)))
                .thenAnswer(invocation -> {
                    catalogGetTableCalls.incrementAndGet();
                    return stateUnknownTable;
                });
        Mockito.when(icebergCatalog.getDB(Mockito.any(), Mockito.eq(dbName)))
                .thenReturn(new Database(1, dbName));
        Mockito.when(icebergCatalog.getIcebergCatalogType()).thenReturn(IcebergCatalogType.HIVE_CATALOG);

        AtomicInteger refreshOtherFeCalls = new AtomicInteger();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public Future<?> refreshOthersFeTableAsync(TableName table, List<String> partitionNames) {
                refreshOtherFeCalls.incrementAndGet();
                return CompletableFuture.completedFuture(null);
            }
        };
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

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        metadata.getTable(connectContext, dbName, tableName);

        TruncateTableStmt stmt = new TruncateTableStmt(
                createTableRef(new TableName(CATALOG_NAME, dbName, tableName)));
        StarRocksConnectorException exception = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.truncateTable(stmt, connectContext));
        metadata.getTable(connectContext, dbName, tableName);

        stateUnknownTable.refresh();
        List<FileScanTask> remainingFiles = Lists.newArrayList(stateUnknownTable.newScan().planFiles());
        Assertions.assertAll(
                () -> Assertions.assertTrue(exception.getCause() instanceof CommitStateUnknownException),
                () -> Assertions.assertEquals(0, remainingFiles.size()),
                () -> Assertions.assertEquals(3, catalogGetTableCalls.get(),
                        "unknown commit state must reload the IcebergMetadata.tables entry"),
                () -> Mockito.verify(icebergCatalog).invalidateTableCache(dbName, tableName),
                () -> Mockito.verify(icebergCatalog).invalidatePartitionCache(dbName, tableName),
                () -> Assertions.assertEquals(1, refreshOtherFeCalls.get()));
    }

    @Test
    public void testTruncateTableDoesNotInvalidateCachesWhenCommitFails() throws Exception {
        String dbName = "iceberg_db";
        String tableName = "iceberg_table";
        mockedNativeTableB.updateProperties().set(TableProperties.COMMIT_NUM_RETRIES, "0").commit();
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();

        AtomicInteger catalogGetTableCalls = new AtomicInteger();
        IcebergCatalog icebergCatalog = Mockito.mock(IcebergCatalog.class);
        Mockito.when(icebergCatalog.getTable(Mockito.any(), Mockito.eq(dbName), Mockito.eq(tableName)))
                .thenAnswer(invocation -> {
                    catalogGetTableCalls.incrementAndGet();
                    return mockedNativeTableB;
                });
        Mockito.when(icebergCatalog.getDB(Mockito.any(), Mockito.eq(dbName)))
                .thenReturn(new Database(1, dbName));
        Mockito.when(icebergCatalog.getIcebergCatalogType()).thenReturn(IcebergCatalogType.HIVE_CATALOG);

        AtomicInteger refreshOtherFeCalls = new AtomicInteger();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public Future<?> refreshOthersFeTableAsync(TableName table, List<String> partitionNames) {
                refreshOtherFeCalls.incrementAndGet();
                return CompletableFuture.completedFuture(null);
            }
        };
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

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        metadata.getTable(connectContext, dbName, tableName);
        mockedNativeTableB.ops().failCommits(1);

        TruncateTableStmt stmt = new TruncateTableStmt(
                createTableRef(new TableName(CATALOG_NAME, dbName, tableName)));
        StarRocksConnectorException exception = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.truncateTable(stmt, connectContext));
        metadata.getTable(connectContext, dbName, tableName);

        mockedNativeTableB.refresh();
        List<FileScanTask> remainingFiles = Lists.newArrayList(mockedNativeTableB.newScan().planFiles());
        Assertions.assertAll(
                () -> Assertions.assertTrue(exception.getMessage().contains("Failed to truncate iceberg table")),
                () -> Assertions.assertEquals(1, remainingFiles.size()),
                () -> Assertions.assertEquals(2, catalogGetTableCalls.get(),
                        "failed commit must retain the IcebergMetadata.tables entry"),
                () -> Mockito.verify(icebergCatalog, Mockito.never()).invalidateTableCache(dbName, tableName),
                () -> Mockito.verify(icebergCatalog, Mockito.never()).invalidatePartitionCache(dbName, tableName),
                () -> Assertions.assertEquals(0, refreshOtherFeCalls.get()));
    }

    @Test
    public void testNormalCreateDb() throws AlreadyExistsException, DdlException {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);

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
                Executors.newSingleThreadExecutor(), null);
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
                Executors.newSingleThreadExecutor(), null);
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
            public void logAddAnalyzeJob(AnalyzeJob job, WALApplier walApplier) {
                walApplier.apply(job);
            }

            @Mock
            public void logRemoveAnalyzeJob(AnalyzeJob job, WALApplier walApplier) {
                walApplier.apply(job);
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
            metadata.dropTable(connectContext, new DropTableStmt(false,
                    new TableRef(QualifiedName.of(Lists.newArrayList(CATALOG_NAME,
                            "iceberg_db", "table1")), null, NodePosition.ZERO), true));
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
            metadata.dropTable(connectContext, new DropTableStmt(false,
                    new TableRef(QualifiedName.of(Lists.newArrayList(CATALOG_NAME,
                            "iceberg_db", "table1")), null, NodePosition.ZERO), true));
        } catch (Exception e) {
            Assertions.fail();
        }
    }

    @Test
    public void testDropTableWithMissingMetadataFile() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);

        String missingMetadata = "File does not exist: oss://bucket/db/table1/metadata/00000-abc.metadata.json";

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
                new TableRef(QualifiedName.of(Lists.newArrayList(CATALOG_NAME,
                        "iceberg_db", "table1")), null, NodePosition.ZERO), true));
    }

    @Test
    public void testDropTableWithMissingMetadataFileNotWrapped() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);

        // Without the caching catalog the raw NotFoundException reaches IcebergMetadata.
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
                new TableRef(QualifiedName.of(Lists.newArrayList(CATALOG_NAME,
                        "iceberg_db", "table1")), null, NodePosition.ZERO), false));
    }

    @Test
    public void testDropViewKeepsFailingWhenMetadataFileIsMissing() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);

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
                        new TableRef(QualifiedName.of(Lists.newArrayList(CATALOG_NAME,
                                "iceberg_db", "table1")), null, NodePosition.ZERO), true, false)));
    }

    @Test
    public void testDropTableKeepsFailingWhenMetadataIsUnreadable() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);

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
                        new TableRef(QualifiedName.of(Lists.newArrayList(CATALOG_NAME,
                                "iceberg_db", "table1")), null, NodePosition.ZERO), true)));
    }

    @Test
    public void testDropTableWithMissingMetadataFileDropsStatistics() throws AlreadyExistsException {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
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
            public void logAddAnalyzeJob(AnalyzeJob job, WALApplier walApplier) {
                walApplier.apply(job);
            }

            @Mock
            public void logRemoveAnalyzeJob(AnalyzeJob job, WALApplier walApplier) {
                walApplier.apply(job);
            }

            @Mock
            public void logAddExternalBasicStatsMeta(ExternalBasicStatsMeta meta, WALApplier walApplier) {
                walApplier.apply(meta);
            }

            @Mock
            public void logRemoveExternalBasicStatsMeta(ExternalBasicStatsMeta meta, WALApplier walApplier) {
                walApplier.apply(meta);
            }

            @Mock
            public void logAddExternalHistogramStatsMeta(ExternalHistogramStatsMeta meta, WALApplier walApplier) {
                walApplier.apply(meta);
            }

            @Mock
            public void logRemoveExternalHistogramStatsMeta(ExternalHistogramStatsMeta meta, WALApplier walApplier) {
                walApplier.apply(meta);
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
                new TableRef(QualifiedName.of(Lists.newArrayList(CATALOG_NAME, dbName, tableName)),
                        null, NodePosition.ZERO), true));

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
                Executors.newSingleThreadExecutor(), null);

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
                        new TableRef(QualifiedName.of(Lists.newArrayList(CATALOG_NAME,
                                "iceberg_db", "table1")), null, NodePosition.ZERO), true)));
    }

    @Test
    public void testDropDbFailed() {
        HiveCatalog hiveCatalog = Mockito.mock(HiveCatalog.class);
        Mockito.when(hiveCatalog.name()).thenReturn(CATALOG_NAME);
        Mockito.when(hiveCatalog.loadNamespaceMetadata(Namespace.of("iceberg_db")))
                .thenThrow(new RuntimeException("Hive metastore unavailable"));
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(hiveCatalog, new Configuration());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);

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
        Mockito.verify(hiveCatalog).loadNamespaceMetadata(Namespace.of("iceberg_db"));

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
                Executors.newSingleThreadExecutor(), null);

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

        // Mock NodeMgr and Frontend for commit audit info
        new MockUp<NodeMgr>() {
            @Mock
            public Frontend getMySelf() {
                Frontend frontend = new Frontend(FrontendNodeType.LEADER, "test-fe", "127.0.0.1", 9010);
                return frontend;
            }
        };

        new MockUp<Frontend>() {
            @Mock
            public String getFeVersion() {
                return "test-version-3.5.0";
            }
        };

        // Set ConnectContext to ensure commit audit info can get the current user
        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo),
                null, null, connectContext);

        // Verify snapshot summary contains commit audit info
        mockedNativeTableA.refresh();
        Snapshot snapshot = mockedNativeTableA.currentSnapshot();
        Assertions.assertNotNull(snapshot, "Current snapshot should exist");
        Map<String, String> summary = snapshot.summary();
        Assertions.assertEquals("StarRocks", summary.get("engine-name"),
                "Snapshot summary should contain engine-name=StarRocks");
        Assertions.assertEquals("test-version-3.5.0", summary.get("engine-version"),
                "Snapshot summary should contain engine-version");
        Assertions.assertEquals("root", summary.get("starrocks_user"),
                "Snapshot summary should contain starrocks_user");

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

        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo),
                null, null, connectContext);
        mockedNativeTableA.refresh();

        // Verify overwrite operation also has commit audit info
        snapshot = mockedNativeTableA.currentSnapshot();
        Assertions.assertNotNull(snapshot, "Current snapshot should exist after overwrite");
        summary = snapshot.summary();
        Assertions.assertEquals("StarRocks", summary.get("engine-name"),
                "Snapshot summary should contain engine-name=StarRocks after overwrite");
        Assertions.assertEquals("test-version-3.5.0", summary.get("engine-version"),
                "Snapshot summary should contain engine-version after overwrite");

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
    public void testFinishSinkRejectsMissingDataKeyOnEncryptedTable() {
        // Regression test for the rolling-upgrade fail-open. The guard used to be keyed on
        // isSetFile_dek(): a BE without encryption support ignores the unknown optional thrift field,
        // writes plaintext, and returns NO key -- so the check was skipped entirely and the plaintext
        // file was committed into an encrypted table. The requirement must come from the TABLE.
        //
        // file_dek is deliberately NOT set below. If the guard is ever keyed on the BE's response
        // again, this test fails.
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        // Declared via a mocked property map: TableTestBase builds format-v2 tables and
        // EncryptionUtil.checkCompatibility rejects encryption.key-id below v3.
        new MockUp<BaseTable>() {
            @Mock
            public Map<String, String> properties() {
                return ImmutableMap.of(TableProperties.ENCRYPTION_TABLE_KEY, "some-kms-key");
            }
        };
        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TIcebergDataFile tIcebergDataFile = new TIcebergDataFile();
        tIcebergDataFile.setPath(mockedNativeTableA.location() + "/data/data_bucket=0/plain.parquet");
        tIcebergDataFile.setFormat("parquet");
        tIcebergDataFile.setRecord_count(10);
        tIcebergDataFile.setSplit_offsets(Lists.newArrayList(4L));
        tIcebergDataFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=0/");
        tIcebergDataFile.setFile_size_in_bytes(2000);
        tIcebergDataFile.setPartition_null_fingerprint("0");

        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);

        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.finishSink("iceberg_db", "iceberg_table",
                        Lists.newArrayList(tSinkCommitInfo), null, null, connectContext));
        Assertions.assertTrue(e.getMessage().contains("returned no data encryption key"), e.getMessage());
    }

    private StarRocksConnectorException finishSinkRefusal(Map<String, String> tableProperties, byte[] dek,
                                                          byte[] aadPrefix) {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());
        if (tableProperties != null) {
            // Mocked property map: TableTestBase builds format-v2 tables and EncryptionUtil.checkCompatibility
            // rejects encryption.key-id below v3.
            new MockUp<BaseTable>() {
                @Mock
                public Map<String, String> properties() {
                    return tableProperties;
                }
            };
        }
        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TIcebergDataFile tIcebergDataFile = new TIcebergDataFile();
        tIcebergDataFile.setPath(mockedNativeTableA.location() + "/data/data_bucket=0/enc.parquet");
        tIcebergDataFile.setFormat("parquet");
        tIcebergDataFile.setRecord_count(10);
        tIcebergDataFile.setSplit_offsets(Lists.newArrayList(4L));
        tIcebergDataFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=0/");
        tIcebergDataFile.setFile_size_in_bytes(2000);
        tIcebergDataFile.setPartition_null_fingerprint("0");
        if (dek != null) {
            tIcebergDataFile.setFile_dek(dek);
        }
        if (aadPrefix != null) {
            tIcebergDataFile.setAad_prefix(aadPrefix);
        }
        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);

        return Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.finishSink("iceberg_db", "iceberg_table",
                        Lists.newArrayList(tSinkCommitInfo), null, null, connectContext));
    }

    @Test
    public void testFinishSinkRejectsAnEncryptedFileOnATableThatNoLongerDeclaresEncryption() {
        // The commit re-reads the table. If encryption.key-id was removed after the sink was planned, BE has
        // already encrypted the file; committing it without a key would make it unreadable forever.
        StarRocksConnectorException e = finishSinkRefusal(null, new byte[16], new byte[16]);
        Assertions.assertTrue(e.getMessage().contains("no longer declares encryption"), e.getMessage());
    }

    @Test
    public void testFinishSinkRejectsAnEncryptedFileWithoutItsAadPrefix() {
        // BE withholds the AAD prefix from the file, so key_metadata holds the only copy. Committing without
        // it (or with a wrong length) records a file no reader can authenticate.
        Map<String, String> encrypted = ImmutableMap.of(TableProperties.ENCRYPTION_TABLE_KEY, "some-kms-key");
        StarRocksConnectorException missing = finishSinkRefusal(encrypted, new byte[16], null);
        Assertions.assertTrue(missing.getMessage().contains("returned no AAD prefix"), missing.getMessage());
        StarRocksConnectorException shortPrefix = finishSinkRefusal(encrypted, new byte[16], new byte[8]);
        Assertions.assertTrue(shortPrefix.getMessage().contains("8-byte AAD prefix"), shortPrefix.getMessage());
    }

    @Test
    public void testFinishSinkRejectsWrongLengthDataKey() {
        // A data key shorter than the table's encryption.data-key-length must not be committed.
        // Nothing downstream re-checks it: the key goes straight into key_metadata, so a file
        // encrypted below the table's declared strength would become part of the table silently.
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        // Partial-mock IcebergMetadata.getTable, not the catalog: finishSink calls getTable, which
        // calls getDb, which reaches HiveCatalog.loadNamespaceMetadata and tries to open a real Hive
        // Metastore connection. Mocking IcebergHiveCatalog.getTable does not intercept that, so the
        // test failed with RuntimeMetaException instead of reaching the guard. This is the same
        // pattern testFinishSink above uses.
        // The guard is keyed on the TABLE declaring encryption, not on what BE returned, so the
        // property has to be present for the length check to be reached at all. Declared via a mocked
        // property map because TableTestBase builds format-v2 tables and EncryptionUtil.checkCompatibility
        // rejects encryption.key-id below v3.
        new MockUp<BaseTable>() {
            @Mock
            public Map<String, String> properties() {
                return ImmutableMap.of(TableProperties.ENCRYPTION_TABLE_KEY, "some-kms-key");
            }
        };
        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TIcebergDataFile tIcebergDataFile = new TIcebergDataFile();
        tIcebergDataFile.setPath(mockedNativeTableA.location() + "/data/data_bucket=0/enc.parquet");
        tIcebergDataFile.setFormat("parquet");
        tIcebergDataFile.setRecord_count(10);
        tIcebergDataFile.setSplit_offsets(Lists.newArrayList(4L));
        tIcebergDataFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=0/");
        tIcebergDataFile.setFile_size_in_bytes(2000);
        tIcebergDataFile.setPartition_null_fingerprint("0");
        // The table carries no encryption.data-key-length, so Iceberg's default of 16 applies.
        // An 8-byte key is therefore a downgrade and has to be refused.
        tIcebergDataFile.setFile_dek(new byte[8]);
        tIcebergDataFile.setAad_prefix(new byte[16]);

        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);

        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.finishSink("iceberg_db", "iceberg_table",
                        Lists.newArrayList(tSinkCommitInfo), null, null, connectContext));
        Assertions.assertTrue(e.getMessage().contains("8-byte data key"), e.getMessage());
    }

    @Test
    public void testFinishSinkRefusesAPositionDeleteFileOnAnEncryptedTable() {
        // An encrypted table is format version 3, where Iceberg accepts only deletion vectors, and StarRocks
        // writes Parquet position deletes. Planning refuses the statements that write them; the commit refuses
        // one that got past it, even when it carries a key. file_content routes this file down the delete path.
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        new MockUp<BaseTable>() {
            @Mock
            public Map<String, String> properties() {
                return ImmutableMap.of(TableProperties.ENCRYPTION_TABLE_KEY, "some-kms-key");
            }
        };
        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TIcebergDataFile deleteFile = new TIcebergDataFile();
        deleteFile.setPath(mockedNativeTableA.location() + "/data/data_bucket=0/deletes.parquet");
        deleteFile.setFormat("parquet");
        deleteFile.setRecord_count(3);
        deleteFile.setSplit_offsets(Lists.newArrayList(4L));
        deleteFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=0/");
        deleteFile.setFile_size_in_bytes(500);
        deleteFile.setPartition_null_fingerprint("0");
        deleteFile.setFile_content(TIcebergFileContent.POSITION_DELETES);
        deleteFile.setFile_dek(new byte[16]);
        deleteFile.setAad_prefix(new byte[16]);

        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(deleteFile);

        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.finishSink("iceberg_db", "iceberg_table",
                        Lists.newArrayList(tSinkCommitInfo), null, null, connectContext));
        Assertions.assertTrue(e.getMessage().contains("position delete files are not supported"), e.getMessage());
    }

    @Test
    public void testFinishSinkRejectsEqualityDeleteFiles() {
        // StarRocks emits no equality deletes, and finishSink's dispatch is a two-way split on
        // POSITION_DELETES -- so without this guard an equality-delete file falls into the data-file
        // arm and is committed as a DataFile, ADDING its rows to the table instead of deleting
        // anything. Refused for any table, encrypted or not; on an encrypted one it would also
        // expose the column values it matches on. The check is a full pass over the file list on
        // purpose: the flag scan after it short-circuits, so a per-file check there would miss an
        // equality delete that is not first -- which is why this fixture puts a data file first.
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

        TIcebergDataFile dataFile = new TIcebergDataFile();
        dataFile.setPath(mockedNativeTableA.location() + "/data/data_bucket=0/data.parquet");
        dataFile.setFormat("parquet");
        dataFile.setRecord_count(10);
        dataFile.setSplit_offsets(Lists.newArrayList(4L));
        dataFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=0/");
        dataFile.setFile_size_in_bytes(2000);
        dataFile.setPartition_null_fingerprint("0");
        TSinkCommitInfo dataCommitInfo = new TSinkCommitInfo();
        dataCommitInfo.setIs_overwrite(false);
        dataCommitInfo.setIceberg_data_file(dataFile);

        TIcebergDataFile eqDelete = new TIcebergDataFile();
        eqDelete.setPath(mockedNativeTableA.location() + "/data/data_bucket=0/eq-deletes.parquet");
        eqDelete.setFormat("parquet");
        eqDelete.setRecord_count(3);
        eqDelete.setSplit_offsets(Lists.newArrayList(4L));
        eqDelete.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=0/");
        eqDelete.setFile_size_in_bytes(500);
        eqDelete.setPartition_null_fingerprint("0");
        eqDelete.setFile_content(TIcebergFileContent.EQUALITY_DELETES);
        TSinkCommitInfo eqCommitInfo = new TSinkCommitInfo();
        eqCommitInfo.setIs_overwrite(false);
        eqCommitInfo.setIceberg_data_file(eqDelete);

        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.finishSink("iceberg_db", "iceberg_table",
                        Lists.newArrayList(dataCommitInfo, eqCommitInfo), null, null, connectContext));
        Assertions.assertTrue(e.getMessage().contains("equality-delete files are not supported"), e.getMessage());
    }

    @Test
    public void testFinishSinkRecordsKeyMetadataOnAnEncryptedFile() {
        // The refusals are all tested; this tests the thing they protect. Without an assertion here,
        // dropping builder.withEncryptionKeyMetadata(...) leaves the whole suite green while every
        // encrypted file StarRocks writes becomes undecryptable by anything, StarRocks included --
        // the DEK would exist only in the BE process that generated it.
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        // Declared via a mocked property map: TableTestBase builds format-v2 tables and
        // EncryptionUtil.checkCompatibility rejects encryption.key-id below v3.
        // The commit records audit info about this FE.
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
        new MockUp<BaseTable>() {
            @Mock
            public Map<String, String> properties() {
                return ImmutableMap.of(TableProperties.ENCRYPTION_TABLE_KEY, "some-kms-key");
            }
        };
        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        byte[] dek = new byte[TableProperties.ENCRYPTION_DEK_LENGTH_DEFAULT];
        for (int i = 0; i < dek.length; i++) {
            dek[i] = (byte) (i + 1);
        }
        byte[] aadPrefix = new byte[16];
        for (int i = 0; i < aadPrefix.length; i++) {
            aadPrefix[i] = (byte) (0x40 + i);
        }

        String path = mockedNativeTableA.location() + "/data/data_bucket=0/encrypted.parquet";
        TIcebergDataFile tIcebergDataFile = new TIcebergDataFile();
        tIcebergDataFile.setPath(path);
        tIcebergDataFile.setFormat("parquet");
        tIcebergDataFile.setRecord_count(10);
        tIcebergDataFile.setSplit_offsets(Lists.newArrayList(4L));
        tIcebergDataFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=0/");
        tIcebergDataFile.setFile_size_in_bytes(2000);
        tIcebergDataFile.setPartition_null_fingerprint("0");
        tIcebergDataFile.setFile_dek(dek);
        tIcebergDataFile.setAad_prefix(aadPrefix);

        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);

        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo),
                null, null, connectContext);
        mockedNativeTableA.refresh();

        List<FileScanTask> tasks = Lists.newArrayList(mockedNativeTableA.newScan().planFiles());
        Assertions.assertEquals(1, tasks.size());
        DataFile committed = tasks.get(0).file();
        Assertions.assertEquals(path, committed.path());
        Assertions.assertNotNull(committed.keyMetadata(),
                "an encrypted table's committed file must carry key_metadata or nothing can decrypt it");

        // Round-trip it: the bytes must be the DEK and prefix that went in, in Iceberg's own format.
        StarRocksKeyMetadata.Parsed parsed = StarRocksKeyMetadata.parse(committed.keyMetadata());
        Assertions.assertArrayEquals(dek, parsed.dek, "key_metadata must carry the DEK the BE returned");
        Assertions.assertArrayEquals(aadPrefix, parsed.aadPrefix, "key_metadata must carry the AAD prefix");
    }

    @Test
    public void testFinishSink2() {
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
                Executors.newSingleThreadExecutor(), null);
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
    public void testFinishSinkV3RowLineageAutoMaintenance() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        TestTables.TestTable mockedNativeTableV3 = create(SCHEMA_A, SPEC_A, "tv3_lineage", 3);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableV3, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        String partitionPath = mockedNativeTableV3.location() + "/data/data_bucket=0/";
        long initialNextRowId = ((BaseTable) mockedNativeTableV3).operations().current().nextRowId();
        String firstPath = partitionPath + "c1.parquet";
        long firstRecordCount = 10;
        TSinkCommitInfo firstCommitInfo = new TSinkCommitInfo();
        TIcebergDataFile firstDataFile = new TIcebergDataFile();
        firstDataFile.setPath(firstPath);
        firstDataFile.setFormat("parquet");
        firstDataFile.setRecord_count(firstRecordCount);
        firstDataFile.setFile_size_in_bytes(1024);
        firstDataFile.setPartition_path(partitionPath);
        firstDataFile.setSplit_offsets(Lists.newArrayList(4L));
        firstDataFile.setPartition_null_fingerprint("0");
        firstCommitInfo.setIs_overwrite(false);
        firstCommitInfo.setIceberg_data_file(firstDataFile);

        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(firstCommitInfo), null);
        mockedNativeTableV3.refresh();

        Snapshot firstSnapshot = mockedNativeTableV3.currentSnapshot();
        Assertions.assertNotNull(firstSnapshot);
        Assertions.assertNotNull(firstSnapshot.firstRowId());
        Assertions.assertEquals(initialNextRowId, firstSnapshot.firstRowId().longValue());
        Assertions.assertEquals(initialNextRowId + firstRecordCount,
                ((BaseTable) mockedNativeTableV3).operations().current().nextRowId());
        ManifestFile firstManifest = firstSnapshot.dataManifests(mockedNativeTableV3.io()).get(0);
        Assertions.assertNotNull(firstManifest.firstRowId());
        Assertions.assertEquals(initialNextRowId, firstManifest.firstRowId().longValue());

        List<FileScanTask> firstFileScanTasks = Lists.newArrayList(mockedNativeTableV3.newScan().planFiles());
        Assertions.assertEquals(1, firstFileScanTasks.size());
        DataFile firstCommittedFile = firstFileScanTasks.get(0).file();
        Assertions.assertNotNull(firstCommittedFile.firstRowId());
        Assertions.assertEquals(initialNextRowId, firstCommittedFile.firstRowId().longValue());
        Assertions.assertNotNull(firstCommittedFile.dataSequenceNumber());
        Assertions.assertEquals(firstSnapshot.sequenceNumber(), firstCommittedFile.dataSequenceNumber().longValue());

        long secondStartRowId = ((BaseTable) mockedNativeTableV3).operations().current().nextRowId();
        String secondPath = partitionPath + "c2.parquet";
        long secondRecordCount = 15;
        TSinkCommitInfo secondCommitInfo = new TSinkCommitInfo();
        TIcebergDataFile secondDataFile = new TIcebergDataFile();
        secondDataFile.setPath(secondPath);
        secondDataFile.setFormat("parquet");
        secondDataFile.setRecord_count(secondRecordCount);
        secondDataFile.setFile_size_in_bytes(2048);
        secondDataFile.setPartition_path(partitionPath);
        secondDataFile.setSplit_offsets(Lists.newArrayList(4L));
        secondDataFile.setPartition_null_fingerprint("0");
        secondCommitInfo.setIs_overwrite(false);
        secondCommitInfo.setIceberg_data_file(secondDataFile);

        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(secondCommitInfo), null);
        mockedNativeTableV3.refresh();

        Snapshot secondSnapshot = mockedNativeTableV3.currentSnapshot();
        Assertions.assertNotNull(secondSnapshot);
        Assertions.assertNotNull(secondSnapshot.firstRowId());
        Assertions.assertEquals(secondStartRowId, secondSnapshot.firstRowId().longValue());
        Assertions.assertEquals(secondStartRowId + secondRecordCount,
                ((BaseTable) mockedNativeTableV3).operations().current().nextRowId());

        List<FileScanTask> secondFileScanTasks = Lists.newArrayList(mockedNativeTableV3.newScan().planFiles());
        Assertions.assertEquals(2, secondFileScanTasks.size());
        Map<String, Long> firstRowIdByPath = new HashMap<>();
        for (FileScanTask task : secondFileScanTasks) {
            firstRowIdByPath.put(task.file().path().toString(), task.file().firstRowId());
        }
        Assertions.assertEquals(initialNextRowId, firstRowIdByPath.get(firstPath).longValue());
        Assertions.assertEquals(secondStartRowId, firstRowIdByPath.get(secondPath).longValue());
    }

    @Test
    public void testFinishSink3() {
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

        // Error types are preserved and rethrown directly (not wrapped) by commit queue
        Error error = Assertions.assertThrows(InternalError.class,
                () -> metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null));
        Assertions.assertTrue(error.getMessage().contains("Invalid partition and fingerprint size"));

    }

    @Test
    public void testFinishSink4() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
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
                Executors.newSingleThreadExecutor(), null);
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
                Executors.newSingleThreadExecutor(), null);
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
    public void testFinishSinkSkipsEmptyCommit() {
        // Zero-row INSERT / UPDATE / DELETE should NOT produce a new snapshot.
        // Empty DML would otherwise pollute snapshot history and confuse
        // downstream CDC consumers.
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

        // Case 1: empty commitInfos against a fresh table — no snapshot should appear.
        mockedNativeTableA.refresh();
        Assertions.assertNull(mockedNativeTableA.currentSnapshot(),
                "Precondition: fresh table has no snapshot");

        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(), null);

        mockedNativeTableA.refresh();
        Assertions.assertNull(mockedNativeTableA.currentSnapshot(),
                "Empty commitInfos must not create a snapshot");

        // Case 2: after a real commit, a subsequent empty commit must not advance the snapshot.
        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        TIcebergDataFile tIcebergDataFile = new TIcebergDataFile();
        tIcebergDataFile.setPath(mockedNativeTableA.location() + "/data/data_bucket=0/c.parquet");
        tIcebergDataFile.setFormat("parquet");
        tIcebergDataFile.setRecord_count(10);
        tIcebergDataFile.setSplit_offsets(Lists.newArrayList(4L));
        tIcebergDataFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=0/");
        tIcebergDataFile.setFile_size_in_bytes(2000);
        tIcebergDataFile.setPartition_null_fingerprint("0");
        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);

        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null);
        mockedNativeTableA.refresh();
        long snapshotIdAfterRealCommit = mockedNativeTableA.currentSnapshot().snapshotId();

        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(), null);
        mockedNativeTableA.refresh();
        Assertions.assertEquals(snapshotIdAfterRealCommit, mockedNativeTableA.currentSnapshot().snapshotId(),
                "Empty commitInfos after a real commit must not advance the snapshot");
    }

    @Test
    public void testFinishSinkWithCommitFailed(@Mocked IcebergMetadata.Append append) throws IOException {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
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
    public void testFinishSinkDeletesFilesWhenBuildingDataFileFails() throws IOException {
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

        File fakeFile = File.createTempFile("junit", null, temp);
        Assertions.assertTrue(fakeFile.exists());
        TIcebergDataFile tIcebergDataFile = new TIcebergDataFile();
        tIcebergDataFile.setPath(fakeFile.getPath());
        tIcebergDataFile.setFormat("parquet");
        tIcebergDataFile.setRecord_count(10);
        tIcebergDataFile.setSplit_offsets(Lists.newArrayList(4L));
        // A bucket value that is not an integer: building the DataFile fails before the commit.
        tIcebergDataFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=not_a_number/");
        tIcebergDataFile.setFile_size_in_bytes(2000);
        TSinkCommitInfo tSinkCommitInfo = new TSinkCommitInfo();
        tSinkCommitInfo.setIs_overwrite(false);
        tSinkCommitInfo.setIceberg_data_file(tIcebergDataFile);

        long snapshotId = mockedNativeTableA.currentSnapshot() == null ? -1 :
                mockedNativeTableA.currentSnapshot().snapshotId();
        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(tSinkCommitInfo), null));
        // The BE-written file is not left behind as an orphan, and nothing was committed.
        Assertions.assertFalse(fakeFile.exists());
        mockedNativeTableA.refresh();
        Assertions.assertEquals(snapshotId, mockedNativeTableA.currentSnapshot() == null ? -1 :
                mockedNativeTableA.currentSnapshot().snapshotId());
    }

    @Test
    public void testGetRemoteFile() throws IOException {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("k2", INT));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, mockedNativeTableB, Maps.newHashMap());

        mockedNativeTableB.newAppend().appendFile(FILE_B_1).appendFile(FILE_B_2).commit();
        mockedNativeTableB.refresh();

        long snapshotId = mockedNativeTableB.currentSnapshot().snapshotId();
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.GE,
                new ColumnRefOperator(1, INT, "k2", true), ConstantOperator.createInt(1));
        List<RemoteFileInfo> res = metadata.getRemoteFiles(icebergTable,
                GetRemoteFilesParams.newBuilder().setTableVersionRange(TvrTableSnapshot.of(Optional.of(snapshotId)))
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
                GetRemoteFilesParams.newBuilder().setTableVersionRange(TvrTableSnapshot.of(Optional.of(snapshotId)))
                        .setPredicate(predicate).setFieldNames(Lists.newArrayList()).setLimit(10).build());
        Assertions.assertEquals(1, res.size());
        Assertions.assertEquals(3, ((IcebergRemoteFileInfo) res.get(0)).getFileScanTask().file().recordCount());

        PredicateSearchKey filter = PredicateSearchKey.of("db", "table", emptyParams);
        Assertions.assertEquals(
                "Filter{databaseName='db', tableName='table', version=Snapshot@(1), predicate=true, " +
                        "enableColumnStats=false, statsColumns=null}",
                filter.toString());
    }

    @Test
    public void testGetRemoteFileAfterDroppingEqualityDeleteColumn() throws Exception {
        // An equality delete keyed on k3 whose column was dropped afterwards. The delete index resolves k3 against
        // all table schemas; the current schema alone no longer has it.
        Schema schema = new Schema(required(1, "k1", Types.IntegerType.get()),
                required(2, "k2", Types.IntegerType.get()), required(3, "k3", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.unpartitioned();
        TestTables.TestTable table = create(schema, spec, "tbDroppedEqColumn", 2);
        Function<Integer, Map<Integer, ByteBuffer>> k3Bound =
                value -> Map.of(3, Conversions.toByteBuffer(Types.IntegerType.get(), value));
        DataFile dataFile = DataFiles.builder(spec).withPath("/path/to/tbDroppedEqColumn-data.parquet")
                .withFileSizeInBytes(20)
                .withMetrics(new Metrics(3L, null, null, null, null, k3Bound.apply(1), k3Bound.apply(5)))
                .build();
        DeleteFile eqDelete = FileMetadata.deleteFileBuilder(spec).ofEqualityDeletes(3)
                .withPath("/path/to/tbDroppedEqColumn-eq.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10)
                .withMetrics(new Metrics(1L, null, null, null, null, k3Bound.apply(2), k3Bound.apply(2)))
                .build();
        table.newAppend().appendFile(dataFile).commit();
        table.newRowDelta().addDeletes(eqDelete).commit();
        table.updateSchema().deleteColumn("k3").commit();
        // A loaded table binds every partition spec to the current schema, which has no k3 any more. The in-memory
        // test metadata still holds the specs bound at creation, so round-trip it through JSON as a load would.
        TableMetadata current = table.ops().current();
        table.ops().commit(current, TableMetadataParser.fromJson(TableMetadataParser.toJson(current)));
        table.refresh();
        Assertions.assertNull(table.specs().get(spec.specId()).schema().findField(3));
        // A write after the drop, so the scanned snapshot's schema has no k3 either.
        DataFile laterFile = DataFiles.builder(spec).withPath("/path/to/tbDroppedEqColumn-later.parquet")
                .withFileSizeInBytes(20).withRecordCount(1).build();
        table.newAppend().appendFile(laterFile).commit();

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "tbDroppedEqColumn", "", Lists.newArrayList(new Column("k1", INT), new Column("k2", INT)), table,
                Maps.newHashMap());
        List<RemoteFileInfo> res = metadata.getRemoteFiles(icebergTable, GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(TvrTableSnapshot.of(Optional.of(table.currentSnapshot().snapshotId())))
                .setFieldNames(Lists.newArrayList()).build());
        Map<String, List<String>> deletesByDataFile = res.stream()
                .map(f -> ((IcebergRemoteFileInfo) f).getFileScanTask())
                .collect(Collectors.toMap(task -> task.file().location(),
                        task -> task.deletes().stream().map(DeleteFile::location).collect(Collectors.toList())));
        // The equality delete still applies to the file written before it, not to the later one.
        Assertions.assertEquals(Map.of(dataFile.location(), List.of(eqDelete.location()),
                laterFile.location(), List.of()), deletesByDataFile);
    }

    @Test
    public void testGetRemoteFileKeepsOnlyNeededDeleteFileStats() throws Exception {
        // Planned delete files are cached; they keep only the stats used to match them to data files: file_path
        // for position deletes, the equality columns for equality deletes.
        Schema schema = new Schema(required(1, "k1", Types.IntegerType.get()),
                required(2, "k2", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.unpartitioned();
        TestTables.TestTable table = create(schema, spec, "tbDeleteFileStats", 2);
        DataFile dataFile = DataFiles.builder(spec).withPath("/path/to/tbDeleteFileStats-data.parquet")
                .withFileSizeInBytes(20).withRecordCount(3).build();
        int filePathId = MetadataColumns.DELETE_FILE_PATH.fieldId();
        int posId = MetadataColumns.DELETE_FILE_POS.fieldId();
        ByteBuffer path = Conversions.toByteBuffer(Types.StringType.get(), dataFile.location());
        ByteBuffer pos = Conversions.toByteBuffer(Types.LongType.get(), 0L);
        DeleteFile posDelete = FileMetadata.deleteFileBuilder(spec).ofPositionDeletes()
                .withPath("/path/to/tbDeleteFileStats-pos.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10)
                .withMetrics(new Metrics(1L, null, null, null, null,
                        Map.of(filePathId, path, posId, pos), Map.of(filePathId, path, posId, pos)))
                .build();
        ByteBuffer one = Conversions.toByteBuffer(Types.IntegerType.get(), 1);
        DeleteFile eqDelete = FileMetadata.deleteFileBuilder(spec).ofEqualityDeletes(2)
                .withPath("/path/to/tbDeleteFileStats-eq.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10)
                .withMetrics(new Metrics(1L, null, null, null, null, Map.of(1, one, 2, one), Map.of(1, one, 2, one)))
                .build();
        table.newAppend().appendFile(dataFile).commit();
        table.newRowDelta().addDeletes(posDelete).addDeletes(eqDelete).commit();

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "tbDeleteFileStats", "", Lists.newArrayList(new Column("k1", INT), new Column("k2", INT)), table,
                Maps.newHashMap());
        List<RemoteFileInfo> res = metadata.getRemoteFiles(icebergTable, GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(TvrTableSnapshot.of(Optional.of(table.currentSnapshot().snapshotId())))
                .setFieldNames(Lists.newArrayList()).build());
        Assertions.assertEquals(1, res.size());
        Map<String, DeleteFile> deletes = ((IcebergRemoteFileInfo) res.get(0)).getFileScanTask().deletes().stream()
                .collect(Collectors.toMap(DeleteFile::location, d -> d));
        Assertions.assertEquals(Set.of(filePathId), deletes.get(posDelete.location()).lowerBounds().keySet());
        Assertions.assertEquals(Set.of(filePathId), deletes.get(posDelete.location()).upperBounds().keySet());
        Assertions.assertEquals(Set.of(2), deletes.get(eqDelete.location()).lowerBounds().keySet());
        Assertions.assertEquals(Set.of(2), deletes.get(eqDelete.location()).upperBounds().keySet());
    }

    @Test
    public void testGetRemoteFileStringDatePartitionPrune() throws Exception {
        // A table partitioned by an identity STRING column holding date strings. A predicate
        // CAST(datestr AS DATETIME) = <ts> must prune to the matching partition StarRocks-side, since Iceberg's
        // native string comparison would render the constant with a time part and wrongly prune every file.
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        TestTables.TestTable table = create(SCHEMA_J, spec, "tbStringDatePart", 1);

        DataFile file0614 = DataFiles.builder(spec)
                .withPath("/path/to/data-0614.parquet").withFileSizeInBytes(20)
                .withPartitionPath("k2=2020-06-14").withRecordCount(3).build();
        DataFile file0615 = DataFiles.builder(spec)
                .withPath("/path/to/data-0615.parquet").withFileSizeInBytes(20)
                .withPartitionPath("k2=2020-06-15").withRecordCount(4).build();
        table.newAppend().appendFile(file0614).appendFile(file0615).commit();
        table.refresh();
        long snapshotId = table.currentSnapshot().snapshotId();

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("id", INT), new Column("k1", INT), new Column("k2", VARCHAR));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, table, Maps.newHashMap());

        // CAST(k2 AS DATETIME) = '2020-06-14 00:00:00' -> only the k2=2020-06-14 file survives.
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(DATETIME, new ColumnRefOperator(3, VARCHAR, "k2", true)),
                ConstantOperator.createDatetime(LocalDateTime.of(2020, 6, 14, 0, 0, 0)));
        List<RemoteFileInfo> res = metadata.getRemoteFiles(icebergTable,
                GetRemoteFilesParams.newBuilder().setTableVersionRange(TvrTableSnapshot.of(Optional.of(snapshotId)))
                        .setPredicate(predicate).setFieldNames(Lists.newArrayList()).setLimit(10).build());
        Assertions.assertEquals(1, res.size());
        Assertions.assertEquals(3, ((IcebergRemoteFileInfo) res.get(0)).getFileScanTask().file().recordCount());

        // A non-matching constant prunes everything.
        ScalarOperator noMatch = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(DATETIME, new ColumnRefOperator(3, VARCHAR, "k2", true)),
                ConstantOperator.createDatetime(LocalDateTime.of(2020, 1, 1, 0, 0, 0)));
        List<RemoteFileInfo> empty = metadata.getRemoteFiles(icebergTable,
                GetRemoteFilesParams.newBuilder().setTableVersionRange(TvrTableSnapshot.of(Optional.of(snapshotId)))
                        .setPredicate(noMatch).setFieldNames(Lists.newArrayList()).setLimit(10).build());
        Assertions.assertEquals(0, empty.size());
    }

    @Test
    public void testGetRemoteFileFunctionOverPartitionColumnsPrune() throws Exception {
        // Conjuncts on identity partition columns the Iceberg expression cannot express (a function over them) are
        // evaluated against each file's partition values, an INT column bound as a number.
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k1").identity("k2").build();
        TestTables.TestTable table = create(SCHEMA_J, spec, "tbFunctionOverPartition", 1);
        DataFile file1 = DataFiles.builder(spec)
                .withPath("/path/to/data-1.parquet").withFileSizeInBytes(20)
                .withPartitionPath("k1=1/k2=2020-06-14").withRecordCount(3).build();
        DataFile file2 = DataFiles.builder(spec)
                .withPath("/path/to/data-2.parquet").withFileSizeInBytes(20)
                .withPartitionPath("k1=2/k2=2020-06-15").withRecordCount(4).build();
        table.newAppend().appendFile(file1).appendFile(file2).commit();
        table.refresh();
        long snapshotId = table.currentSnapshot().snapshotId();

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("id", INT), new Column("k1", INT), new Column("k2", VARCHAR));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, table, Maps.newHashMap());

        ColumnRefOperator k1 = new ColumnRefOperator(2, INT, "k1", true);
        ColumnRefOperator k2 = new ColumnRefOperator(3, VARCHAR, "k2", true);
        com.starrocks.catalog.Function concat = ExprUtils.getBuiltinFunction(FunctionSet.CONCAT,
                new com.starrocks.type.Type[] {VARCHAR},
                com.starrocks.catalog.Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        // concat(k2, '#') = '2020-06-14#'
        ScalarOperator onString = new BinaryPredicateOperator(BinaryType.EQ,
                new CallOperator(FunctionSet.CONCAT, VARCHAR, List.of(k2, ConstantOperator.createVarchar("#")), concat),
                ConstantOperator.createVarchar("2020-06-14#"));
        // CAST(concat(CAST(k1 AS VARCHAR), '0') AS INT) = 20
        ScalarOperator onInt = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(INT, new CallOperator(FunctionSet.CONCAT, VARCHAR,
                        List.of(new CastOperator(VARCHAR, k1), ConstantOperator.createVarchar("0")), concat)),
                ConstantOperator.createInt(20));

        ConnectContext previous = ConnectContext.get();
        ConnectContext.set(connectContext);
        boolean enabled = connectContext.getSessionVariable().isEnableIcebergFunctionPredicatePruning();
        try {
            connectContext.getSessionVariable().setEnableIcebergFunctionPredicatePruning(true);
            List<RemoteFileInfo> res = metadata.getRemoteFiles(icebergTable, GetRemoteFilesParams.newBuilder()
                    .setTableVersionRange(TvrTableSnapshot.of(Optional.of(snapshotId)))
                    .setPredicate(onString).setFieldNames(Lists.newArrayList()).build());
            Assertions.assertEquals(1, res.size());
            Assertions.assertEquals(3, ((IcebergRemoteFileInfo) res.get(0)).getFileScanTask().file().recordCount());

            res = metadata.getRemoteFiles(icebergTable, GetRemoteFilesParams.newBuilder()
                    .setTableVersionRange(TvrTableSnapshot.of(Optional.of(snapshotId)))
                    .setPredicate(onInt).setFieldNames(Lists.newArrayList()).build());
            Assertions.assertEquals(1, res.size());
            Assertions.assertEquals(4, ((IcebergRemoteFileInfo) res.get(0)).getFileScanTask().file().recordCount());

            // switched off: the conjunct prunes no file
            connectContext.getSessionVariable().setEnableIcebergFunctionPredicatePruning(false);
            res = metadata.getRemoteFiles(icebergTable, GetRemoteFilesParams.newBuilder()
                    .setTableVersionRange(TvrTableSnapshot.of(Optional.of(snapshotId)))
                    .setPredicate(onString).setFieldNames(Lists.newArrayList()).build());
            Assertions.assertEquals(2, res.size());
        } finally {
            connectContext.getSessionVariable().setEnableIcebergFunctionPredicatePruning(enabled);
            if (previous == null) {
                ConnectContext.remove();
            } else {
                ConnectContext.set(previous);
            }
        }
    }

    @Test
    public void testStreamingDeleteScanChecksFormatAfterPartitionResidual() throws Exception {
        // An Avro file in a partition the CAST residual drops is never read: a DELETE on the other partition plans.
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        TestTables.TestTable table = create(SCHEMA_J, spec, "tbStreamingDeleteAvro", 1);
        DataFile file0614 = DataFiles.builder(spec).withPath("/path/to/data-0614.parquet").withFileSizeInBytes(20)
                .withPartitionPath("k2=2020-06-14").withRecordCount(3).build();
        DataFile avro0615 = DataFiles.builder(spec).withPath("/path/to/data-0615.avro").withFormat(FileFormat.AVRO)
                .withFileSizeInBytes(20).withPartitionPath("k2=2020-06-15").withRecordCount(4).build();
        table.newAppend().appendFile(file0614).appendFile(avro0615).commit();
        table.refresh();
        long snapshotId = table.currentSnapshot().snapshotId();

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("id", INT), new Column("k1", INT), new Column("k2", VARCHAR));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, table, Maps.newHashMap());
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(DATETIME, new ColumnRefOperator(3, VARCHAR, "k2", true)),
                ConstantOperator.createDatetime(LocalDateTime.of(2020, 6, 14, 0, 0, 0)));
        GetRemoteFilesParams params = IcebergGetRemoteFilesParams.newBuilder()
                .setAllParams(IcebergTableMORParams.EMPTY)
                .setParams(IcebergMORParams.EMPTY)
                .setTableVersionRange(TvrTableSnapshot.of(Optional.of(snapshotId)))
                .setPredicate(predicate)
                .setFieldNames(Lists.newArrayList())
                .setUsedForDelete(true)
                .build();
        RemoteFileInfoSource source = metadata.getRemoteFilesAsync(icebergTable, params);
        List<String> paths = new ArrayList<>();
        while (source.hasMoreOutput()) {
            paths.add(((IcebergRemoteFileInfo) source.getOutput()).getFileScanTask().file().location());
        }
        Assertions.assertEquals(List.of("/path/to/data-0614.parquet"), paths);
    }

    @Test
    public void testGetRemoteFileFailsFastForEncryptedTable() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("k2", INT));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, mockedNativeTableB, Maps.newHashMap());

        mockedNativeTableB.newAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableB.updateProperties().set(TableProperties.ENCRYPTION_TABLE_KEY, "test-key").commit();
        mockedNativeTableB.refresh();

        long snapshotId = mockedNativeTableB.currentSnapshot().snapshotId();
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.GE,
                new ColumnRefOperator(1, INT, "k2", true), ConstantOperator.createInt(1));

        StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class,
                () -> metadata.getRemoteFiles(icebergTable,
                        GetRemoteFilesParams.newBuilder()
                                .setTableVersionRange(TvrTableSnapshot.of(Optional.of(snapshotId)))
                                .setPredicate(predicate)
                                .setFieldNames(Lists.newArrayList())
                                .setLimit(10)
                                .build()));
        // Reading Parquet Modular Encryption is now supported, so this no longer fails because the table
        // is encrypted. It fails because TestTable's catalog returns a plaintext EncryptionManager while
        // the table declares encryption.key-id -- the unwired-catalog case, where no key can be
        // recovered and serving the scan as plaintext would be the fail-open.
        assertTrue(ex.getMessage().contains("cannot read"),
                "Expected an unsupported-catalog error, got: " + ex.getMessage());
    }

    @Test
    public void testGetTableStatistics() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES,
                new ConnectorProperties(ConnectorType.ICEBERG,
                        Map.of(ConnectorProperties.ENABLE_GET_STATS_FROM_EXTERNAL_METADATA, "true")), null);
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).appendFile(FILE_A_1).commit();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());
        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<ColumnRefOperator, Column>();
        ColumnRefOperator columnRefOperator1 = new ColumnRefOperator(3, IntegerType.INT, "id", true);
        ColumnRefOperator columnRefOperator2 = new ColumnRefOperator(4, StringType.STRING, "data", true);
        colRefToColumnMetaMap.put(columnRefOperator1, new Column("id", IntegerType.INT));
        colRefToColumnMetaMap.put(columnRefOperator2, new Column("data", StringType.STRING));
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        Assertions.assertTrue(context.getSessionVariable().enableReadIcebergPuffinNdv());
        TvrVersionRange versionRange = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableA.currentSnapshot().snapshotId()));
        Statistics statistics = metadata.getTableStatistics(
                context, icebergTable, colRefToColumnMetaMap, null, null, -1, versionRange);
        Assertions.assertEquals(4.0, statistics.getOutputRowCount(), 0.001);
        Assertions.assertEquals(2, statistics.getColumnStatistics().size());
        Assertions.assertTrue(statistics.getColumnStatistic(columnRefOperator1).isUnknown());
        Assertions.assertTrue(statistics.getColumnStatistic(columnRefOperator2).isUnknown());
    }

    private IcebergMetadata newStatsMetadata() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        return new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES,
                new ConnectorProperties(ConnectorType.ICEBERG,
                        Map.of(ConnectorProperties.ENABLE_GET_STATS_FROM_EXTERNAL_METADATA, "true")), null);
    }

    private double manifestPrunedRowCount(IcebergMetadata metadata, IcebergTable icebergTable,
                                          TestTables.TestTable table, ScalarOperator predicate) {
        return manifestPrunedRowCount(metadata, icebergTable, table.currentSnapshot().snapshotId(), predicate);
    }

    private double manifestPrunedRowCount(IcebergMetadata metadata, IcebergTable icebergTable,
                                          long snapshotId, ScalarOperator predicate) {
        Map<ColumnRefOperator, Column> colMap = new HashMap<>();
        colMap.put(new ColumnRefOperator(3, VARCHAR, "k2", true), new Column("k2", VARCHAR));
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        TvrVersionRange versionRange = TvrTableSnapshot.of(Optional.of(snapshotId));
        return metadata.getTableStatistics(context, icebergTable, colMap, null, predicate, -1, versionRange)
                .getOutputRowCount();
    }

    private ScalarOperator k2Eq(String value) {
        return new BinaryPredicateOperator(BinaryType.EQ, new ColumnRefOperator(3, VARCHAR, "k2", true),
                ConstantOperator.createVarchar(value));
    }

    private ScalarOperator k2EqDate(int year, int month, int day) {
        return new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(DATETIME, new ColumnRefOperator(3, VARCHAR, "k2", true)),
                ConstantOperator.createDatetime(LocalDateTime.of(year, month, day, 0, 0, 0)));
    }

    @Test
    public void testGetDeleteFilesStringDatePartitionCast() throws Exception {
        // An equality-delete file lives in partition k2=2020-06-14. Previously getDeleteFiles pushed
        // CAST(k2 AS DATETIME) = <ts> to Iceberg's string-domain scan filter, which pruned this delete file
        // (its 'yyyy-MM-dd' partition value never equals the rendered '...00:00:00' string), so the equality
        // delete was not applied and deleted rows leaked. It must now be kept.
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        TestTables.TestTable table = create(SCHEMA_J, spec, "tbGetDeleteFiles", 2);
        table.newFastAppend().appendFile(DataFiles.builder(spec)
                .withPath("/path/to/gdf-0614.parquet").withFileSizeInBytes(20)
                .withPartitionPath("k2=2020-06-14").withRecordCount(3).build()).commit();
        DeleteFile eqDelete = FileMetadata.deleteFileBuilder(spec)
                .ofEqualityDeletes(3)   // k2 field id
                .withPath("/path/to/gdf-0614-eqdel.orc").withFormat(FileFormat.ORC)
                .withFileSizeInBytes(10).withPartitionPath("k2=2020-06-14").withRecordCount(1).build();
        table.newRowDelta().addDeletes(eqDelete).commit();
        table.refresh();
        List<Column> columns = Lists.newArrayList(
                new Column("id", INT), new Column("k1", INT), new Column("k2", VARCHAR));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, table, Maps.newHashMap());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        long snapshotId = table.currentSnapshot().snapshotId();

        // cast predicate matching the partition -> delete file kept (previously wrongly pruned in the string domain).
        Set<DeleteFile> matched = metadata.getDeleteFiles(
                icebergTable, snapshotId, k2EqDate(2020, 6, 14), FileContent.EQUALITY_DELETES);
        Assertions.assertEquals(1, matched.size(),
                "equality-delete file must not be pruned by a cast-on-string-partition predicate");

        // cast predicate for a different date -> the 2020-06-14 delete file definitely cannot match -> pruned.
        Set<DeleteFile> none = metadata.getDeleteFiles(
                icebergTable, snapshotId, k2EqDate(2019, 1, 1), FileContent.EQUALITY_DELETES);
        Assertions.assertTrue(none.isEmpty(),
                "a definitely-non-matching partition's delete file should be pruned StarRocks-side");
    }

    @Test
    public void testGetManifestPrunedRowCountSinglePartitionManifests() throws Exception {
        // STRING identity partition column, two commits => two single-partition manifests. The summary of each
        // manifest holds one value, so k2 = '2020-06-14' keeps the first whole and drops the second.
        IcebergMetadata metadata = newStatsMetadata();
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        TestTables.TestTable table = create(SCHEMA_J, spec, "tbManifestSinglePart", 1);
        table.newFastAppend().appendFile(DataFiles.builder(spec)
                .withPath("/path/to/data-0614.parquet").withFileSizeInBytes(20)
                .withPartitionPath("k2=2020-06-14").withRecordCount(3).build()).commit();
        table.newFastAppend().appendFile(DataFiles.builder(spec)
                .withPath("/path/to/data-0615.parquet").withFileSizeInBytes(20)
                .withPartitionPath("k2=2020-06-15").withRecordCount(4).build()).commit();
        table.refresh();
        List<Column> columns = Lists.newArrayList(
                new Column("id", INT), new Column("k1", INT), new Column("k2", VARCHAR));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, table, Maps.newHashMap());

        Assertions.assertEquals(3.0, manifestPrunedRowCount(metadata, icebergTable, table, k2Eq("2020-06-14")), 0.001);
        // A value outside every partition -> both manifests pruned -> floor of 1.
        Assertions.assertEquals(1.0, manifestPrunedRowCount(metadata, icebergTable, table, k2Eq("2019-01-01")), 0.001);
        // A cast of the string partition column to a date is decided on the partition values.
        Assertions.assertEquals(3.0, manifestPrunedRowCount(metadata, icebergTable, table, k2EqDate(2020, 6, 14)), 0.001);
    }

    @Test
    public void testGetManifestPrunedRowCountMultiPartitionManifest() throws Exception {
        // A single commit => ONE manifest spanning two partitions [2020-06-14, 2020-06-15]. An equality inside the
        // range splits it, so the count declines and the table is counted whole (7); a const outside the whole
        // range drops it (floor of 1).
        IcebergMetadata metadata = newStatsMetadata();
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        TestTables.TestTable table = create(SCHEMA_J, spec, "tbManifestMultiPart", 1);
        table.newFastAppend()
                .appendFile(DataFiles.builder(spec).withPath("/path/to/data-0614.parquet").withFileSizeInBytes(20)
                        .withPartitionPath("k2=2020-06-14").withRecordCount(3).build())
                .appendFile(DataFiles.builder(spec).withPath("/path/to/data-0615.parquet").withFileSizeInBytes(20)
                        .withPartitionPath("k2=2020-06-15").withRecordCount(4).build())
                .commit();
        table.refresh();
        List<Column> columns = Lists.newArrayList(
                new Column("id", INT), new Column("k1", INT), new Column("k2", VARCHAR));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, table, Maps.newHashMap());

        Assertions.assertEquals(7.0, manifestPrunedRowCount(metadata, icebergTable, table, k2Eq("2020-06-14")), 0.001);
        Assertions.assertEquals(1.0, manifestPrunedRowCount(metadata, icebergTable, table, k2Eq("2019-01-01")), 0.001);
    }

    // Two data files (k2=2020-06-14: 10 rows, k2=2020-06-15: 6 rows) committed separately, so each partition
    // has its own data manifest, then the given delete files.
    private TestTables.TestTable tableWithDeletes(String name, int formatVersion, DeleteFile... deletes) {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        TestTables.TestTable table = create(SCHEMA_J, spec, name, formatVersion);
        table.newFastAppend().appendFile(DataFiles.builder(spec)
                .withPath("/path/to/" + name + "-0614.parquet").withFileSizeInBytes(20)
                .withPartitionPath("k2=2020-06-14").withRecordCount(10).build()).commit();
        table.newFastAppend().appendFile(DataFiles.builder(spec)
                .withPath("/path/to/" + name + "-0615.parquet").withFileSizeInBytes(20)
                .withPartitionPath("k2=2020-06-15").withRecordCount(6).build()).commit();
        if (deletes.length > 0) {
            org.apache.iceberg.RowDelta rowDelta = table.newRowDelta();
            for (DeleteFile delete : deletes) {
                rowDelta.addDeletes(delete);
            }
            rowDelta.commit();
        }
        table.refresh();
        return table;
    }

    private DeleteFile dvOn0614(String name, long deletedRows) {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        return FileMetadata.deleteFileBuilder(spec).ofPositionDeletes()
                .withPath("/path/to/" + name + "-dv.puffin").withFormat(FileFormat.PUFFIN)
                .withFileSizeInBytes(100).withRecordCount(deletedRows)
                .withReferencedDataFile("/path/to/" + name + "-0614.parquet")
                .withContentOffset(4).withContentSizeInBytes(40)
                .withPartitionPath("k2=2020-06-14").build();
    }

    private IcebergTable icebergTableJ(TestTables.TestTable table) {
        List<Column> columns = Lists.newArrayList(
                new Column("id", INT), new Column("k1", INT), new Column("k2", VARCHAR));
        return new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, table, Maps.newHashMap());
    }

    @Test
    public void testGetManifestPrunedRowCountKeepsDeletionVectorRows() throws Exception {
        IcebergMetadata metadata = newStatsMetadata();
        TestTables.TestTable table = tableWithDeletes("tbDvRowCount", 3, dvOn0614("tbDvRowCount", 4));
        IcebergTable icebergTable = icebergTableJ(table);

        // Whole snapshot: 10 + 6, the DV's 4 rows not subtracted: the manifest list count opens no delete
        // manifest, so it is an upper bound (the file-level source subtracts them).
        Assertions.assertEquals(16.0, manifestPrunedRowCount(metadata, icebergTable, table, null), 0.001);
        // A pruned manifest: the 2020-06-15 manifest alone, 6 rows, and the 2020-06-14 one, 10 rows.
        Assertions.assertEquals(6.0, manifestPrunedRowCount(metadata, icebergTable, table, k2Eq("2020-06-15")), 0.001);
        Assertions.assertEquals(10.0, manifestPrunedRowCount(metadata, icebergTable, table, k2Eq("2020-06-14")), 0.001);
    }

    @Test
    public void testGetManifestPrunedRowCountIgnoresManifestWithOnlyDeletedFiles() throws Exception {
        IcebergMetadata metadata = newStatsMetadata();
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        TestTables.TestTable table = tableWithDeletes("tbDvDeletedManifest", 3, dvOn0614("tbDvDeletedManifest", 4));
        // A third file in its own manifest, then removed: that manifest keeps only a DELETED entry.
        DataFile removed = DataFiles.builder(spec).withPath("/path/to/tbDvDeletedManifest-0616.parquet")
                .withFileSizeInBytes(20).withPartitionPath("k2=2020-06-16").withRecordCount(5).build();
        table.newFastAppend().appendFile(removed).commit();
        table.newDelete().deleteFile(removed).commit();
        table.refresh();
        Assertions.assertTrue(table.currentSnapshot().dataManifests(table.io()).stream()
                .anyMatch(m -> !m.hasAddedFiles() && !m.hasExistingFiles() && m.hasDeletedFiles()));

        // Still a whole-snapshot count: 10 + 6, the manifest of only deleted entries adding nothing.
        Assertions.assertEquals(16.0, manifestPrunedRowCount(metadata, icebergTableJ(table), table, null), 0.001);
    }

    @Test
    public void testGetManifestPrunedRowCountKeepsOtherDeletes() throws Exception {
        IcebergMetadata metadata = newStatsMetadata();
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();

        // v2 position-delete file: its record count is only an upper bound, nothing is subtracted.
        DeleteFile posDelete = FileMetadata.deleteFileBuilder(spec).ofPositionDeletes()
                .withPath("/path/to/tbPosRowCount-pos.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10).withRecordCount(4).withPartitionPath("k2=2020-06-14").build();
        TestTables.TestTable v2Table = tableWithDeletes("tbPosRowCount", 2, posDelete);
        Assertions.assertEquals(16.0, manifestPrunedRowCount(metadata, icebergTableJ(v2Table), v2Table, null), 0.001);

        // v3 equality delete next to a DV: neither is subtracted.
        DeleteFile eqDelete = FileMetadata.deleteFileBuilder(spec).ofEqualityDeletes(1)
                .withPath("/path/to/tbEqDvRowCount-eq.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10).withRecordCount(3).withPartitionPath("k2=2020-06-15").build();
        TestTables.TestTable v3Table = tableWithDeletes("tbEqDvRowCount", 3,
                dvOn0614("tbEqDvRowCount", 4), eqDelete);
        Assertions.assertEquals(16.0, manifestPrunedRowCount(metadata, icebergTableJ(v3Table), v3Table, null), 0.001);
    }

    @Test
    public void testGetManifestPrunedRowCountUpgradedTableKeepsDeleteRows() throws Exception {
        IcebergMetadata metadata = newStatsMetadata();
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        // Two v2 position-delete files on the same 4 positions of the 2020-06-14 file: 8 recorded, 4 deleted.
        DeleteFile pos1 = FileMetadata.deleteFileBuilder(spec).ofPositionDeletes()
                .withPath("/path/to/tbUpgraded-pos1.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10).withRecordCount(4).withPartitionPath("k2=2020-06-14").build();
        DeleteFile pos2 = FileMetadata.deleteFileBuilder(spec).ofPositionDeletes()
                .withPath("/path/to/tbUpgraded-pos2.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10).withRecordCount(4).withPartitionPath("k2=2020-06-14").build();
        TestTables.TestTable table = tableWithDeletes("tbUpgraded", 2, pos1, pos2);
        long v2SnapshotId = table.currentSnapshot().snapshotId();
        table.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit();
        table.refresh();
        IcebergTable icebergTable = icebergTableJ(table);

        // Upgraded, no DV yet: the legacy position deletes are not subtracted, at either snapshot.
        Assertions.assertEquals(16.0, manifestPrunedRowCount(metadata, icebergTable, table, null), 0.001);

        // A DV on the 2020-06-15 file: its 2 rows are not subtracted either.
        DeleteFile dv = FileMetadata.deleteFileBuilder(spec).ofPositionDeletes()
                .withPath("/path/to/tbUpgraded-dv.puffin").withFormat(FileFormat.PUFFIN)
                .withFileSizeInBytes(100).withRecordCount(2)
                .withReferencedDataFile("/path/to/tbUpgraded-0615.parquet")
                .withContentOffset(4).withContentSizeInBytes(40)
                .withPartitionPath("k2=2020-06-15").build();
        table.newRowDelta().addDeletes(dv).commit();
        table.refresh();
        Assertions.assertEquals(16.0, manifestPrunedRowCount(metadata, icebergTable, table, null), 0.001);
        // The pre-upgrade snapshot of the now-v3 table holds only position-delete files.
        Assertions.assertEquals(16.0, manifestPrunedRowCount(metadata, icebergTable, v2SnapshotId, null), 0.001);
    }

    private static GenericBlobMetadata thetaBlob(long sourceSnapshotId, int fieldId, String ndv) {
        return new GenericBlobMetadata(StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1, sourceSnapshotId, 1,
                List.of(fieldId), Map.of("ndv", ndv));
    }

    private static void setPuffinStatistics(org.apache.iceberg.Table table, long snapshotId, GenericBlobMetadata... blobs) {
        table.updateStatistics().setStatistics(new GenericStatisticsFile(snapshotId,
                "/path/to/stats-" + snapshotId + ".puffin", 100, 10, List.of(blobs))).commit();
    }

    private static double columnStatisticsNdv(IcebergMetadata metadata, IcebergTable icebergTable,
                                              ColumnRefOperator column, long snapshotId) {
        // the metadata count planned without ANALYZE statistics
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(snapshotId));
        Map<ColumnRefOperator, Column> columns = Map.of(column, new Column(column.getName(), column.getType()));
        Statistics count = metadata.metadataCount(new ScanStatsRequest(context, CATALOG_NAME, icebergTable, columns,
                List.of(), null, -1, version));
        Statistics statistics = count != null ? ScanStatsCombiner.withVersionDistinctValues(count)
                : scanStatistics(metadata, context, icebergTable, columns, null, version);
        return statistics.getColumnStatistic(column).getDistinctValuesCount();
    }

    // The column-statistics path uses a Puffin NDV (e.g. from a Trino/Spark ANALYZE) only while it still describes
    // the queried snapshot: computed on it, or on an ancestor with only appends and compactions since and at most
    // 10% more or fewer rows. Otherwise the NDV of the column stays unknown.
    @Test
    public void testColumnStatisticsUseFreshPuffinNdvOnly() {
        IcebergMetadata metadata = newStatsMetadata();
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        long unanalyzed = mockedNativeTableA.currentSnapshot().snapshotId();
        mockedNativeTableA.newFastAppend().appendFile(DataFiles.builder(SPEC_A).withPath("/path/to/data-big.parquet")
                .withFileSizeInBytes(10).withPartitionPath("data_bucket=0").withRecordCount(100).build()).commit();
        long analyzed = mockedNativeTableA.currentSnapshot().snapshotId();
        setPuffinStatistics(mockedNativeTableA, analyzed, thetaBlob(analyzed, 1, "3"));
        // +2 rows (2%): fresh
        mockedNativeTableA.newFastAppend().appendFile(FILE_A_1).commit();
        long smallAppend = mockedNativeTableA.currentSnapshot().snapshotId();
        // a compaction keeps the rows: fresh
        mockedNativeTableA.newRewrite().rewriteFiles(Set.of(FILE_A_1), Set.of(FILE_A_2)).commit();
        long compacted = mockedNativeTableA.currentSnapshot().snapshotId();
        // +20 rows (22%): stale
        DataFile twentyRows = DataFiles.builder(SPEC_A).withPath("/path/to/data-twenty.parquet")
                .withFileSizeInBytes(10).withPartitionPath("data_bucket=0").withRecordCount(20).build();
        mockedNativeTableA.newFastAppend().appendFile(twentyRows).commit();
        long largeAppend = mockedNativeTableA.currentSnapshot().snapshotId();
        // back to 104 rows, but a delete in between always makes it stale
        mockedNativeTableA.newDelete().deleteFile(twentyRows).commit();
        long deleted = mockedNativeTableA.currentSnapshot().snapshotId();
        Assertions.assertEquals(DataOperations.REPLACE, mockedNativeTableA.snapshot(compacted).operation());
        Assertions.assertEquals(DataOperations.DELETE, mockedNativeTableA.snapshot(deleted).operation());

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(new Column("id", INT), new Column("data", VARCHAR)),
                mockedNativeTableA, Maps.newHashMap());
        ColumnRefOperator id = new ColumnRefOperator(3, INT, "id", true);

        Assertions.assertEquals(3.0, columnStatisticsNdv(metadata, icebergTable, id, analyzed), 0.001);
        Assertions.assertEquals(3.0, columnStatisticsNdv(metadata, icebergTable, id, smallAppend), 0.001);
        Assertions.assertEquals(3.0, columnStatisticsNdv(metadata, icebergTable, id, compacted), 0.001);
        Assertions.assertEquals(1.0, columnStatisticsNdv(metadata, icebergTable, id, unanalyzed), 0.001);
        Assertions.assertEquals(1.0, columnStatisticsNdv(metadata, icebergTable, id, largeAppend), 0.001);
        Assertions.assertEquals(1.0, columnStatisticsNdv(metadata, icebergTable, id, deleted), 0.001);
        // A whole-snapshot NDV says nothing about the rows an incremental delta added, even when the delta starts at the
        // analyzed snapshot: no estimate from metadata.
        Assertions.assertNull(scanStatistics(metadata, OptimizerFactory.mockContext(new ColumnRefFactory()), icebergTable,
                Map.of(id, new Column("id", INT)), null,
                TvrTableDelta.of(TvrVersion.of(analyzed), TvrVersion.of(smallAppend))));

        // A blob is judged by the snapshot it was computed on, not by the file carrying it: carried over from the
        // analyzed snapshot to the compacted one it is fresh, carried over past the delete it is stale.
        setPuffinStatistics(mockedNativeTableA, compacted, thetaBlob(analyzed, 1, "4"));
        Assertions.assertEquals(4.0, columnStatisticsNdv(metadata, icebergTable, id, compacted), 0.001);
        setPuffinStatistics(mockedNativeTableA, deleted, thetaBlob(analyzed, 1, "5"));
        Assertions.assertEquals(1.0, columnStatisticsNdv(metadata, icebergTable, id, deleted), 0.001);
        // a source snapshot that expired: the file's own snapshot stands in for it
        Assertions.assertNull(mockedNativeTableA.snapshot(424242L));
        setPuffinStatistics(mockedNativeTableA, deleted, thetaBlob(424242L, 1, "6"));
        Assertions.assertEquals(6.0, columnStatisticsNdv(metadata, icebergTable, id, deleted), 0.001);
        // a malformed NDV leaves the NDV unknown instead of failing the query
        setPuffinStatistics(mockedNativeTableA, deleted, thetaBlob(deleted, 1, "not-a-number"));
        Assertions.assertEquals(1.0, columnStatisticsNdv(metadata, icebergTable, id, deleted), 0.001);
    }

    // A Puffin NDV is dated by the commit of the snapshot it was computed on: a blob carried over to a newer
    // statistics file keeps its own source snapshot's time; with that snapshot gone, its time is unknown.
    @Test
    public void testPuffinNdvComputedAt() {
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        long analyzed = mockedNativeTableA.currentSnapshot().snapshotId();
        mockedNativeTableA.newRewrite().rewriteFiles(Set.of(FILE_A), Set.of(FILE_A_2)).commit();
        long compacted = mockedNativeTableA.currentSnapshot().snapshotId();
        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(compacted));

        setPuffinStatistics(mockedNativeTableA, compacted, thetaBlob(analyzed, 1, "4"));
        Assertions.assertEquals(Map.of(1, new IcebergStatisticProvider.PuffinNdv(4,
                        mockedNativeTableA.snapshot(analyzed).timestampMillis())),
                IcebergStatisticProvider.readFreshPuffinNdvs(mockedNativeTableA, Set.of(1), version));

        setPuffinStatistics(mockedNativeTableA, compacted, thetaBlob(424242L, 1, "6"));
        Assertions.assertEquals(Map.of(1, new IcebergStatisticProvider.PuffinNdv(6,
                        IcebergStatisticProvider.PuffinNdv.UNKNOWN_TIME)),
                IcebergStatisticProvider.readFreshPuffinNdvs(mockedNativeTableA, Set.of(1), version));
    }

    // The manifest-list row count (what remains when the file-level statistics cannot answer, e.g. manifests not in
    // memory) reports the Puffin NDVs of the snapshot apart from its unknown column statistics, for the ANALYZE merge.
    @Test
    public void testManifestRowCountReportsPuffinNdv() {
        IcebergMetadata metadata = newStatsMetadata();
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).appendFile(DataFiles.builder(SPEC_A)
                .withPath("/path/to/data-big.parquet").withFileSizeInBytes(10).withPartitionPath("data_bucket=0")
                .withRecordCount(100).build()).commit();
        long snapshot = mockedNativeTableA.currentSnapshot().snapshotId();
        setPuffinStatistics(mockedNativeTableA, snapshot, thetaBlob(snapshot, 1, "3"));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(new Column("id", INT), new Column("data", VARCHAR)),
                mockedNativeTableA, Maps.newHashMap());
        ColumnRefOperator id = new ColumnRefOperator(3, INT, "id", true);
        ColumnRefOperator data = new ColumnRefOperator(4, VARCHAR, "data", true);
        Map<ColumnRefOperator, Column> columns = Map.of(id, new Column("id", INT), data, new Column("data", VARCHAR));
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(snapshot));

        Statistics statistics = metadata.getTableStatistics(context, icebergTable, columns, null, null, -1, version);
        Assertions.assertEquals(Statistics.RowCountGranularity.MANIFEST, statistics.getRowCountGranularity());
        Assertions.assertTrue(statistics.getColumnStatistic(id).isUnknown());
        Assertions.assertEquals(Map.of(id, new Statistics.VersionNdv(3,
                mockedNativeTableA.snapshot(snapshot).timestampMillis())), statistics.getVersionDistinctValues());

        context.getSessionVariable().setEnableReadIcebergPuffinNdv(false);
        Assertions.assertEquals(Map.of(), metadata.getTableStatistics(context, icebergTable, columns, null, null, -1,
                version).getVersionDistinctValues());
    }

    // An incremental delta is not estimated from metadata, even with column statistics on: the Puffin NDV of the end
    // snapshot describes the whole table, not the delta.
    @Test
    public void testIncrementalDeltaHasNoMetadataStatistics() {
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_3).commit();
        long start = mockedNativeTableB.currentSnapshot().snapshotId();
        mockedNativeTableB.newFastAppend()
                .appendFile(DataFiles.builder(SPEC_B).withPath("/path/to/delta-0.parquet").withFileSizeInBytes(10)
                        .withPartitionPath("k2=7").withRecordCount(100).build())
                .appendFile(DataFiles.builder(SPEC_B).withPath("/path/to/delta-1.parquet").withFileSizeInBytes(10)
                        .withPartitionPath("k2=8").withRecordCount(100).build())
                .commit();
        long end = mockedNativeTableB.currentSnapshot().snapshotId();
        setPuffinStatistics(mockedNativeTableB, end, thetaBlob(end, 2, "50"));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(new Column("k1", INT), new Column("k2", INT)),
                mockedNativeTableB, Maps.newHashMap());
        ColumnRefOperator k2 = new ColumnRefOperator(4, INT, "k2", true);
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        Assertions.assertNull(scanStatistics(newStatsMetadata(), context, icebergTable,
                Map.of(k2, new Column("k2", INT)), null,
                TvrTableDelta.of(TvrVersion.of(start), TvrVersion.of(end))));
    }

    // A time-travel read resolves columns against the snapshot's schema: after a rename, `id` of the old snapshot is
    // field 1, not the field that carries the name now.
    @Test
    public void testColumnStatisticsResolveColumnsByReadSchema() {
        IcebergMetadata metadata = newStatsMetadata();
        mockedNativeTableA.newFastAppend().appendFile(DataFiles.builder(SPEC_A).withPath("/path/to/data-big.parquet")
                .withFileSizeInBytes(10).withPartitionPath("data_bucket=0").withRecordCount(100).build()).commit();
        long s1 = mockedNativeTableA.currentSnapshot().snapshotId();
        setPuffinStatistics(mockedNativeTableA, s1, thetaBlob(s1, 1, "3"), thetaBlob(s1, 2, "50"));
        mockedNativeTableA.updateSchema().renameColumn("id", "old_id").commit();
        mockedNativeTableA.updateSchema().renameColumn("data", "id").commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(new Column("id", INT), new Column("data", VARCHAR)),
                mockedNativeTableA, Maps.newHashMap())
                .withReadMetadata(IcebergMetadata.getSnapshotSchema(mockedNativeTableA, s1),
                        IcebergMetadata.getSnapshotSpecs(mockedNativeTableA, s1));
        Assertions.assertEquals(3.0, columnStatisticsNdv(metadata, icebergTable,
                new ColumnRefOperator(3, INT, "id", true), s1), 0.001);
    }

    @Test
    public void testGetTableStatisticsManifestPrunedKeepsIncrementalDelivery() throws Exception {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES,
                new ConnectorProperties(ConnectorType.ICEBERG,
                        Map.of(ConnectorProperties.ENABLE_GET_STATS_FROM_EXTERNAL_METADATA, "true")), null);
        // Two separate commits => two data manifests. Manifest-pruned row count must sum across manifests
        // (FILE_A=2 + FILE_A_2=2 = 4).
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        mockedNativeTableA.newFastAppend().appendFile(FILE_A_2).commit();
        mockedNativeTableA.refresh();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());
        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<ColumnRefOperator, Column>();
        ColumnRefOperator columnRefOperator1 = new ColumnRefOperator(3, IntegerType.INT, "id", true);
        colRefToColumnMetaMap.put(columnRefOperator1, new Column("id", IntegerType.INT));
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        TvrVersionRange versionRange = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableA.currentSnapshot().snapshotId()));
        Statistics statistics = metadata.getTableStatistics(
                context, icebergTable, colRefToColumnMetaMap, null, null, -1, versionRange);
        Assertions.assertEquals(4.0, statistics.getOutputRowCount(), 0.001);
    }

    @Test
    public void testGetTableStatisticsIncrementalDeltaLeftToAnalyze() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES,
                new ConnectorProperties(ConnectorType.ICEBERG,
                        Map.of(ConnectorProperties.ENABLE_GET_STATS_FROM_EXTERNAL_METADATA, "true")), null);
        // snap1: FILE_A (2 rows). snap2: FILE_A_1 (2 rows). Full table at snap2 = 4 rows.
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        Snapshot snap1 = mockedNativeTableA.currentSnapshot();
        mockedNativeTableA.newFastAppend().appendFile(FILE_A_1).commit();
        mockedNativeTableA.refresh();
        Snapshot snap2 = mockedNativeTableA.currentSnapshot();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());
        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<ColumnRefOperator, Column>();
        ColumnRefOperator columnRefOperator1 = new ColumnRefOperator(3, IntegerType.INT, "id", true);
        colRefToColumnMetaMap.put(columnRefOperator1, new Column("id", IntegerType.INT));
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());

        // An append-only delta snap1(exclusive) -> snap2(inclusive) is not estimated from metadata: its own rows need
        // its data files planned. It has no estimate (left to ANALYZE), never the full-table count (4 rows), and
        // plans no files.
        TvrTableDelta delta = TvrTableDelta.of(TvrVersion.of(snap1.snapshotId()), TvrVersion.of(snap2.snapshotId()));
        Assertions.assertNull(metadata.getTableStatistics(
                context, icebergTable, colRefToColumnMetaMap, null, null, -1, delta));
    }

    @Test
    public void testBucketPartitionValuesAreNotTheNdvOfTheSourceColumn() {
        IcebergMetadata metadata = newStatsMetadata();
        // bucket(16, data): two buckets seen, but "data" itself may have any number of distinct values
        mockedNativeTableA.newFastAppend()
                .appendFile(DataFiles.builder(SPEC_A).withPath("/path/to/bucket-0.parquet").withFileSizeInBytes(10)
                        .withPartitionPath("data_bucket=0").withRecordCount(100).build())
                .appendFile(DataFiles.builder(SPEC_A).withPath("/path/to/bucket-1.parquet").withFileSizeInBytes(10)
                        .withPartitionPath("data_bucket=1").withRecordCount(100).build())
                .commit();
        mockedNativeTableA.refresh();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(new Column("id", INT), new Column("data", StringType.STRING)),
                mockedNativeTableA, Maps.newHashMap());
        ColumnRefOperator data = new ColumnRefOperator(3, StringType.STRING, "data", true);
        Map<ColumnRefOperator, Column> colMap = new HashMap<>();
        colMap.put(data, new Column("data", StringType.STRING));
        TvrVersionRange versionRange = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableA.currentSnapshot().snapshotId()));
        new ConnectContext().setThreadLocalInfo();
        Assertions.assertTrue(ConnectContext.get().getSessionVariable().enableReadIcebergPuffinNdv());

        Statistics statistics = ScanStatsCombiner.withVersionDistinctValues(metadata.metadataCount(
                new ScanStatsRequest(OptimizerFactory.mockContext(ConnectContext.get(), null), CATALOG_NAME,
                        icebergTable, colMap, List.of(), null, -1, versionRange)));
        // the 2 buckets are not the NDV of "data": it stays unknown
        Assertions.assertTrue(statistics.getColumnStatistic(data).isUnknown());
    }

    @Test
    public void testTableStatisticsReportAppliedConjunctsSkippingLeafConjuncts() {
        // identity partition k2: the k2 equality is applied; a constant or a bare boolean column is never asked about.
        // One manifest per partition value, so the manifest list counts the k2 = 2 rows alone.
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_2).commit();
        mockedNativeTableB.refresh();
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("k2", INT));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableB, Maps.newHashMap());
        ColumnRefOperator k2 = new ColumnRefOperator(2, INT, "k2", true);
        Map<ColumnRefOperator, Column> colMap = new HashMap<>();
        colMap.put(k2, new Column("k2", INT));
        ScalarOperator k2Eq = new BinaryPredicateOperator(BinaryType.EQ, k2, ConstantOperator.createInt(2));
        ScalarOperator bareBoolean = new ColumnRefOperator(9, BOOLEAN, "flag", true);
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        TvrVersionRange versionRange = TvrTableSnapshot.of(Optional.of(mockedNativeTableB.currentSnapshot().snapshotId()));
        for (ScalarOperator predicate : List.of(ConstantOperator.TRUE, ConstantOperator.FALSE, bareBoolean,
                Utils.compoundAnd(k2Eq, bareBoolean), Utils.compoundAnd(k2Eq, ConstantOperator.TRUE))) {
            Statistics statistics = newStatsMetadata().getTableStatistics(context, icebergTable, colMap, null,
                    predicate, -1, versionRange);
            Assertions.assertEquals(Statistics.StatsSource.TABLE_METADATA, statistics.getStatsSource(),
                    predicate.toString());
            List<ScalarOperator> expected = Utils.extractConjuncts(predicate).contains(k2Eq) ? List.of(k2Eq) : List.of();
            Assertions.assertEquals(expected, statistics.getAppliedConjuncts(), predicate.toString());
        }
    }

    @Test
    public void testManifestListStatisticsDoNotAcceptAnOr() {
        // one manifest per partition value: an OR is not accepted yet, so the table is counted whole
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_2).commit();
        mockedNativeTableB.refresh();
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("k2", INT));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableB, Maps.newHashMap());
        ColumnRefOperator k1 = new ColumnRefOperator(1, INT, "k1", true);
        ColumnRefOperator k2 = new ColumnRefOperator(2, INT, "k2", true);
        Map<ColumnRefOperator, Column> colMap = new HashMap<>();
        colMap.put(k1, new Column("k1", INT));
        colMap.put(k2, new Column("k2", INT));
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        TvrVersionRange versionRange = TvrTableSnapshot.of(Optional.of(mockedNativeTableB.currentSnapshot().snapshotId()));
        ScalarOperator k2Is2 = new BinaryPredicateOperator(BinaryType.EQ, k2, ConstantOperator.createInt(2));
        ScalarOperator k2Is5 = new BinaryPredicateOperator(BinaryType.EQ, k2, ConstantOperator.createInt(5));
        ScalarOperator k1Is1 = new BinaryPredicateOperator(BinaryType.EQ, k1, ConstantOperator.createInt(1));

        ScalarOperator either = CompoundPredicateOperator.or(k2Is2, k2Is5);
        Statistics statistics = newStatsMetadata().getTableStatistics(context, icebergTable, colMap, null, either, -1,
                versionRange);
        Assertions.assertEquals(Statistics.RowCountGranularity.MANIFEST, statistics.getRowCountGranularity());
        Assertions.assertEquals(7.0, statistics.getOutputRowCount(), 0.001);
        Assertions.assertEquals(List.of(), statistics.getAppliedConjuncts());

        for (ScalarOperator withData : List.of(CompoundPredicateOperator.or(k2Is2, k1Is1),
                CompoundPredicateOperator.or(k2Is2, CompoundPredicateOperator.and(k2Is5, k1Is1)))) {
            Assertions.assertEquals(List.of(), newStatsMetadata().getTableStatistics(context, icebergTable, colMap,
                    null, withData, -1, versionRange).getAppliedConjuncts(), withData.toString());
        }
    }

    @Test
    public void testManifestListStatisticsCountYearAndMonthTogether() {
        // one manifest per day partition of d: the statistics count with the March range year(d) = 2024 AND
        // month(d) = 3 derive together, so the manifests keep the March days
        Schema schema = new Schema(required(1, "id", Types.IntegerType.get()), optional(2, "d", Types.DateType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("d").build();
        TestTables.TestTable table = create(schema, spec, "tbYearMonth", 2);
        Map<String, Long> days = Map.of("2024-01-15", 5L, "2024-03-10", 3L, "2024-03-20", 4L, "2025-03-01", 7L);
        days.forEach((day, rows) -> table.newFastAppend().appendFile(DataFiles.builder(spec)
                .withPath("/path/to/" + day + ".parquet").withFileSizeInBytes(10).withPartitionPath("d=" + day)
                .withRecordCount(rows).build()).commit());
        table.refresh();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(new Column("id", INT), new Column("d", DATE)), table,
                Maps.newHashMap());
        ColumnRefOperator d = new ColumnRefOperator(2, DATE, "d", true);
        Map<ColumnRefOperator, Column> colMap = new HashMap<>();
        colMap.put(d, new Column("d", DATE));
        new ConnectContext().setThreadLocalInfo();
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        TvrVersionRange versionRange = TvrTableSnapshot.of(Optional.of(table.currentSnapshot().snapshotId()));
        ScalarOperator yearEq = new BinaryPredicateOperator(BinaryType.EQ,
                new CallOperator("year", SMALLINT, List.of(d)), ConstantOperator.createInt(2024));
        ScalarOperator monthEq = new BinaryPredicateOperator(BinaryType.EQ,
                new CallOperator("month", TINYINT, List.of(d)), ConstantOperator.createInt(3));
        ScalarOperator predicate =
                ScanStatisticsPredicates.estimated(icebergTable, Utils.compoundAnd(yearEq, monthEq));

        // the source counts with the statistics predicate the estimate uses
        Statistics statistics = newStatsMetadata().getTableStatistics(context, icebergTable, colMap, null,
                predicate, -1, versionRange);
        Assertions.assertEquals(7.0, statistics.getOutputRowCount(), 0.001);
        // year(d) = 2024 and month(d) = 3 are estimated as the March range they derive together, without the year
        // range next to it, and the range is in the count: nothing is left to estimate on them
        List<ScalarOperator> estimated = Utils.extractConjuncts(predicate);
        Assertions.assertEquals(List.of("2: d >= 2024-03-01", "2: d < 2024-04-01"),
                estimated.stream().map(ScalarOperator::toString).toList());
        Assertions.assertFalse(estimated.contains(monthEq) || estimated.contains(yearEq), estimated.toString());
        Assertions.assertEquals(estimated, statistics.getAppliedConjuncts());
        ConnectContext.remove();
    }

    @Test
    public void testManifestListStatisticsDoNotApplyAnIdentityConjunctOverAMixedManifest() {
        // one manifest holds k2 = 2 and k2 = 3: the k2 = 2 equality keeps all of it, so its selectivity is still due
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).appendFile(FILE_B_2).commit();
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_3).commit();
        mockedNativeTableB.refresh();
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("k2", INT));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableB, Maps.newHashMap());
        ColumnRefOperator k2 = new ColumnRefOperator(2, INT, "k2", true);
        Map<ColumnRefOperator, Column> colMap = new HashMap<>();
        colMap.put(k2, new Column("k2", INT));
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        TvrVersionRange versionRange = TvrTableSnapshot.of(Optional.of(mockedNativeTableB.currentSnapshot().snapshotId()));

        ScalarOperator k2Is2 = new BinaryPredicateOperator(BinaryType.EQ, k2, ConstantOperator.createInt(2));
        Statistics mixed = newStatsMetadata().getTableStatistics(context, icebergTable, colMap, null, k2Is2, -1,
                versionRange);
        Assertions.assertEquals(Statistics.RowCountGranularity.MANIFEST, mixed.getRowCountGranularity());
        Assertions.assertEquals(List.of(), mixed.getAppliedConjuncts());

        // k2 = 3 keeps the mixed manifest too
        ScalarOperator k2Is3 = new BinaryPredicateOperator(BinaryType.EQ, k2, ConstantOperator.createInt(3));
        Assertions.assertEquals(List.of(), newStatsMetadata().getTableStatistics(context, icebergTable, colMap, null,
                k2Is3, -1, versionRange).getAppliedConjuncts());
    }

    @Test
    public void testManifestListStatisticsApplyIsNullOverAnAllNullManifest() {
        // a manifest whose (nullable) k2 is only NULL holds one value: k2 IS NULL keeps exactly its rows
        Schema schema = new Schema(required(1, "id", Types.IntegerType.get()), optional(2, "k2", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("k2").build();
        TestTables.TestTable table = create(schema, spec, "tbAllNullManifest", 2);
        table.newFastAppend().appendFile(DataFiles.builder(spec).withPath("/path/to/null-1.parquet")
                .withFileSizeInBytes(10).withPartition(new PartitionData(spec.partitionType())).withRecordCount(5)
                .build()).commit();
        table.newFastAppend().appendFile(DataFiles.builder(spec).withPath("/path/to/k2-2.parquet")
                .withFileSizeInBytes(10).withPartitionPath("k2=2").withRecordCount(3).build()).commit();
        table.refresh();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(new Column("id", INT), new Column("k2", INT)), table,
                Maps.newHashMap());
        ColumnRefOperator k2 = new ColumnRefOperator(2, INT, "k2", true);
        Map<ColumnRefOperator, Column> colMap = new HashMap<>();
        colMap.put(k2, new Column("k2", INT));
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        TvrVersionRange versionRange = TvrTableSnapshot.of(Optional.of(table.currentSnapshot().snapshotId()));
        ScalarOperator k2IsNull = new IsNullPredicateOperator(false, k2);
        Statistics statistics = newStatsMetadata().getTableStatistics(context, icebergTable, colMap, null, k2IsNull,
                -1, versionRange);
        Assertions.assertEquals(Statistics.RowCountGranularity.MANIFEST, statistics.getRowCountGranularity());
        Assertions.assertEquals(5.0, statistics.getOutputRowCount(), 0.001);
        Assertions.assertEquals(List.of(k2IsNull), statistics.getAppliedConjuncts());
    }

    // The manifest-list count accepts an identity conjunct only when every manifest's summary decides it: a manifest
    // holding several values of the column decides a range both its ends satisfy, not an equality. An undecided
    // manifest declines the count, and every manifest is counted, accepting nothing.
    @Test
    public void testManifestCountDecidesEachManifestBySummary() {
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).appendFile(FILE_B_2).commit();
        mockedNativeTableB.refresh();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(new Column("k1", INT), new Column("k2", INT)),
                mockedNativeTableB, Maps.newHashMap());
        ColumnRefOperator k2 = new ColumnRefOperator(2, INT, "k2", true);
        Map<ColumnRefOperator, Column> colMap = new HashMap<>();
        colMap.put(k2, new Column("k2", INT));
        OptimizerContext context = OptimizerFactory.mockContext(new ColumnRefFactory());
        TvrVersionRange versionRange = TvrTableSnapshot.of(
                Optional.of(mockedNativeTableB.currentSnapshot().snapshotId()));

        // the first manifest holds k2 = 2, the second k2 in [2, 3]: both ends of the range keep k2 >= 2
        ScalarOperator ge2 = new BinaryPredicateOperator(BinaryType.GE, k2, ConstantOperator.createInt(2));
        Statistics statistics = newStatsMetadata().getTableStatistics(context, icebergTable, colMap, null, ge2,
                -1, versionRange);
        Assertions.assertEquals(Statistics.RowCountGranularity.MANIFEST, statistics.getRowCountGranularity());
        Assertions.assertEquals(10.0, statistics.getOutputRowCount(), 0.001);
        Assertions.assertEquals(List.of(ge2), statistics.getAppliedConjuncts());

        // k2 = 3 drops the first manifest but splits the second: counted whole, nothing accepted
        ScalarOperator eq3 = new BinaryPredicateOperator(BinaryType.EQ, k2, ConstantOperator.createInt(3));
        statistics = newStatsMetadata().getTableStatistics(context, icebergTable, colMap, null, eq3, -1,
                versionRange);
        Assertions.assertEquals(10.0, statistics.getOutputRowCount(), 0.001);
        Assertions.assertEquals(List.of(), statistics.getAppliedConjuncts());

        // an OR is left to the optimizer, and does not prune the manifests counted
        ScalarOperator either = CompoundPredicateOperator.or(eq3,
                new BinaryPredicateOperator(BinaryType.EQ, k2, ConstantOperator.createInt(4)));
        statistics = newStatsMetadata().getTableStatistics(context, icebergTable, colMap, null, either, -1,
                versionRange);
        Assertions.assertEquals(10.0, statistics.getOutputRowCount(), 0.001);
        Assertions.assertEquals(List.of(), statistics.getAppliedConjuncts());
    }

    @Test
    public void testManifestCountDoesNotKeepNullsForAComparison() throws Exception {
        // one manifest holding k2 = '2020-06-14' (3 rows) and NULL (4 rows): a comparison keeps the value, not the
        // NULLs, so the manifest is not decided and the count declines to the whole table
        IcebergMetadata metadata = newStatsMetadata();
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        TestTables.TestTable table = create(SCHEMA_J, spec, "tbManifestNullAndValue", 2);
        table.newFastAppend()
                .appendFile(DataFiles.builder(spec).withPath("/path/to/data-0614.parquet").withFileSizeInBytes(20)
                        .withPartitionPath("k2=2020-06-14").withRecordCount(3).build())
                .appendFile(DataFiles.builder(spec).withPath("/path/to/data-null.parquet").withFileSizeInBytes(20)
                        .withPartitionPath("k2=null").withRecordCount(4).build())
                .commit();
        table.refresh();
        IcebergTable icebergTable = icebergTableJ(table);
        ScalarOperator le = new BinaryPredicateOperator(BinaryType.LE, new ColumnRefOperator(3, VARCHAR, "k2", true),
                ConstantOperator.createVarchar("2020-06-20"));
        Assertions.assertEquals(7.0, manifestPrunedRowCount(metadata, icebergTable, table, le), 0.001);
        ScalarOperator notNull = new IsNullPredicateOperator(true, new ColumnRefOperator(3, VARCHAR, "k2", true));
        Assertions.assertEquals(7.0, manifestPrunedRowCount(metadata, icebergTable, table, notNull), 0.001);
    }

    private static Snapshot commitAfter(TestTables.TestTable table, Snapshot previous, Runnable commit) {
        // a later snapshot carries a later timestamp than the one ANALYZE is dated at
        while (System.currentTimeMillis() <= previous.timestampMillis()) {
            Thread.onSpinWait();
        }
        commit.run();
        return table.currentSnapshot();
    }

    private static DataFile dataFile(PartitionSpec spec, String name, long records) {
        return DataFiles.builder(spec).withPath("/path/to/" + name + ".parquet").withFileSizeInBytes(20)
                .withRecordCount(records).build();
    }

    private IcebergMetadata newChangesMetadata() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        return new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
    }

    private static TvrVersionRange at(Snapshot snapshot) {
        return TvrTableSnapshot.of(Optional.of(snapshot.snapshotId()));
    }

    @Test
    public void testPartitionSourceColumnNamesCoverEveryPartitionSpec() {
        Schema schema = new Schema(required(1, "K1", Types.IntegerType.get()), required(2, "k2", Types.IntegerType.get()));
        TestTables.TestTable table = create(schema, PartitionSpec.builderFor(schema).identity("k2").build(),
                "tbPartitionSourceColumns", 2);
        IcebergTable icebergTable = new IcebergTable(6, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), table, Maps.newHashMap());
        Assertions.assertEquals(Set.of("k2"), icebergTable.getPartitionSourceColumnNames());
        Assertions.assertEquals(Set.of("k2"), icebergTable.getIdentityPartitionColumnNames());
        // after evolving to bucket(K1), files of the older spec are still partitioned by k2, but k2 no longer holds
        // one value per partition in every spec
        table.updateSpec().removeField("k2").addField(org.apache.iceberg.expressions.Expressions.bucket("K1", 4))
                .commit();
        Assertions.assertEquals(Set.of("k1", "k2"), icebergTable.getPartitionSourceColumnNames());
        Assertions.assertEquals(Set.of(), icebergTable.getIdentityPartitionColumnNames());
    }

    @Test
    public void testGetChangesSinceAnalyze() {
        IcebergMetadata metadata = newChangesMetadata();
        Schema schema = new Schema(required(1, "k1", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.unpartitioned();
        TestTables.TestTable table = create(schema, spec, "tbChangesSinceAnalyze", 2);
        DataFile first = dataFile(spec, "changes-first", 3);
        table.newAppend().appendFile(first).commit();
        IcebergTable icebergTable = new IcebergTable(3, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), table, Maps.newHashMap());
        Snapshot analyzedSnapshot = table.currentSnapshot();
        // ANALYZE wrote its statistics when the first snapshot was committed
        long analyzedAt = analyzedSnapshot.timestampMillis();
        Assertions.assertTrue(metadata.getChangesSinceAnalyze(icebergTable, at(analyzedSnapshot), analyzedAt)
                .isUnchanged());

        // appends since: their added records
        Snapshot appended = commitAfter(table, analyzedSnapshot,
                () -> table.newAppend().appendFile(dataFile(spec, "changes-appended", 2)).commit());
        Assertions.assertEquals(2, metadata.getChangesSinceAnalyze(icebergTable, at(appended), analyzedAt)
                .appendedRows());
        // the version read, not the current one
        Assertions.assertTrue(metadata.getChangesSinceAnalyze(icebergTable, at(analyzedSnapshot), analyzedAt)
                .isUnchanged());

        // a compaction rewrites files without changing rows
        Snapshot rewritten = commitAfter(table, appended, () -> table.newRewrite()
                .rewriteFiles(Set.of(first), Set.of(dataFile(spec, "changes-compacted", 3))).commit());
        Assertions.assertEquals(2, metadata.getChangesSinceAnalyze(icebergTable, at(rewritten), analyzedAt)
                .appendedRows());

        // an overwrite, even one keeping the row count, changes which partitions hold the rows
        Snapshot overwritten = commitAfter(table, rewritten, () -> table.newOverwrite()
                .deleteFile(dataFile(spec, "changes-appended", 2)).addFile(dataFile(spec, "changes-swapped", 2))
                .commit());
        Assertions.assertTrue(metadata.getChangesSinceAnalyze(icebergTable, at(overwritten), analyzedAt)
                .isUnknown());

        // the history ends before ANALYZE (an ANALYZE older than the table's first snapshot kept)
        Assertions.assertTrue(metadata.getChangesSinceAnalyze(icebergTable, at(appended), analyzedAt - 1).isUnknown());
        // an incremental read, no snapshot
        Assertions.assertTrue(metadata.getChangesSinceAnalyze(icebergTable,
                TvrTableDelta.of(TvrVersion.of(analyzedSnapshot.snapshotId()), TvrVersion.of(appended.snapshotId())),
                analyzedAt).isUnknown());
        Assertions.assertTrue(metadata.getChangesSinceAnalyze(icebergTable, TvrTableSnapshot.empty(), analyzedAt)
                .isUnknown());
    }

    @Test
    public void testChangesSinceAnalyzeOnlyLookAfterIt() {
        // ANALYZE is not bound to one snapshot: deletes and overwrites committed before it wrote its statistics are
        // part of what it measured, whatever snapshot it read
        IcebergMetadata metadata = newChangesMetadata();
        Schema schema = new Schema(required(1, "k1", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.unpartitioned();
        TestTables.TestTable table = create(schema, spec, "tbChangesSinceAnalyzeBefore", 2);
        DataFile data = dataFile(spec, "changes-before-data", 3);
        table.newAppend().appendFile(data).commit();
        table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(spec).ofPositionDeletes()
                .withPath("/path/to/changes-before-pos.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10).withRecordCount(1).build()).commit();
        Snapshot overwritten = commitAfter(table, table.currentSnapshot(), () -> table.newOverwrite().deleteFile(data)
                .addFile(dataFile(spec, "changes-before-swapped", 3)).commit());
        IcebergTable icebergTable = new IcebergTable(4, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), table, Maps.newHashMap());
        Assertions.assertTrue(metadata.getChangesSinceAnalyze(icebergTable, at(overwritten),
                overwritten.timestampMillis()).isUnchanged());
        Snapshot appended = commitAfter(table, overwritten,
                () -> table.newAppend().appendFile(dataFile(spec, "changes-before-appended", 5)).commit());
        Assertions.assertEquals(5, metadata.getChangesSinceAnalyze(icebergTable, at(appended),
                overwritten.timestampMillis()).appendedRows());
    }

    @Test
    public void testPartitionPrune() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("id", INT), new Column("data", STRING));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableA, Maps.newHashMap());
        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<ColumnRefOperator, Column>();
        ColumnRefOperator columnRefOperator1 = new ColumnRefOperator(3, IntegerType.INT, "id", true);
        ColumnRefOperator columnRefOperator2 = new ColumnRefOperator(4, StringType.STRING, "data", true);
        colRefToColumnMetaMap.put(columnRefOperator1, new Column("id", IntegerType.INT));
        colRefToColumnMetaMap.put(columnRefOperator2, new Column("data", StringType.STRING));
        new ConnectContext().setThreadLocalInfo();

        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(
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
        TvrVersionRange versionRange = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableA.currentSnapshot().snapshotId()));
        partitionKeys = metadata.getPrunedPartitions(icebergTable, null, 100, versionRange);
        Assertions.assertEquals(2, partitionKeys.size());
    }

    @Test
    public void testPruneNullPartition() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("dt", DATE));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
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
        TvrVersionRange versionRange = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableI.currentSnapshot().snapshotId()));
        List<PartitionKey> partitionKeys = metadata.getPrunedPartitions(icebergTable, null, -1, versionRange);
        Assertions.assertTrue(partitionKeys.get(0).getKeys().get(0) instanceof NullLiteral);
    }

    @Test
    public void testPartitionPruneWithDuplicated() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("id", INT), new Column("data", STRING));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).appendFile(FILE_A_1).commit();
        mockedNativeTableA.refresh();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableA, Maps.newHashMap());
        TvrVersionRange versionRange = TvrTableSnapshot.of(Optional.of(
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
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES,
                new ConnectorProperties(ConnectorType.ICEBERG,
                        Map.of(ConnectorProperties.ENABLE_GET_STATS_FROM_EXTERNAL_METADATA, "true")), null);
        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<ColumnRefOperator, Column>();
        ColumnRefOperator columnRefOperator1 = new ColumnRefOperator(3, IntegerType.INT, "id", true);
        ColumnRefOperator columnRefOperator2 = new ColumnRefOperator(4, StringType.STRING, "data", true);
        colRefToColumnMetaMap.put(columnRefOperator1, new Column("id", IntegerType.INT));
        colRefToColumnMetaMap.put(columnRefOperator2, new Column("data", StringType.STRING));
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        mockedNativeTableA.refresh();

        new ConnectContext().setThreadLocalInfo();
        OptimizerContext context = OptimizerFactory.mockContext(ConnectContext.get(), new ColumnRefFactory());

        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableA.currentSnapshot().snapshotId()));
        // the same data file committed twice is counted twice, as the table metadata does
        Statistics statistics = scanStatistics(metadata, context, icebergTable, colRefToColumnMetaMap, null, version);
        Assertions.assertEquals(4.0, statistics.getOutputRowCount(), 0.001);
    }

    @Test
    public void testTimeStampIdentityPartitionPrune() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("ts", DATETIME));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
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
        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableE.currentSnapshot().snapshotId()));
        List<PartitionKey> partitionKeys = metadata.getPrunedPartitions(icebergTable, null, 1, version);
        Assertions.assertEquals("2023-10-30 03:45:56", partitionKeys.get(0).getKeys().get(0).getStringValue());
    }

    @Test
    public void testTransformedPartitionPrune() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("ts", DATETIME));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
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
        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableD.currentSnapshot().snapshotId()));
        List<PartitionKey> partitionKeys = metadata.getPrunedPartitions(icebergTable, null, -1, version);
        Assertions.assertEquals("438292", partitionKeys.get(0).getKeys().get(0).getStringValue());
    }

    @Test
    public void testDateDayPartitionPrune() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("dt", DATE));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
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
        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableF.currentSnapshot().snapshotId()));
        List<PartitionKey> partitionKeys = metadata.getPrunedPartitions(icebergTable, null, -1, version);
        Assertions.assertEquals("19660", partitionKeys.get(0).getKeys().get(0).getStringValue());
    }

    @Test
    public void testPartitionSourceColumnRanges() {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        List<Column> columns = Lists.newArrayList(new Column("k1", INT), new Column("dt", DATE));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", columns, mockedNativeTableF, Maps.newHashMap());

        long firstSnapshot = -1;
        for (int day : new int[] {19660, 19665}) {
            org.apache.iceberg.PartitionKey partitionKey = new org.apache.iceberg.PartitionKey(SPEC_F, SCHEMA_F);
            partitionKey.set(0, day);
            mockedNativeTableF.newAppend().appendFile(DataFiles.builder(SPEC_F)
                    .withPath("/path/to/data-f-" + day + ".parquet")
                    .withFileSizeInBytes(20)
                    .withPartition(partitionKey)
                    .withRecordCount(2)
                    .build()).commit();
            mockedNativeTableF.refresh();
            if (firstSnapshot < 0) {
                firstSnapshot = mockedNativeTableF.currentSnapshot().snapshotId();
            }
        }
        long lastSnapshot = mockedNativeTableF.currentSnapshot().snapshotId();

        java.util.Map<String, com.starrocks.common.Pair<Double, Double>> ranges =
                metadata.getPartitionSourceColumnRanges(icebergTable, TvrTableSnapshot.of(Optional.of(lastSnapshot)));
        Assertions.assertEquals(com.starrocks.common.Pair.create(
                (double) com.starrocks.sql.optimizer.Utils.getLongFromDateTime(
                        java.time.LocalDate.ofEpochDay(19660).atStartOfDay()),
                (double) com.starrocks.sql.optimizer.Utils.getLongFromDateTime(
                        java.time.LocalDate.ofEpochDay(19665).atStartOfDay())), ranges.get("dt"));
        // the snapshot queried, not the current one
        Assertions.assertEquals(ranges.get("dt").first,
                metadata.getPartitionSourceColumnRanges(icebergTable,
                        TvrTableSnapshot.of(Optional.of(firstSnapshot))).get("dt").second);
        // an incremental read covers only part of the table
        Assertions.assertTrue(metadata.getPartitionSourceColumnRanges(icebergTable,
                TvrTableDelta.of(firstSnapshot, lastSnapshot)).isEmpty());
        Assertions.assertTrue(metadata.getPartitionSourceColumnRanges(icebergTable, TvrTableSnapshot.empty()).isEmpty());

        // After a rename, a read bound to the snapshot's schema keys the range by the column name the query uses.
        mockedNativeTableF.updateSchema().renameColumn("dt", "dt_new").commit();
        mockedNativeTableF.refresh();
        IcebergTable boundTable = icebergTable.withReadMetadata(
                IcebergMetadata.getSnapshotSchema(mockedNativeTableF, lastSnapshot),
                IcebergMetadata.getSnapshotSpecs(mockedNativeTableF, lastSnapshot));
        Assertions.assertEquals(ranges.get("dt"), metadata.getPartitionSourceColumnRanges(boundTable,
                TvrTableSnapshot.of(Optional.of(lastSnapshot))).get("dt"));
    }

    @Test
    public void testIcebergFilter() {
        List<ScalarOperator> arguments = new ArrayList<>(2);
        arguments.add(ConstantOperator.createVarchar("day"));
        arguments.add(new ColumnRefOperator(2, IntegerType.INT, "date_col", true));
        ScalarOperator callOperator = new CallOperator("date_trunc", DateType.DATE, arguments);

        List<ScalarOperator> newArguments = new ArrayList<>(2);
        newArguments.add(ConstantOperator.createVarchar("day"));
        newArguments.add(new ColumnRefOperator(22, IntegerType.INT, "date_col", true));
        ScalarOperator newCallOperator = new CallOperator("date_trunc", DateType.DATE, newArguments);

        GetRemoteFilesParams callParams = GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(TvrTableSnapshot.of(Optional.of(1L)))
                .setPredicate(callOperator)
                .setFieldNames(Lists.newArrayList())
                .setLimit(10)
                .build();

        GetRemoteFilesParams newCallParams = GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(TvrTableSnapshot.of(Optional.of(1L)))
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
    public void testPredicateSearchKeyIgnoresFieldNames() {
        GetRemoteFilesParams leftParams = GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(TvrTableSnapshot.of(Optional.of(1L)))
                .setFieldNames(Lists.newArrayList("c1"))
                .build();
        GetRemoteFilesParams rightParams = GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(TvrTableSnapshot.of(Optional.of(1L)))
                .setFieldNames(Lists.newArrayList("c2"))
                .build();

        PredicateSearchKey leftKey = PredicateSearchKey.of("db", "table", leftParams);
        PredicateSearchKey rightKey = PredicateSearchKey.of("db", "table", rightParams);

        Assertions.assertEquals(leftKey, rightKey);
        Assertions.assertEquals(leftKey.hashCode(), rightKey.hashCode());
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
                Executors.newSingleThreadExecutor(), null);
        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableB.currentSnapshot().snapshotId()));
        ConnectorMetadataRequestContext requestContext = new ConnectorMetadataRequestContext();
        requestContext.setTableVersionRange(version);
        List<String> partitionNames = metadata.listPartitionNames("db", "table", requestContext);
        Assertions.assertEquals(2, partitionNames.size());
        Assertions.assertTrue(partitionNames.contains("k2=2"));
        Assertions.assertTrue(partitionNames.contains("k2=3"));
    }

    @Test
    public void testPartitionsAtAnEarlierSnapshot() {
        mockedNativeTableB.newAppend().appendFile(FILE_B_1).commit();
        long earlier = mockedNativeTableB.currentSnapshot().snapshotId();
        DataFile laterFileInK2Is2 = DataFiles.builder(SPEC_B)
                .withPath("/path/to/data-b1-later.parquet")
                .withFileSizeInBytes(20)
                .withPartitionPath("k2=2")
                .withRecordCount(5)
                .build();
        mockedNativeTableB.newAppend().appendFile(laterFileInK2Is2).appendFile(FILE_B_2).commit();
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
                Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME,
                "resource_name", "db",
                "table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());
        ConnectorMetadataRequestContext atEarlier = new ConnectorMetadataRequestContext();
        atEarlier.setTableVersionRange(TvrTableSnapshot.of(Optional.of(earlier)));

        Assertions.assertEquals(List.of("k2=2"), metadata.listPartitionNames("db", "table", atEarlier));
        PartitionInfo readAtEarlier = metadata.getPartitions(icebergTable, List.of("k2=2"), atEarlier).get(0);
        PartitionInfo readLive = metadata.getPartitions(icebergTable, List.of("k2=2")).get(0);
        Assertions.assertNotEquals(readLive.getVersion(), readAtEarlier.getVersion());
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
                Executors.newSingleThreadExecutor(), null);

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
                Executors.newSingleThreadExecutor(), null);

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
                Executors.newSingleThreadExecutor(), null);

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
        new ConnectContext();
        new Expectations() {
            {
                icebergCatalog.refreshTable(anyString, anyString, (ConnectContext) any, null);
                result = new StarRocksConnectorException("refresh failed");
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), null);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
                "table_name", "", new ArrayList<>(), mockedNativeTableD, Maps.newHashMap());
        metadata.refreshTable("db", icebergTable, null, true);
    }

    @Test
    public void testInvalidateTableForReadDoesNoRemoteLoad() {
        AtomicInteger remoteLoads = new AtomicInteger();
        AtomicReference<org.apache.iceberg.Table> remoteTable = new AtomicReference<>(mockedNativeTableA);
        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tableName)
                    throws StarRocksConnectorException {
                remoteLoads.incrementAndGet();
                return remoteTable.get();
            }
        };
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(CATALOG_NAME, icebergHiveCatalog,
                DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, cachingIcebergCatalog,
                Executors.newSingleThreadExecutor(), null);

        Assertions.assertSame(mockedNativeTableA, cachingIcebergCatalog.getTable(connectContext, "db", "table"));
        Assertions.assertEquals(1, remoteLoads.get());

        // The remote table moves on; invalidating it for a read must not load it, only drop the cached object.
        remoteTable.set(mockedNativeTableB);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db",
                "table", "", new ArrayList<>(), mockedNativeTableA, Maps.newHashMap());
        metadata.invalidateTableForRead("db", icebergTable);
        Assertions.assertEquals(1, remoteLoads.get());

        // The next read loads the table as it is now.
        Assertions.assertSame(mockedNativeTableB, cachingIcebergCatalog.getTable(connectContext, "db", "table"));
        Assertions.assertEquals(2, remoteLoads.get());
    }

    @Test
    public void testAlterTable(@Mocked IcebergHiveCatalog icebergHiveCatalog) throws StarRocksException {
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);

        TableName tableName = new TableName("db", "tbl");
        ColumnDef c1 = new ColumnDef("col1", new TypeDef(TypeFactory.createType(PrimitiveType.INT)), true);
        AddColumnClause addColumnClause = new AddColumnClause(c1, null, null, new HashMap<>());

        ColumnDef c2 = new ColumnDef("col2", new TypeDef(TypeFactory.createType(PrimitiveType.BIGINT)), true);
        ColumnDef c3 = new ColumnDef("col3", new TypeDef(TypeFactory.createType(PrimitiveType.VARCHAR)), true);
        ColumnDef cdt = new ColumnDef("dt", new TypeDef(TypeFactory.createType(PrimitiveType.DATE)), true);
        List<ColumnDef> cols = new ArrayList<>();
        cols.add(c2);
        cols.add(c3);
        cols.add(cdt);
        AddColumnsClause addColumnsClause = new AddColumnsClause(cols, null, new HashMap<>());

        List<AlterClause> clauses = Lists.newArrayList();
        clauses.add(addColumnClause);
        clauses.add(addColumnsClause);
        AlterTableStmt stmt = new AlterTableStmt(createTableRef(tableName), clauses);
        metadata.alterTable(new ConnectContext(), stmt);
        clauses.clear();

        // must be default null
        ColumnDef c4 = new ColumnDef("col4", new TypeDef(TypeFactory.createType(PrimitiveType.INT)), false);
        AddColumnClause addC4 = new AddColumnClause(c4, null, null, new HashMap<>());
        clauses.add(addC4);
        AlterTableStmt stmtC4 = new AlterTableStmt(createTableRef(tableName), clauses);
        Assertions.assertThrows(DdlException.class, () -> metadata.alterTable(new ConnectContext(), stmtC4));
        clauses.clear();

        // drop/rename/modify column
        DropColumnClause dropColumnClause = new DropColumnClause("col1", null, new HashMap<>());
        ColumnRenameClause columnRenameClause = new ColumnRenameClause("col2", "col22");
        ColumnDef newCol = new ColumnDef("col1", new TypeDef(TypeFactory.createType(PrimitiveType.BIGINT)), true);
        Map<String, String> properties = new HashMap<>();
        ModifyColumnClause modifyColumnClause =
                new ModifyColumnClause(newCol, ColumnPosition.FIRST, null, properties);
        clauses.add(dropColumnClause);
        clauses.add(columnRenameClause);
        clauses.add(modifyColumnClause);
        metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName), clauses));

        // rename table
        clauses.clear();
        TableRenameClause tableRenameClause = new TableRenameClause("newTbl");
        clauses.add(tableRenameClause);
        metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName), clauses));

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
        metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName), clauses));

        // modify empty properties
        clauses.clear();
        Map<String, String> emptyProperties = new HashMap<>();
        ModifyTablePropertiesClause emptyPropertiesClause = new ModifyTablePropertiesClause(emptyProperties);
        clauses.add(emptyPropertiesClause);
        Assertions.assertThrows(DdlException.class,
                () -> metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName), clauses)));

        // modify unsupported properties
        clauses.clear();
        Map<String, String> invalidProperties = new HashMap<>();
        invalidProperties.put(FILE_FORMAT, "parquet");
        invalidProperties.put(COMPRESSION_CODEC, "zzz");
        ModifyTablePropertiesClause invalidCompressionClause = new ModifyTablePropertiesClause(invalidProperties);
        clauses.add(invalidCompressionClause);
        Assertions.assertThrows(DdlException.class,
                () -> metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName), clauses)));

        // identifier fields are schema metadata, not a settable property
        clauses.clear();
        clauses.add(new ModifyTablePropertiesClause(new HashMap<>(Map.of("identifier-fields", "id"))));
        DdlException identifierError = Assertions.assertThrows(DdlException.class,
                () -> metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName), clauses)));
        Assertions.assertTrue(identifierError.getMessage().contains("identifier-fields"), identifierError.getMessage());

        // add & drop partition columns
        {
            SlotRef partitionSlot = new SlotRef(tableName, "dt");
            clauses.clear();
            AddPartitionColumnClause addPartitionColumnClause =
                    new AddPartitionColumnClause(List.of(partitionSlot), NodePosition.ZERO);
            clauses.add(addPartitionColumnClause);
            metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName), clauses));

            clauses.clear();
            DropPartitionColumnClause dropPartitionColumnClause = new DropPartitionColumnClause(List.of(partitionSlot),
                    NodePosition.ZERO);
            clauses.add(dropPartitionColumnClause);
            metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName), clauses));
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
                                    new AlterTableStmt(createTableRef(tableName), clauses)));
                    continue;
                } else {
                    metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName), clauses));
                }

                clauses.clear();
                DropPartitionColumnClause dropPartitionColumnClause =
                        new DropPartitionColumnClause(List.of(functionCallExpr), NodePosition.ZERO);
                clauses.add(dropPartitionColumnClause);
                if (badFunctions.contains(fn)) {
                    Assertions.assertThrows(SemanticException.class,
                            () -> metadata.alterTable(new ConnectContext(),
                                    new AlterTableStmt(createTableRef(tableName), clauses)));
                } else {
                    metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName), clauses));
                }
            }
        }
    }

    @Test
    public void testReplacePartitionColumnV1Rejected() throws StarRocksException {
        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tblName) {
                return mockedNativeTableF;
            }

            @Mock
            Database getDB(ConnectContext context, String dbName) {
                return new Database(1, dbName);
            }

            @Mock
            boolean tableExists(ConnectContext context, String dbName, String tblName) {
                return true;
            }
        };

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);

        TableName tableName = new TableName("db", "tbl");
        SlotRef partitionSlot = new SlotRef(tableName, "dt");
        FunctionCallExpr dayExpr = new FunctionCallExpr("day", Lists.newArrayList(partitionSlot));
        FunctionCallExpr monthExpr = new FunctionCallExpr("month", Lists.newArrayList(partitionSlot));

        // REPLACE PARTITION COLUMN should be rejected for v1 tables
        Assertions.assertThrows(DdlException.class, () -> metadata.alterTable(new ConnectContext(),
                new AlterTableStmt(createTableRef(tableName),
                        List.of(new ReplacePartitionColumnClause(dayExpr, monthExpr, NodePosition.ZERO)))));
    }

    @Test
    public void testReplacePartitionColumn() throws StarRocksException {
        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tblName) {
                return mockedNativeTableFV2;
            }

            @Mock
            Database getDB(ConnectContext context, String dbName) {
                return new Database(1, dbName);
            }

            @Mock
            boolean tableExists(ConnectContext context, String dbName, String tblName) {
                return true;
            }
        };

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);

        TableName tableName = new TableName("db", "tbl");
        SlotRef partitionSlot = new SlotRef(tableName, "dt");
        FunctionCallExpr dayExpr = new FunctionCallExpr("day", Lists.newArrayList(partitionSlot));
        FunctionCallExpr monthExpr = new FunctionCallExpr("month", Lists.newArrayList(partitionSlot));

        // replace day(dt) with month(dt) on v2 table should succeed
        metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName),
                List.of(new ReplacePartitionColumnClause(dayExpr, monthExpr, NodePosition.ZERO))));
        mockedNativeTableFV2.refresh();
        List<String> partitionFields = IcebergApiConverter.toPartitionFields(mockedNativeTableFV2.spec(), false);
        Assertions.assertTrue(partitionFields.contains("month(`dt`)"));
        Assertions.assertFalse(partitionFields.contains("day(`dt`)"));

        // replace with non-existent old partition column should fail
        Assertions.assertThrows(DdlException.class, () -> metadata.alterTable(new ConnectContext(),
                new AlterTableStmt(createTableRef(tableName),
                        List.of(new ReplacePartitionColumnClause(dayExpr, monthExpr, NodePosition.ZERO)))));

        // replace with same old and new partition column should fail
        Assertions.assertThrows(DdlException.class, () -> metadata.alterTable(new ConnectContext(),
                new AlterTableStmt(createTableRef(tableName),
                        List.of(new ReplacePartitionColumnClause(monthExpr, monthExpr, NodePosition.ZERO)))));
    }

    @Test
    public void testReplacePartitionColumnByFieldName() throws StarRocksException {
        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tblName) {
                return mockedNativeTableFV2;
            }

            @Mock
            Database getDB(ConnectContext context, String dbName) {
                return new Database(1, dbName);
            }

            @Mock
            boolean tableExists(ConnectContext context, String dbName, String tblName) {
                return true;
            }
        };

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);

        TableName tableName = new TableName("db", "tbl");
        SlotRef partitionSlot = new SlotRef(tableName, "dt");
        FunctionCallExpr monthExpr = new FunctionCallExpr("month", Lists.newArrayList(partitionSlot));

        // replace by field name: "dt_day" is the default name for day(dt)
        SlotRef fieldNameRef = new SlotRef(tableName, "dt_day");
        metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName),
                List.of(new ReplacePartitionColumnClause(fieldNameRef, monthExpr, NodePosition.ZERO))));
        mockedNativeTableFV2.refresh();
        List<String> partitionFields = IcebergApiConverter.toPartitionFields(mockedNativeTableFV2.spec(), false);
        Assertions.assertTrue(partitionFields.contains("month(`dt`)"));
        Assertions.assertFalse(partitionFields.contains("day(`dt`)"));

        // non-existent field name should fail
        SlotRef badFieldName = new SlotRef(tableName, "no_such_field");
        Assertions.assertThrows(DdlException.class, () -> metadata.alterTable(new ConnectContext(),
                new AlterTableStmt(createTableRef(tableName),
                        List.of(new ReplacePartitionColumnClause(badFieldName, monthExpr, NodePosition.ZERO)))));
    }

    @Test
    public void testReplacePartitionColumnNewAlreadyExists() throws StarRocksException {
        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tblName) {
                return mockedNativeTableFV2;
            }

            @Mock
            Database getDB(ConnectContext context, String dbName) {
                return new Database(1, dbName);
            }

            @Mock
            boolean tableExists(ConnectContext context, String dbName, String tblName) {
                return true;
            }
        };

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);

        TableName tableName = new TableName("db", "tbl");
        SlotRef partitionSlot = new SlotRef(tableName, "dt");
        FunctionCallExpr monthExpr = new FunctionCallExpr("month", Lists.newArrayList(partitionSlot));

        // First add month(dt) so table has both day(dt) and month(dt)
        metadata.alterTable(new ConnectContext(), new AlterTableStmt(createTableRef(tableName),
                List.of(new AddPartitionColumnClause(List.of(monthExpr), NodePosition.ZERO))));
        mockedNativeTableFV2.refresh();

        // Try to replace day(dt) with month(dt) - should fail because month(dt) already exists
        FunctionCallExpr dayExpr2 = new FunctionCallExpr("day", Lists.newArrayList(new SlotRef(tableName, "dt")));
        FunctionCallExpr monthExpr2 = new FunctionCallExpr("month", Lists.newArrayList(new SlotRef(tableName, "dt")));
        Assertions.assertThrows(DdlException.class, () -> metadata.alterTable(new ConnectContext(),
                new AlterTableStmt(createTableRef(tableName),
                        List.of(new ReplacePartitionColumnClause(dayExpr2, monthExpr2, NodePosition.ZERO)))));
    }

    @Test
    public void testReplacePartitionColumnSchemaColumnAsFieldName() throws StarRocksException {
        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tblName) {
                return mockedNativeTableFV2;
            }

            @Mock
            Database getDB(ConnectContext context, String dbName) {
                return new Database(1, dbName);
            }

            @Mock
            boolean tableExists(ConnectContext context, String dbName, String tblName) {
                return true;
            }
        };

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);

        TableName tableName = new TableName("db", "tbl");
        SlotRef partitionSlot = new SlotRef(tableName, "dt");
        FunctionCallExpr monthExpr = new FunctionCallExpr("month", Lists.newArrayList(partitionSlot));

        // Using "dt" as old partition - "dt" is a schema column name, so resolvePartitionFieldName
        // returns null (treats it as identity transform, not a field name reference)
        // This should fail because identity(dt) is not an existing partition (day(dt) is)
        SlotRef schemaColRef = new SlotRef(tableName, "dt");
        Assertions.assertThrows(DdlException.class, () -> metadata.alterTable(new ConnectContext(),
                new AlterTableStmt(createTableRef(tableName),
                        List.of(new ReplacePartitionColumnClause(schemaColRef, monthExpr, NodePosition.ZERO)))));
    }

    @Test
    public void testGetIcebergMetricsConfig() {
        List<Column> columns = Lists.newArrayList(new Column("k1", INT),
                new Column("k2", STRING),
                new Column("k3", STRING),
                new Column("k4", STRING),
                new Column("k5", STRING));
        new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "db_name",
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
    public void testGetMetaSpec(@Mocked LocalMetastore localMetastore, @Mocked TemporaryTableMgr temporaryTableMgr)
            throws Exception {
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
                Executors.newSingleThreadExecutor(),
                new IcebergCatalogProperties(DEFAULT_CONFIG));
        ConnectContext.set(connectContext);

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

        int mode = Config.iceberg_metadata_table_payload_mode;
        try {
            // mode 2 (tests): always the JSON forms
            Config.iceberg_metadata_table_payload_mode = 2;
            IcebergMetaSpec forced = metadataMgr.getSerializedMetaSpec(
                    "catalog", "db", "tg", -1, null, MetadataTableType.LOGICAL_ICEBERG_METADATA).cast();
            Assertions.assertNotNull(forced.getTable());
            JsonNode envelope = Assertions.assertDoesNotThrow(() -> new ObjectMapper().readTree(forced.getJsonPayload()));
            Assertions.assertEquals(1, envelope.get("format").asInt());
            // no build: every BE reads the JSON form
            Assertions.assertEquals("", envelope.get("build").asText());
            Assertions.assertEquals(org.apache.iceberg.expressions.Expressions.alwaysTrue(),
                    org.apache.iceberg.expressions.ExpressionParser.fromJson(forced.getPredicateJson()));
            JsonNode payload = envelope.get("table");
            Assertions.assertEquals(mockedNativeTableG.name(), payload.get("name").asText());
            Assertions.assertEquals(mockedNativeTableG.location(), payload.get("location").asText());
            Assertions.assertEquals(SchemaParser.toJson(mockedNativeTableG.schema()), payload.get("schema").asText());
            Assertions.assertEquals(TestTables.LocalFileIO.class.getName(), payload.get("file_io").get("impl").asText());

            // mode 0: the Java form only
            Config.iceberg_metadata_table_payload_mode = 0;
            IcebergMetaSpec javaOnly = metadataMgr.getSerializedMetaSpec(
                    "catalog", "db", "tg", -1, null, MetadataTableType.LOGICAL_ICEBERG_METADATA).cast();
            Assertions.assertNotNull(javaOnly.getTable());
            Assertions.assertNull(javaOnly.getJsonPayload());
            Assertions.assertNull(javaOnly.getPredicateJson());

            // mode 1: the JSON forms only while an alive node runs another build (a rolling upgrade)
            Config.iceberg_metadata_table_payload_mode = 1;
            List<ComputeNode> nodes = new ArrayList<>();
            new MockUp<SystemInfoService>() {
                @Mock
                public Stream<ComputeNode> backendAndComputeNodeStream() {
                    return nodes.stream();
                }
            };
            Function<String, IcebergMetaSpec> specWithNode = version -> {
                nodes.clear();
                ComputeNode node = new ComputeNode(1L, "127.0.0.1", 9050);
                node.setAlive(true);
                node.setVersion(version);
                nodes.add(node);
                return metadataMgr.getSerializedMetaSpec(
                        "catalog", "db", "tg", -1, null, MetadataTableType.LOGICAL_ICEBERG_METADATA).cast();
            };
            Assertions.assertNull(specWithNode.apply(IcebergMetadata.metadataPayloadBuild()).getJsonPayload());
            IcebergMetaSpec upgrading = specWithNode.apply("another-build");
            Assertions.assertNotNull(upgrading.getJsonPayload());
            Assertions.assertNotNull(upgrading.getPredicateJson());
            Assertions.assertEquals(IcebergMetadata.metadataPayloadBuild(),
                    new ObjectMapper().readTree(upgrading.getJsonPayload()).get("build").asText());

            // a table the JSON form cannot express: the Java forms only, as before
            new MockUp<IcebergTablePayload>() {
                @Mock
                public String toJson(SerializableTable table, String build) {
                    throw new IllegalStateException("cannot express the table");
                }
            };
            IcebergMetaSpec failed = specWithNode.apply("another-build");
            Assertions.assertNotNull(failed.getTable());
            Assertions.assertNull(failed.getJsonPayload());
            Assertions.assertNull(failed.getPredicateJson());
        } finally {
            Config.iceberg_metadata_table_payload_mode = mode;
        }
    }

    @Test
    public void testMetadataTableScanSerializesUncachedTable(@Mocked LocalMetastore localMetastore,
                                                             @Mocked TemporaryTableMgr temporaryTableMgr) throws Exception {
        mockedNativeTableG.newAppend().appendFile(FILE_B_5).commit();
        mockedNativeTableA.newAppend().appendFile(FILE_A).commit();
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
        // The table the catalog serves now: its metadata file is not the one of the cached table.
        AtomicInteger uncachedLoads = new AtomicInteger();
        new MockUp<CachingIcebergCatalog>() {
            @Mock
            public org.apache.iceberg.Table getTableUncached(ConnectContext context, String dbName, String tableName) {
                uncachedLoads.incrementAndGet();
                return mockedNativeTableA;
            }
        };

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(
                CATALOG_NAME, icebergHiveCatalog, DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, cachingIcebergCatalog,
                Executors.newSingleThreadExecutor(),
                new IcebergCatalogProperties(DEFAULT_CONFIG));
        ConnectContext.set(connectContext);
        ConnectContext.get().getSessionVariable().setEnableIcebergColumnStatistics(false);

        int mode = Config.iceberg_metadata_table_payload_mode;
        try {
            // mode 2: the JSON payload names the serialized table
            Config.iceberg_metadata_table_payload_mode = 2;
            IcebergMetaSpec snapshots = metadata.getSerializedMetaSpec(
                    "db", "tg", -1, null, MetadataTableType.SNAPSHOTS).cast();
            Assertions.assertEquals(1, uncachedLoads.get());
            Assertions.assertEquals(mockedNativeTableA.name(),
                    new ObjectMapper().readTree(snapshots.getJsonPayload()).get("table").get("name").asText());

            // another single-split scan of the table in the query reuses the table loaded for the first one
            IcebergMetaSpec allManifests = metadata.getSerializedMetaSpec(
                    "db", "tg", -1, null, MetadataTableType.ALL_MANIFESTS).cast();
            Assertions.assertEquals(1, uncachedLoads.get());
            Assertions.assertEquals(mockedNativeTableA.name(),
                    new ObjectMapper().readTree(allManifests.getJsonPayload()).get("table").get("name").asText());

            // a table split by manifest keeps the table its splits were planned from
            IcebergMetaSpec files = metadata.getSerializedMetaSpec(
                    "db", "tg", -1, null, MetadataTableType.FILES).cast();
            Assertions.assertEquals(1, uncachedLoads.get());
            Assertions.assertEquals(mockedNativeTableG.name(),
                    new ObjectMapper().readTree(files.getJsonPayload()).get("table").get("name").asText());
        } finally {
            Config.iceberg_metadata_table_payload_mode = mode;
        }
    }

    @Test
    public void testJsonPayloadRebuildsTheTable() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("payload", new HashMap<>());
        catalog.createNamespace(Namespace.of("db"));
        org.apache.iceberg.Table table = catalog.createTable(TableIdentifier.of("db", "t"), SCHEMA_A, SPEC_A);
        SerializableTable source = new SerializableTable(table, table.io());

        String json = IcebergTablePayload.toJson(source, IcebergMetadata.metadataPayloadBuild());
        Assertions.assertEquals(IcebergMetadata.metadataPayloadBuild(), IcebergTablePayload.readBuild(json));
        SerializableTable rebuilt = IcebergTablePayload.fromJson(json);
        Assertions.assertEquals(table.name(), rebuilt.name());
        Assertions.assertEquals(table.location(), rebuilt.location());
        Assertions.assertEquals(table.uuid(), rebuilt.uuid());
        Assertions.assertTrue(table.schema().sameSchema(rebuilt.schema()));
        Assertions.assertEquals(table.specs(), rebuilt.specs());
        Assertions.assertEquals(table.sortOrder(), rebuilt.sortOrder());
        Assertions.assertEquals(table.properties(), rebuilt.properties());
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
                Executors.newSingleThreadExecutor(), catalogProperties);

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
    public void testGetMetaSpecForAllSnapshotsTables(@Mocked LocalMetastore localMetastore,
                                                     @Mocked TemporaryTableMgr temporaryTableMgr) {
        mockedNativeTableA.newAppend().appendFile(FILE_A).commit();
        mockedNativeTableA.newRowDelta().addDeletes(FILE_A_DELETES).commit();
        // rewrites the data manifest, so the first one is reachable only from the older snapshots
        mockedNativeTableA.newDelete().deleteFile(FILE_A).commit();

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

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        CachingIcebergCatalog cachingIcebergCatalog = new CachingIcebergCatalog(
                CATALOG_NAME, icebergHiveCatalog, DEFAULT_CATALOG_PROPERTIES, Executors.newSingleThreadExecutor());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, cachingIcebergCatalog,
                Executors.newSingleThreadExecutor(), new IcebergCatalogProperties(DEFAULT_CONFIG));
        MetadataMgr metadataMgr = new MetadataMgr(localMetastore, temporaryTableMgr, null, null);
        new MockUp<MetadataMgr>() {
            @Mock
            public Optional<ConnectorMetadata> getOptionalMetadata(String catalogName) {
                return Optional.of(metadata);
            }
        };

        Set<String> allManifests = new HashSet<>();
        Set<String> liveDataManifests = new HashSet<>();
        Set<String> liveDeleteManifests = new HashSet<>();
        for (Snapshot snapshot : mockedNativeTableA.snapshots()) {
            for (ManifestFile manifest : snapshot.allManifests(mockedNativeTableA.io())) {
                allManifests.add(manifest.path());
                if (manifest.hasAddedFiles() || manifest.hasExistingFiles()) {
                    (manifest.content() == ManifestContent.DATA ? liveDataManifests : liveDeleteManifests)
                            .add(manifest.path());
                }
            }
        }
        Set<String> currentManifests = mockedNativeTableA.currentSnapshot().allManifests(mockedNativeTableA.io())
                .stream().map(ManifestFile::path).collect(Collectors.toSet());
        Assertions.assertTrue(allManifests.size() > currentManifests.size());

        Function<MetadataTableType, Set<String>> splitPaths = type -> {
            IcebergMetaSpec spec = metadataMgr.getSerializedMetaSpec("catalog", "db", "tg", -1, null, type).cast();
            List<String> paths = spec.getSplits().stream().map(RemoteMetaSplit::path).collect(Collectors.toList());
            Set<String> distinct = new HashSet<>(paths);
            Assertions.assertEquals(distinct.size(), paths.size(), "a manifest is scanned once");
            return distinct;
        };
        // $entries keeps the rewritten data manifest that holds only the DELETED entry of FILE_A
        Assertions.assertEquals(currentManifests, splitPaths.apply(MetadataTableType.ENTRIES));
        Assertions.assertTrue(splitPaths.apply(MetadataTableType.FILES).size() < currentManifests.size());
        Assertions.assertEquals(liveDataManifests, splitPaths.apply(MetadataTableType.ALL_DATA_FILES));
        Assertions.assertEquals(liveDeleteManifests, splitPaths.apply(MetadataTableType.ALL_DELETE_FILES));
        Assertions.assertEquals(allManifests, splitPaths.apply(MetadataTableType.ALL_ENTRIES));
        // the scanner reads the manifest lists itself
        Assertions.assertEquals(Set.of(IcebergMetaSplit.PLACEHOLDER_FILE_PATH),
                splitPaths.apply(MetadataTableType.ALL_MANIFESTS));
    }

    @Test
    public void testGetMetaSpecWithoutMainSnapshot(@Mocked LocalMetastore localMetastore,
                                                   @Mocked TemporaryTableMgr temporaryTableMgr) {
        // only a branch is written, so main has no snapshot
        org.apache.iceberg.Table branchOnly = create(SCHEMA_A, SPEC_A, "branch_only", 2);
        branchOnly.newAppend().appendFile(FILE_A).toBranch("b1").commit();
        Assertions.assertNull(branchOnly.currentSnapshot());
        org.apache.iceberg.Table neverWritten = create(SCHEMA_A, SPEC_A, "never_written", 2);

        new MockUp<IcebergHiveCatalog>() {
            @Mock
            org.apache.iceberg.Table getTable(ConnectContext context, String dbName, String tableName)
                    throws StarRocksConnectorException {
                return tableName.equals("branch_only") ? branchOnly : neverWritten;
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
                Executors.newSingleThreadExecutor(), new IcebergCatalogProperties(DEFAULT_CONFIG));
        MetadataMgr metadataMgr = new MetadataMgr(localMetastore, temporaryTableMgr, null, null);
        new MockUp<MetadataMgr>() {
            @Mock
            public Optional<ConnectorMetadata> getOptionalMetadata(String catalogName) {
                return Optional.of(metadata);
            }
        };

        BiFunction<String, MetadataTableType, IcebergMetaSpec> metaSpec = (tableName, type) ->
                metadataMgr.getSerializedMetaSpec("catalog", "db", tableName, -1, null, type).cast();
        for (String tableName : List.of("branch_only", "never_written")) {
            // read from the table metadata, not from the current snapshot
            for (MetadataTableType type : List.of(MetadataTableType.PROPERTIES, MetadataTableType.METADATA_LOG_ENTRIES,
                    MetadataTableType.REFS, MetadataTableType.SNAPSHOTS, MetadataTableType.ALL_MANIFESTS)) {
                IcebergMetaSpec spec = metaSpec.apply(tableName, type);
                Assertions.assertNotSame(IcebergMetaSpec.EMPTY, spec, tableName + " " + type);
                Assertions.assertEquals(List.of(IcebergMetaSplit.PLACEHOLDER_FILE_PATH),
                        spec.getSplits().stream().map(RemoteMetaSplit::path).collect(Collectors.toList()));
            }
            for (MetadataTableType type : List.of(MetadataTableType.FILES, MetadataTableType.PARTITIONS,
                    MetadataTableType.ENTRIES, MetadataTableType.MANIFESTS, MetadataTableType.HISTORY)) {
                Assertions.assertSame(IcebergMetaSpec.EMPTY, metaSpec.apply(tableName, type), tableName + " " + type);
            }
        }
        for (MetadataTableType type : List.of(MetadataTableType.ALL_DATA_FILES, MetadataTableType.ALL_ENTRIES)) {
            Assertions.assertEquals(1, metaSpec.apply("branch_only", type).getSplits().size());
            Assertions.assertEquals(0, metaSpec.apply("never_written", type).getSplits().size());
        }
    }

    @Test
    public void testMetadataTablePartitionFieldsSkipUnsupportedTypes() {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "t", Types.TimeType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("t").identity("id").build();
        org.apache.iceberg.Table table = create(schema, spec, "time_part", 2);
        // a TIME partition value cannot reach BE, so the partition struct of the metadata tables leaves it out
        Assertions.assertEquals(List.of("id"), IcebergPartitionUtils.getAllPartitionFields(table).stream()
                .map(PartitionField::name).collect(Collectors.toList()));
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
                Executors.newSingleThreadExecutor(),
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
                " data_sequence_number , column_stats , key_metadata , first_row_id FROM" +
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
        TvrVersionRange versionRange = TvrTableSnapshot.empty();
        Assertions.assertTrue(versionRange.isEmpty());
        versionRange = TvrTableSnapshot.of(Optional.of(1L));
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
    public void testGetCurrentTvrSnapshot(@Mocked IcebergHiveCatalog icebergHiveCatalog,
                                          @Mocked HiveTableOperations hiveTableOperations) {
        new Expectations() {
            {
                icebergHiveCatalog.getTable(connectContext, "db", "tbl");
                result = new BaseTable(hiveTableOperations, "tbl");
                minTimes = 0;
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        Table actual = metadata.getTable(new ConnectContext(), "db", "tbl");
        Assertions.assertEquals("tbl", actual.getName());
        Assertions.assertEquals(ICEBERG, actual.getType());
        TvrTableSnapshot tvrTableSnapshot = metadata.getCurrentTvrSnapshot("db", actual);
        Assertions.assertNotNull(tvrTableSnapshot);
        Assertions.assertFalse(tvrTableSnapshot.isEmpty());
        Assertions.assertEquals(0L, tvrTableSnapshot.to().getVersion());
    }

    @Test
    public void testListTableVersionRanges(@Mocked IcebergHiveCatalog icebergHiveCatalog,
                                           @Mocked HiveTableOperations hiveTableOperations) {
        new Expectations() {
            {
                icebergHiveCatalog.getTable(connectContext, "db", "tbl");
                result = new BaseTable(hiveTableOperations, "tbl");
                minTimes = 0;
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), null);
        Table actual = metadata.getTable(new ConnectContext(), "db", "tbl");
        Assertions.assertEquals("tbl", actual.getName());
        Assertions.assertEquals(ICEBERG, actual.getType());
        TvrTableSnapshot tvrTableSnapshot = metadata.getCurrentTvrSnapshot("db", actual);
        List<TvrTableDeltaTrait> deltas = metadata.listTableDeltaTraits("db", actual,
                TvrTableSnapshot.of(TvrVersion.of(0)), tvrTableSnapshot);
        Assertions.assertNotNull(deltas);
        Assertions.assertTrue(deltas.isEmpty());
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
        clause.setAnalyzedArgs(Map.of(RemoveOrphanFilesProcedure.OLDER_THAN,
                ConstantOperator.createChar("2024-01-01 00:00:00")));
        clause.setTableProcedure(RemoveOrphanFilesProcedure.getInstance());

        IcebergAlterTableExecutor executor = new IcebergAlterTableExecutor(new AlterTableStmt(
                createTableRef(tableName), List.of(clause)),
                icebergHiveCatalog.getTable(connectContext, tableName.getDb(), tableName.getTbl()), icebergHiveCatalog,
                connectContext,
                HDFS_ENVIRONMENT);
        executor.execute();

        // Illegal date
        tableName = new TableName(CATALOG_NAME, "db", "table");
        clause = new AlterTableOperationClause(NodePosition.ZERO, REMOVE_ORPHAN_FILES.toString(), List.of(), null);
        clause.setAnalyzedArgs(Map.of(RemoveOrphanFilesProcedure.OLDER_THAN,
                ConstantOperator.createChar("illegal date")));
        clause.setTableProcedure(RemoveOrphanFilesProcedure.getInstance());

        executor = new IcebergAlterTableExecutor(new AlterTableStmt(
                createTableRef(tableName), List.of(clause)),
                icebergHiveCatalog.getTable(connectContext, tableName.getDb(), tableName.getTbl()), icebergHiveCatalog,
                connectContext,
                HDFS_ENVIRONMENT);
        IcebergAlterTableExecutor finalExecutor = executor;
        Assertions.assertThrows(DdlException.class, finalExecutor::execute);

        // Default retention interval
        tableName = new TableName(CATALOG_NAME, "db", "table");
        clause = new AlterTableOperationClause(NodePosition.ZERO, REMOVE_ORPHAN_FILES.toString(), List.of(), null);
        clause.setAnalyzedArgs(Map.of(RemoveOrphanFilesProcedure.OLDER_THAN, ConstantOperator.createChar("")));
        clause.setTableProcedure(RemoveOrphanFilesProcedure.getInstance());

        executor = new IcebergAlterTableExecutor(new AlterTableStmt(
                createTableRef(tableName), List.of(clause)),
                icebergHiveCatalog.getTable(connectContext, tableName.getDb(), tableName.getTbl()), icebergHiveCatalog,
                connectContext,
                HDFS_ENVIRONMENT);
        finalExecutor = executor;
        Assertions.assertThrows(DdlException.class, finalExecutor::execute);

        // Mock snapshot behavior
        new Expectations() {
            {
                snapshot.snapshotId();
                result = 1L;
                minTimes = 0;

                snapshot.timestampMillis();
                result = System.currentTimeMillis();
                minTimes = 0;

                snapshot.parentId();
                result = 0L;
                minTimes = 0;
            }
        };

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
        clause.setAnalyzedArgs(Map.of(RemoveOrphanFilesProcedure.OLDER_THAN,
                ConstantOperator.createChar("2024-01-01 00:00:00")));
        clause.setTableProcedure(RemoveOrphanFilesProcedure.getInstance());

        executor = new IcebergAlterTableExecutor(new AlterTableStmt(
                createTableRef(tableName), List.of(clause)),
                icebergHiveCatalog.getTable(connectContext, tableName.getDb(), tableName.getTbl()), icebergHiveCatalog,
                connectContext,
                HDFS_ENVIRONMENT);
        executor.execute();
    }

    @Test
    public void testGetCatalogProperties(@Mocked IcebergCatalog icebergCatalog) {
        Map<String, String> expectedProps = ImmutableMap.of(
                "s3.access-key-id", "AKIA_TEST_KEY",
                "s3.secret-access-key", "test_secret_key",
                "client.region", "ap-northeast-2"
        );

        new Expectations() {
            {
                icebergCatalog.getCatalogProperties();
                result = expectedProps;
                times = 1;
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(
                CATALOG_NAME,
                HDFS_ENVIRONMENT,
                icebergCatalog,
                Executors.newSingleThreadExecutor(),
                DEFAULT_CATALOG_PROPERTIES
        );

        Map<String, String> result = metadata.getCatalogProperties();

        Assertions.assertEquals(expectedProps, result);
        Assertions.assertEquals("AKIA_TEST_KEY", result.get("s3.access-key-id"));
        Assertions.assertEquals("test_secret_key", result.get("s3.secret-access-key"));
        Assertions.assertEquals("ap-northeast-2", result.get("client.region"));
    }

    @Test
    public void testGetCatalogPropertiesEmpty(@Mocked IcebergCatalog icebergCatalog) {
        new Expectations() {
            {
                icebergCatalog.getCatalogProperties();
                result = ImmutableMap.of();
                times = 1;
            }
        };

        IcebergMetadata metadata = new IcebergMetadata(
                CATALOG_NAME,
                HDFS_ENVIRONMENT,
                icebergCatalog,
                Executors.newSingleThreadExecutor(),
                DEFAULT_CATALOG_PROPERTIES
        );

        Map<String, String> result = metadata.getCatalogProperties();

        Assertions.assertTrue(result.isEmpty());
    }

    @Test
    public void testDeleteOperationCommit() throws Exception {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        // Create a delete file with POSITION_DELETES content
        TIcebergDataFile deleteFile = new TIcebergDataFile();
        String deleteFilePath = mockedNativeTableA.location() + "/data/data_bucket=1/delete_file.parquet";
        deleteFile.setPath(deleteFilePath);
        deleteFile.setFormat("parquet");
        deleteFile.setRecord_count(10);
        deleteFile.setFile_size_in_bytes(1024);
        deleteFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=1/");
        deleteFile.setPartition_null_fingerprint("0");
        deleteFile.setFile_content(TIcebergFileContent.POSITION_DELETES);
        // Set referenced data file
        deleteFile.setReferenced_data_file(FILE_A.path().toString());

        TIcebergColumnStats columnStats = new TIcebergColumnStats();
        columnStats.setColumn_sizes(Map.of(1, 1000L, 2, 2000L));
        columnStats.setValue_counts(Map.of(1, 10L, 2, 10L));
        columnStats.setNull_value_counts(Map.of(1, 0L, 2, 0L));
        columnStats.setLower_bounds(Map.of(1, ByteBuffer.wrap("min_val".getBytes()),
                2, ByteBuffer.wrap("min_val2".getBytes())));

        columnStats.setUpper_bounds(Map.of(1, ByteBuffer.wrap("max_val".getBytes()),
                2, ByteBuffer.wrap("max_val2".getBytes())));
        deleteFile.setColumn_stats(columnStats);

        TSinkCommitInfo commitInfo = new TSinkCommitInfo();
        commitInfo.setIceberg_data_file(deleteFile);

        // Mock NodeMgr and Frontend for commit audit info
        new MockUp<NodeMgr>() {
            @Mock
            public Frontend getMySelf() {
                Frontend frontend = new Frontend(FrontendNodeType.LEADER, "test-fe", "127.0.0.1", 9010);
                return frontend;
            }
        };

        new MockUp<Frontend>() {
            @Mock
            public String getFeVersion() {
                return "test-version-delete-3.5.0";
            }
        };

        // Test commit with delete operation
        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(commitInfo),
                null, null, connectContext);

        // Verify the delete file was committed
        mockedNativeTableA.refresh();

        // Verify snapshot summary contains commit audit info for delete operation
        Snapshot snapshot = mockedNativeTableA.currentSnapshot();
        Assertions.assertNotNull(snapshot, "Current snapshot should exist");
        Map<String, String> summary = snapshot.summary();
        Assertions.assertEquals("StarRocks", summary.get("engine-name"),
                "Snapshot summary should contain engine-name=StarRocks for delete operation");
        Assertions.assertEquals("test-version-delete-3.5.0", summary.get("engine-version"),
                "Snapshot summary should contain engine-version for delete operation");
        Assertions.assertEquals("root", summary.get("starrocks_user"),
                "Snapshot summary should contain starrocks_user for delete operation");
        List<FileScanTask> fileScanTasks = Lists.newArrayList(mockedNativeTableA.newScan().planFiles());
        // We should have delete files in the scan
        boolean foundDelete = false;
        for (FileScanTask task : fileScanTasks) {
            if (!task.deletes().isEmpty()) {
                foundDelete = true;
                DeleteFile delete = task.deletes().get(0);
                Assertions.assertEquals(deleteFilePath, delete.path().toString());
                Assertions.assertEquals(10, delete.recordCount());
            }
        }
        Assertions.assertTrue(foundDelete, "Delete file should be committed");
    }

    @Test
    public void testPositionDeleteKeepsDataFileSpecAfterPartitionEvolution() throws Exception {
        TestTables.TestTable table = create(SCHEMA_A, SPEC_A, "ta_v2_evolved_pos_delete", 2);
        table.newFastAppend().appendFile(FILE_A).commit();
        table.updateSpec().addField("id").commit();

        // Planned on spec 1: the BE partitions the delete rows by spec 1, so the path carries spec 1's tuple.
        commitPositionDeleteOfFileA(table, table.spec().specId(), "data_bucket=0/id=5/", "00");

        DeleteFile committed = Iterables.getOnlyElement(
                Iterables.getOnlyElement(table.newScan().planFiles()).deletes());
        Assertions.assertEquals(FILE_A.specId(), committed.specId());
        Assertions.assertEquals(FILE_A.partition(), committed.partition());

        // Replacing a spec-1 partition must not drop the delete of the untouched spec-0 data file.
        DataFile replacement = DataFiles.builder(table.spec())
                .withPath(table.location() + "/data/data_bucket=0/id=5/new.parquet")
                .withFileSizeInBytes(10)
                .withPartitionPath("data_bucket=0/id=5")
                .withRecordCount(1)
                .build();
        table.newReplacePartitions().addFile(replacement).commit();
        FileScanTask oldFileTask = Iterables.getOnlyElement(Iterables.filter(table.newScan().planFiles(),
                task -> task.file().location().equals(FILE_A.location())));
        Assertions.assertEquals(1, oldFileTask.deletes().size());
    }

    @Test
    public void testPositionDeleteUsesPlanSpecWhenSpecEvolvesBeforeCommit() throws Exception {
        TestTables.TestTable table = create(SCHEMA_A, SPEC_A, "ta_v2_spec_evolves_before_commit", 2);
        table.newFastAppend().appendFile(FILE_A).commit();
        int planSpecId = table.spec().specId();
        // A concurrent ALTER adds a partition field after planning; the BE path still carries spec 0's tuple.
        table.updateSpec().addField("id").commit();

        commitPositionDeleteOfFileA(table, planSpecId, "data_bucket=0/", "0");

        DeleteFile committed = Iterables.getOnlyElement(
                Iterables.getOnlyElement(table.newScan().planFiles()).deletes());
        Assertions.assertEquals(FILE_A.specId(), committed.specId());
        Assertions.assertEquals(FILE_A.partition(), committed.partition());
    }

    @Test
    public void testRowDeltaDataFileUsesPlanSpecWhenSpecEvolvesBeforeCommit() throws Exception {
        TestTables.TestTable table = create(SCHEMA_A, SPEC_A, "ta_v2_update_spec_evolves_before_commit", 2);
        table.newFastAppend().appendFile(FILE_A).commit();
        int planSpecId = table.spec().specId();
        // A concurrent ALTER adds a partition field after an UPDATE was planned; the BE wrote spec 0 paths.
        table.updateSpec().addField("id").commit();

        TIcebergDataFile newDataFile = new TIcebergDataFile();
        newDataFile.setPath(table.location() + "/data/data_bucket=0/updated.parquet");
        newDataFile.setFormat("parquet");
        newDataFile.setRecord_count(1);
        newDataFile.setSplit_offsets(Lists.newArrayList(4L));
        newDataFile.setPartition_path(table.location() + "/data/data_bucket=0/");
        newDataFile.setFile_size_in_bytes(100);
        newDataFile.setPartition_null_fingerprint("0");
        newDataFile.setColumn_stats(new TIcebergColumnStats());
        commitPositionDeleteOfFileA(table, planSpecId, "data_bucket=0/", "0", newDataFile);

        FileScanTask newFileTask = Iterables.getOnlyElement(Iterables.filter(table.newScan().planFiles(),
                task -> task.file().location().equals(newDataFile.getPath())));
        Assertions.assertEquals(planSpecId, newFileTask.file().specId());
        Assertions.assertEquals(FILE_A.partition(), newFileTask.file().partition());
        FileScanTask oldFileTask = Iterables.getOnlyElement(Iterables.filter(table.newScan().planFiles(),
                task -> task.file().location().equals(FILE_A.location())));
        DeleteFile committedDelete = Iterables.getOnlyElement(oldFileTask.deletes());
        Assertions.assertEquals(FILE_A.specId(), committedDelete.specId());
        Assertions.assertEquals(FILE_A.partition(), committedDelete.partition());
    }

    @Test
    public void testPositionDeleteFailsWhenPlanSpecNoLongerExists() throws Exception {
        TestTables.TestTable table = create(SCHEMA_A, SPEC_A, "ta_v2_plan_spec_removed", 2);
        table.newFastAppend().appendFile(FILE_A).commit();
        table.updateSpec().addField("id").commit();

        StarRocksConnectorException ex = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> commitPositionDeleteOfFileA(table, 99, "data_bucket=0/", "0"));
        Assertions.assertTrue(ex.getMessage().contains("no longer exists"), ex.getMessage());
    }

    @Test
    public void testPositionDeleteAfterUpgradeToV3ExplainsStaleMetadata() throws Exception {
        // Planned against format-version-2 metadata, so the BE wrote a Parquet position delete; another
        // engine upgraded the table to v3 before the commit, and Iceberg now accepts only DVs.
        TestTables.TestTable table = create(SCHEMA_A, SPEC_A, "ta_v2_upgraded_before_commit", 2);
        table.newFastAppend().appendFile(FILE_A).commit();
        long snapshotId = table.currentSnapshot().snapshotId();
        table.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit();

        StarRocksConnectorException ex = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> commitPositionDeleteOfFileA(table, table.spec().specId(), "data_bucket=0/", "0"));
        Assertions.assertTrue(ex.getMessage().contains("iceberg_db.iceberg_table was upgraded to a newer format " +
                "version after this statement was planned"), ex.getMessage());
        Assertions.assertTrue(ex.getMessage().contains("Run REFRESH EXTERNAL TABLE " + CATALOG_NAME
                + ".iceberg_db.iceberg_table and retry the statement."), ex.getMessage());
        table.refresh();
        Assertions.assertEquals(snapshotId, table.currentSnapshot().snapshotId());
    }

    @Test
    public void testCommitFailureMessageKeepsOtherErrors() {
        Assertions.assertEquals("boom", IcebergMetadata.commitFailureMessage(
                new IllegalArgumentException("boom"), "c", "db", "t"));
        Assertions.assertEquals("boom", IcebergMetadata.commitFailureMessage(
                new RuntimeException("boom"), "c", "db", "t"));
    }

    @Test
    public void testOtherSpecLookupStopsAtFirstCompleteCacheHit() throws Exception {
        TestTables.TestTable table = create(SCHEMA_A, SPEC_A, "ta_v2_other_spec_cache_hit", 2);
        // Two spec-0 manifests; the newest one, listed first, holds FILE_A.
        table.newFastAppend().appendFile(FILE_A_1).commit();
        table.newFastAppend().appendFile(FILE_A).commit();
        table.updateSpec().addField("id").commit();
        CachingIcebergCatalog cachingCatalog = Mockito.mock(CachingIcebergCatalog.class);
        Mockito.when(cachingCatalog.findCachedDataFiles(Mockito.any(), Mockito.any()))
                .thenReturn(Map.of(FILE_A.location(), FILE_A));

        commitPositionDeleteOfFileA(cachingCatalog, table, table.spec().specId(), "data_bucket=0/id=5/", "00");

        Mockito.verify(cachingCatalog, Mockito.times(1)).findCachedDataFiles(Mockito.any(), Mockito.any());
        FileScanTask oldFileTask = Iterables.getOnlyElement(Iterables.filter(table.newScan().planFiles(),
                task -> task.file().location().equals(FILE_A.location())));
        Assertions.assertEquals(FILE_A.specId(), Iterables.getOnlyElement(oldFileTask.deletes()).specId());
    }

    @Test
    public void testPositionDeleteUsesReferencedDataFilePartitionWithinSameSpec() throws Exception {
        // Reproduces the timestamptz month-boundary mismatch (and any legacy mispartitioned file)
        // within a single partition spec: the data file lives in month 2026-02 (673), while BE
        // recomputed the delete file path into month 2026-03 (674). Commit must bind the delete
        // file to the referenced data file's own partition (673) so all engines (including Iceberg
        // 1.4.3 that indexes deletes by (spec_id, partition)) apply it.
        org.apache.iceberg.Schema tsSchema = new org.apache.iceberg.Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "visit_start_time", Types.TimestampType.withZone())
        );
        PartitionSpec monthSpec = PartitionSpec.builderFor(tsSchema).month("visit_start_time").build();
        TestTables.TestTable table = create(tsSchema, monthSpec, "ta_v2_timestamptz_pos_delete", 2);

        DataFile febDataFile = DataFiles.builder(monthSpec)
                .withPath(table.location() + "/data/visit_start_time_month=2026-02/data.parquet")
                .withFileSizeInBytes(100)
                .withPartition(IcebergPartitionData.partitionDataFromPath(
                        "visit_start_time_month=2026-02", "0", monthSpec))
                .withRecordCount(2)
                .build();
        table.newFastAppend().appendFile(febDataFile).commit();

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), table, Maps.newHashMap());
        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };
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

        String wrongMarchDir = table.location() + "/data/visit_start_time_month=2026-03/";
        TIcebergDataFile deleteFile = new TIcebergDataFile();
        deleteFile.setPath(wrongMarchDir + "delete.parquet");
        deleteFile.setFormat("parquet");
        deleteFile.setRecord_count(1);
        deleteFile.setFile_size_in_bytes(100);
        deleteFile.setPartition_path(wrongMarchDir);
        deleteFile.setPartition_null_fingerprint("0");
        deleteFile.setFile_content(TIcebergFileContent.POSITION_DELETES);
        deleteFile.setReferenced_data_file(febDataFile.location());
        deleteFile.setColumn_stats(new TIcebergColumnStats());

        TSinkCommitInfo commitInfo = new TSinkCommitInfo();
        commitInfo.setIceberg_data_file(deleteFile);
        IcebergMetadata.IcebergSinkExtra extra = new IcebergMetadata.IcebergSinkExtra();
        extra.setWriteSpecId(monthSpec.specId());
        extra.setBaseSnapshotId(table.currentSnapshot().snapshotId());

        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(commitInfo), null, extra, connectContext);
        table.refresh();

        FileScanTask task = Iterables.getOnlyElement(table.newScan().planFiles());
        DeleteFile committed = Iterables.getOnlyElement(task.deletes());
        Assertions.assertEquals(febDataFile.specId(), committed.specId());
        Assertions.assertEquals(febDataFile.partition(), committed.partition());
    }

    @Test
    public void testRowDeltaPositionDeleteUsesReferencedDataFilePartitionWhenPartitionUpdated() throws Exception {
        // Simulates an UPDATE/MERGE that moves a row from data_bucket=0 to data_bucket=2:
        // BE's row-delta sink emits the delete file with the new partition path (data_bucket=2),
        // but the committed delete file must stay in FILE_A's original partition (data_bucket=0).
        TestTables.TestTable table = create(SCHEMA_A, SPEC_A, "ta_v2_update_partition_col", 2);
        table.newFastAppend().appendFile(FILE_A).commit();

        TIcebergDataFile newDataFile = new TIcebergDataFile();
        newDataFile.setPath(table.location() + "/data/data_bucket=2/updated.parquet");
        newDataFile.setFormat("parquet");
        newDataFile.setRecord_count(1);
        newDataFile.setSplit_offsets(Lists.newArrayList(4L));
        newDataFile.setPartition_path(table.location() + "/data/data_bucket=2/");
        newDataFile.setFile_size_in_bytes(100);
        newDataFile.setPartition_null_fingerprint("0");
        newDataFile.setColumn_stats(new TIcebergColumnStats());

        commitPositionDeleteOfFileA(table, table.spec().specId(), "data_bucket=2/", "0", newDataFile);

        FileScanTask oldFileTask = Iterables.getOnlyElement(Iterables.filter(table.newScan().planFiles(),
                task -> task.file().location().equals(FILE_A.location())));
        DeleteFile committedDelete = Iterables.getOnlyElement(oldFileTask.deletes());
        Assertions.assertEquals(FILE_A.specId(), committedDelete.specId());
        Assertions.assertEquals(FILE_A.partition(), committedDelete.partition());

        FileScanTask newFileTask = Iterables.getOnlyElement(Iterables.filter(table.newScan().planFiles(),
                task -> task.file().location().equals(newDataFile.getPath())));
        Assertions.assertEquals(2, newFileTask.file().partition().get(0, Integer.class));
        Assertions.assertTrue(newFileTask.deletes().isEmpty());
    }

    private void commitPositionDeleteOfFileA(TestTables.TestTable table, int writeSpecId, String relativePartitionPath,
                                             String nullFingerprint, TIcebergDataFile... newDataFiles)
            throws Exception {
        commitPositionDeleteOfFileA(new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG), table,
                writeSpecId, relativePartitionPath, nullFingerprint, newDataFiles);
    }

    private void commitPositionDeleteOfFileA(IcebergCatalog catalog, TestTables.TestTable table, int writeSpecId,
                                             String relativePartitionPath, String nullFingerprint,
                                             TIcebergDataFile... newDataFiles) throws Exception {
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, catalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), table, Maps.newHashMap());
        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };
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

        String partitionPath = table.location() + "/data/" + relativePartitionPath;
        TIcebergDataFile deleteFile = new TIcebergDataFile();
        deleteFile.setPath(partitionPath + "delete.parquet");
        deleteFile.setFormat("parquet");
        deleteFile.setRecord_count(1);
        deleteFile.setFile_size_in_bytes(100);
        deleteFile.setPartition_path(partitionPath);
        deleteFile.setPartition_null_fingerprint(nullFingerprint);
        deleteFile.setFile_content(TIcebergFileContent.POSITION_DELETES);
        deleteFile.setReferenced_data_file(FILE_A.location());
        deleteFile.setColumn_stats(new TIcebergColumnStats());
        TSinkCommitInfo commitInfo = new TSinkCommitInfo();
        commitInfo.setIceberg_data_file(deleteFile);
        List<TSinkCommitInfo> commitInfos = Lists.newArrayList(commitInfo);
        for (TIcebergDataFile newDataFile : newDataFiles) {
            TSinkCommitInfo dataCommit = new TSinkCommitInfo();
            dataCommit.setIceberg_data_file(newDataFile);
            commitInfos.add(dataCommit);
        }
        IcebergMetadata.IcebergSinkExtra extra = new IcebergMetadata.IcebergSinkExtra();
        extra.setWriteSpecId(writeSpecId);

        metadata.finishSink("iceberg_db", "iceberg_table", commitInfos, null, extra, connectContext);
        table.refresh();
    }

    @Test
    public void testDeleteOperationWithConflictDetection() throws Exception {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        // Create a delete file
        TIcebergDataFile deleteFile = new TIcebergDataFile();
        deleteFile.setPath(mockedNativeTableA.location() + "/data/delete_file.parquet");
        deleteFile.setFormat("parquet");
        deleteFile.setRecord_count(5);
        deleteFile.setFile_size_in_bytes(512);
        deleteFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=1/");
        deleteFile.setPartition_null_fingerprint("0");
        deleteFile.setFile_content(TIcebergFileContent.POSITION_DELETES);
        deleteFile.setReferenced_data_file(FILE_A.path().toString());

        TIcebergColumnStats columnStats = new TIcebergColumnStats();
        columnStats.setColumn_sizes(Map.of(1, 1000L, 2, 2000L));
        columnStats.setValue_counts(Map.of(1, 10L, 2, 10L));
        columnStats.setNull_value_counts(Map.of(1, 0L, 2, 0L));
        columnStats.setLower_bounds(Map.of(1, ByteBuffer.wrap("min_val".getBytes()),
                2, ByteBuffer.wrap("min_val2".getBytes())));

        columnStats.setUpper_bounds(Map.of(1, ByteBuffer.wrap("max_val".getBytes()),
                2, ByteBuffer.wrap("max_val2".getBytes())));
        deleteFile.setColumn_stats(columnStats);

        TSinkCommitInfo commitInfo = new TSinkCommitInfo();
        commitInfo.setIceberg_data_file(deleteFile);

        // Create IcebergSinkExtra with conflict detection filter
        IcebergMetadata.IcebergSinkExtra extra = new IcebergMetadata.IcebergSinkExtra();
        // Set a simple conflict detection filter (id > 100)
        org.apache.iceberg.expressions.Expression filter = org.apache.iceberg.expressions.Expressions.greaterThan("id", 100);
        extra.setConflictDetectionFilter(filter);

        // Test commit with conflict detection
        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(commitInfo), null, extra);

        // Verify commit succeeded
        mockedNativeTableA.refresh();
        List<FileScanTask> fileScanTasks = Lists.newArrayList(mockedNativeTableA.newScan().planFiles());
        Assertions.assertFalse(fileScanTasks.isEmpty());
    }

    // Helpers for row-delta commit tests. A row-delta commit (UPDATE / MERGE) goes
    // through commitRowDeltaOperation when commitInfos contains BOTH a position-delete
    // file and a new data file, exercising RowDelta-specific validations.
    //
    // column_stats must be set on both files: buildPositionDeleteFile passes
    // null metrics to Iceberg's FileMetadata.Builder when column_stats is unset,
    // and Iceberg then NPEs on metrics.recordCount() during build.
    private TIcebergColumnStats emptyColumnStats() {
        TIcebergColumnStats stats = new TIcebergColumnStats();
        stats.setColumn_sizes(Map.of());
        stats.setValue_counts(Map.of());
        stats.setNull_value_counts(Map.of());
        stats.setLower_bounds(Map.of());
        stats.setUpper_bounds(Map.of());
        return stats;
    }

    private TIcebergDataFile buildRowDeltaPositionDeleteFile() {
        TIcebergDataFile deleteFile = new TIcebergDataFile();
        deleteFile.setPath(mockedNativeTableA.location() + "/data/delete_for_update.parquet");
        deleteFile.setFormat("parquet");
        deleteFile.setRecord_count(3);
        deleteFile.setFile_size_in_bytes(256);
        deleteFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=1/");
        deleteFile.setPartition_null_fingerprint("0");
        deleteFile.setFile_content(TIcebergFileContent.POSITION_DELETES);
        deleteFile.setReferenced_data_file(FILE_A.path().toString());
        deleteFile.setColumn_stats(emptyColumnStats());
        return deleteFile;
    }

    private TIcebergDataFile buildRewriteOutputDataFile() {
        TIcebergDataFile dataFile = new TIcebergDataFile();
        dataFile.setPath(mockedNativeTableA.location() + "/data/data_bucket=0/rewritten.parquet");
        dataFile.setFormat("parquet");
        dataFile.setRecord_count(2);
        dataFile.setSplit_offsets(Lists.newArrayList(4L));
        dataFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=0/");
        dataFile.setFile_size_in_bytes(512);
        dataFile.setPartition_null_fingerprint("0");
        dataFile.setColumn_stats(emptyColumnStats());
        return dataFile;
    }

    private TIcebergDataFile buildRowDeltaDataFile() {
        TIcebergDataFile dataFile = new TIcebergDataFile();
        dataFile.setPath(mockedNativeTableA.location() + "/data/data_bucket=0/new_after_update.parquet");
        dataFile.setFormat("parquet");
        dataFile.setRecord_count(3);
        dataFile.setSplit_offsets(Lists.newArrayList(4L));
        dataFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=0/");
        dataFile.setFile_size_in_bytes(512);
        dataFile.setPartition_null_fingerprint("0");
        dataFile.setColumn_stats(emptyColumnStats());
        return dataFile;
    }

    @Test
    public void testCommitRowDeltaOperationWithBaseSnapshotAndConflictFilter() throws Exception {
        // Establish a baseline snapshot so RowDelta has something to validate against.
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        long baseSnapshotId = mockedNativeTableA.currentSnapshot().snapshotId();

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TSinkCommitInfo deleteCommit = new TSinkCommitInfo();
        deleteCommit.setIceberg_data_file(buildRowDeltaPositionDeleteFile());
        TSinkCommitInfo dataCommit = new TSinkCommitInfo();
        dataCommit.setIceberg_data_file(buildRowDeltaDataFile());

        // Explicit baseSnapshotId frozen at plan time + conflict detection filter:
        // exercises the IcebergSinkExtra.baseSnapshotId branch and the
        // conflictDetectionFilter set-up in commitRowDeltaOperation.
        IcebergMetadata.IcebergSinkExtra extra = new IcebergMetadata.IcebergSinkExtra();
        extra.setBaseSnapshotId(baseSnapshotId);
        extra.setConflictDetectionFilter(org.apache.iceberg.expressions.Expressions.greaterThan("id", 100));

        metadata.finishSink("iceberg_db", "iceberg_table",
                Lists.newArrayList(deleteCommit, dataCommit), null, extra);

        mockedNativeTableA.refresh();
        Snapshot newSnapshot = mockedNativeTableA.currentSnapshot();
        Assertions.assertNotNull(newSnapshot, "row-delta commit must produce a snapshot");
        Assertions.assertNotEquals(baseSnapshotId, newSnapshot.snapshotId(),
                "row-delta commit must advance the snapshot id past the plan-time base");
    }

    @Test
    public void testCommitRewriteDetectsDeleteLandedAfterPlanTime() throws Exception {
        // S0 - the snapshot the rewrite planned against and read FILE_A from.
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        long planTimeSnapshotId = mockedNativeTableA.currentSnapshot().snapshotId();

        // S1 - a concurrent UPDATE/DELETE lands a position delete over FILE_A after the
        // rewrite planned but before it commits. Replacing FILE_A now would strand that
        // delete on a path no longer in the table and resurrect the row it removed.
        mockedNativeTableA.newRowDelta().addDeletes(FILE_A_DELETES).commit();

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TSinkCommitInfo rewriteCommit = new TSinkCommitInfo();
        rewriteCommit.setIs_rewrite(true);
        rewriteCommit.setIceberg_data_file(buildRewriteOutputDataFile());

        IcebergMetadata.IcebergSinkExtra extra = new IcebergMetadata.IcebergSinkExtra();
        extra.addScannedDataFiles(Sets.newHashSet(FILE_A));
        extra.setBaseSnapshotId(planTimeSnapshotId);

        // Scoping validateFromSnapshot to the commit-time snapshot instead of the plan-time
        // base makes the validation window empty, so this conflict commits silently and
        // corrupts the table (StarRocksTest#11450 duplicates a row, #11396 resurrects one).
        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.finishSink("iceberg_db", "iceberg_table",
                        Lists.newArrayList(rewriteCommit), null, extra),
                "rewrite must not commit over a delete that landed after it planned");
        Assertions.assertTrue(e.getMessage().contains("found new delete for replaced data file"),
                "expected Iceberg's replaced-data-file conflict error, got: " + e.getMessage());
    }

    @Test
    public void testCommitRewriteFallsBackToCurrentSnapshotWhenBaseMissing() throws Exception {
        // A rewrite whose sink extra carries no plan-time snapshot -- e.g. a plan that
        // produced no IcebergScanNode to freeze one from. The commit must still scope
        // validateFromSnapshot (falling back to the current snapshot) rather than skip it
        // or fail, so an ordinary rewrite with nothing to conflict against still commits.
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        long snapshotBeforeRewrite = mockedNativeTableA.currentSnapshot().snapshotId();

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TSinkCommitInfo rewriteCommit = new TSinkCommitInfo();
        rewriteCommit.setIs_rewrite(true);
        rewriteCommit.setIceberg_data_file(buildRewriteOutputDataFile());

        IcebergMetadata.IcebergSinkExtra extra = new IcebergMetadata.IcebergSinkExtra();
        extra.addScannedDataFiles(Sets.newHashSet(FILE_A));
        // deliberately no setBaseSnapshotId(...)

        metadata.finishSink("iceberg_db", "iceberg_table",
                Lists.newArrayList(rewriteCommit), null, extra);

        mockedNativeTableA.refresh();
        Snapshot newSnapshot = mockedNativeTableA.currentSnapshot();
        Assertions.assertNotNull(newSnapshot, "rewrite commit must produce a snapshot");
        Assertions.assertNotEquals(snapshotBeforeRewrite, newSnapshot.snapshotId(),
                "rewrite commit must advance the snapshot id past the pre-rewrite state");
    }

    @Test
    public void testCommitRewriteWithoutOutputRemovesScannedFiles() throws Exception {
        // Every row of FILE_A is deleted, so the rewrite writes no data file at all. It must still
        // commit to remove FILE_A instead of taking the empty-commit shortcut.
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        long snapshotBeforeRewrite = mockedNativeTableA.currentSnapshot().snapshotId();

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        // A non-rewrite statement with scanned files (a DELETE that wrote nothing) still skips the commit.
        IcebergMetadata.IcebergSinkExtra deleteExtra = new IcebergMetadata.IcebergSinkExtra();
        deleteExtra.addScannedDataFiles(Sets.newHashSet(FILE_A));
        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(), null, deleteExtra);
        mockedNativeTableA.refresh();
        Assertions.assertEquals(snapshotBeforeRewrite, mockedNativeTableA.currentSnapshot().snapshotId(),
                "an empty non-rewrite commit must not create a snapshot");

        IcebergMetadata.IcebergSinkExtra extra = new IcebergMetadata.IcebergSinkExtra();
        extra.setRewrite(true);
        extra.addScannedDataFiles(Sets.newHashSet(FILE_A));
        extra.setBaseSnapshotId(snapshotBeforeRewrite);
        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(), null, extra);

        mockedNativeTableA.refresh();
        Snapshot newSnapshot = mockedNativeTableA.currentSnapshot();
        Assertions.assertNotEquals(snapshotBeforeRewrite, newSnapshot.snapshotId(),
                "a rewrite that writes nothing must still commit");
        Assertions.assertEquals(DataOperations.REPLACE, newSnapshot.operation());
        try (CloseableIterable<FileScanTask> tasks = mockedNativeTableA.newScan().planFiles()) {
            Assertions.assertFalse(tasks.iterator().hasNext(), "the scanned data file must be removed");
        }
    }

    private long mergeCounterValue(String name, String labelKey, String labelValue) {
        for (Metric<?> metric : MetricRepo.getMetricsByName(name)) {
            if (!(metric instanceof LongCounterMetric)) {
                continue;
            }
            boolean matched = labelKey == null;
            for (MetricLabel label : metric.getLabels()) {
                if (labelKey != null && labelKey.equals(label.getKey()) && labelValue.equals(label.getValue())) {
                    matched = true;
                    break;
                }
            }
            if (matched) {
                return ((LongCounterMetric) metric).getValue();
            }
        }
        return 0L;
    }

    @Test
    public void testCommitRowDeltaOperationMergeMetrics() throws Exception {
        // A MERGE row-delta commit takes the isMerge branch of finishSink, which reports the
        // iceberg_merge_* metrics from the resulting snapshot summary. Confirm the merge_rows
        // counter is split by file_type: added-position-deletes -> position_delete (the delete
        // file's 3 records) and added-records -> data (the data file's 3 records).
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        long baseSnapshotId = mockedNativeTableA.currentSnapshot().snapshotId();

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        long posDeleteRowsBefore = mergeCounterValue("iceberg_merge_rows", "file_type", "position_delete");
        long dataRowsBefore = mergeCounterValue("iceberg_merge_rows", "file_type", "data");
        long totalBefore = mergeCounterValue("iceberg_merge_total", "status", "success");

        TSinkCommitInfo deleteCommit = new TSinkCommitInfo();
        deleteCommit.setIceberg_data_file(buildRowDeltaPositionDeleteFile());
        TSinkCommitInfo dataCommit = new TSinkCommitInfo();
        dataCommit.setIceberg_data_file(buildRowDeltaDataFile());

        IcebergMetadata.IcebergSinkExtra extra = new IcebergMetadata.IcebergSinkExtra();
        extra.setBaseSnapshotId(baseSnapshotId);
        extra.setOperationType(IcebergMetadata.IcebergSinkExtra.OperationType.MERGE);

        metadata.finishSink("iceberg_db", "iceberg_table",
                Lists.newArrayList(deleteCommit, dataCommit), null, extra);

        mockedNativeTableA.refresh();
        Snapshot newSnapshot = mockedNativeTableA.currentSnapshot();
        Assertions.assertNotNull(newSnapshot, "MERGE row-delta commit must produce a snapshot");
        Assertions.assertNotEquals(baseSnapshotId, newSnapshot.snapshotId(),
                "MERGE row-delta commit must advance the snapshot id");

        // position_delete rows come from added-position-deletes (3), data rows from added-records (3).
        Assertions.assertEquals(posDeleteRowsBefore + 3,
                mergeCounterValue("iceberg_merge_rows", "file_type", "position_delete"),
                "iceberg_merge_rows{file_type=position_delete} must count the added position deletes");
        Assertions.assertEquals(dataRowsBefore + 3,
                mergeCounterValue("iceberg_merge_rows", "file_type", "data"),
                "iceberg_merge_rows{file_type=data} must count the added data records");
        Assertions.assertEquals(totalBefore + 1,
                mergeCounterValue("iceberg_merge_total", "status", "success"),
                "iceberg_merge_total{status=success} must increment after a successful MERGE commit");
        Assertions.assertTrue(mergeCounterValue("iceberg_merge_files", "file_type", "position_delete") >= 1,
                "iceberg_merge_files{file_type=position_delete} must count the committed delete file");
        Assertions.assertTrue(mergeCounterValue("iceberg_merge_files", "file_type", "data") >= 1,
                "iceberg_merge_files{file_type=data} must count the committed data file");
    }

    @Test
    public void testCommitTargetlessMergeToBranch() throws Exception {
        // An insert-only MERGE whose target scan is optimized away has no plan-time base snapshot. On a branch the
        // commit must validate from the branch head, not from main, which moved past the branch.
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        long branchHead = mockedNativeTableA.currentSnapshot().snapshotId();
        mockedNativeTableA.manageSnapshots().createBranch("b1", branchHead).commit();
        mockedNativeTableA.newFastAppend().appendFile(FILE_B_1).commit();
        long mainHead = mockedNativeTableA.currentSnapshot().snapshotId();

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());
        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TSinkCommitInfo dataCommit = new TSinkCommitInfo();
        dataCommit.setIceberg_data_file(buildRowDeltaDataFile());
        IcebergMetadata.IcebergSinkExtra extra = new IcebergMetadata.IcebergSinkExtra();
        extra.setOperationType(IcebergMetadata.IcebergSinkExtra.OperationType.MERGE);

        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(dataCommit), "b1", extra);

        mockedNativeTableA.refresh();
        Assertions.assertEquals(mainHead, mockedNativeTableA.currentSnapshot().snapshotId(), "main must not move");
        Snapshot newBranchHead = mockedNativeTableA.snapshot("b1");
        Assertions.assertNotEquals(branchHead, newBranchHead.snapshotId(), "the MERGE must commit to the branch");
        Assertions.assertEquals(branchHead, newBranchHead.parentId());
    }

    @Test
    public void testCommitRowDeltaOperationSerializableIsolation() throws Exception {
        // SERIALIZABLE turns on validateNoConflictingDataFiles in addition to the
        // unconditional validateNoConflictingDeleteFiles. Cover both checks here.
        mockedNativeTableA.updateProperties()
                .set(org.apache.iceberg.TableProperties.UPDATE_ISOLATION_LEVEL, "serializable")
                .commit();
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TSinkCommitInfo deleteCommit = new TSinkCommitInfo();
        deleteCommit.setIceberg_data_file(buildRowDeltaPositionDeleteFile());
        TSinkCommitInfo dataCommit = new TSinkCommitInfo();
        dataCommit.setIceberg_data_file(buildRowDeltaDataFile());

        IcebergMetadata.IcebergSinkExtra extra = new IcebergMetadata.IcebergSinkExtra();
        extra.setBaseSnapshotId(mockedNativeTableA.currentSnapshot().snapshotId());

        metadata.finishSink("iceberg_db", "iceberg_table",
                Lists.newArrayList(deleteCommit, dataCommit), null, extra);

        mockedNativeTableA.refresh();
        Assertions.assertNotNull(mockedNativeTableA.currentSnapshot(),
                "serializable-isolation row-delta commit must still produce a snapshot");
    }

    @Test
    public void testCommitRowDeltaOperationFallsBackToCurrentSnapshotWhenExtraMissing() throws Exception {
        // When IcebergSinkExtra (or its baseSnapshotId) is not provided, the commit
        // path falls back to nativeTbl.currentSnapshot() to scope validateFromSnapshot.
        // This branch covers the null-extra / null-baseSnapshotId fallback.
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        long baseSnapshotId = mockedNativeTableA.currentSnapshot().snapshotId();

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        new Expectations(metadata) {
            {
                metadata.getTable((ConnectContext) any, anyString, anyString);
                result = icebergTable;
                minTimes = 0;
            }
        };

        TSinkCommitInfo deleteCommit = new TSinkCommitInfo();
        deleteCommit.setIceberg_data_file(buildRowDeltaPositionDeleteFile());
        TSinkCommitInfo dataCommit = new TSinkCommitInfo();
        dataCommit.setIceberg_data_file(buildRowDeltaDataFile());

        // No extra → commitRowDeltaOperation must derive baseSnapshotId from currentSnapshot().
        metadata.finishSink("iceberg_db", "iceberg_table",
                Lists.newArrayList(deleteCommit, dataCommit), null, null);

        mockedNativeTableA.refresh();
        Snapshot newSnapshot = mockedNativeTableA.currentSnapshot();
        Assertions.assertNotNull(newSnapshot, "row-delta commit must produce a snapshot");
        Assertions.assertNotEquals(baseSnapshotId, newSnapshot.snapshotId(),
                "row-delta commit must advance past the implicit base snapshot");
    }

    @Test
    public void testConcurrentFinishSinkWithCommitQueue() throws Exception {
        // Test that concurrent commits to the same table are serialized by the commit queue
        // This test verifies that the commit queue integration in IcebergMetadata is working correctly

        // Create a commit queue manager for testing
        IcebergCommitQueueManager.Config config = new IcebergCommitQueueManager.Config(true, 30, 100);
        IcebergCommitQueueManager manager = new IcebergCommitQueueManager(config);

        try {
            IcebergHiveCatalog icebergHiveCatalog =
                    new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
            // Use 9-argument constructor to pass the commit queue manager
            IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                    Executors.newSingleThreadExecutor(), null,
                    new ConnectorProperties(ConnectorType.ICEBERG), new IcebergProcedureRegistry(), manager);
            IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                    "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

            new Expectations(metadata) {
                {
                    metadata.getTable((ConnectContext) any, anyString, anyString);
                    result = icebergTable;
                    minTimes = 0;
                }
            };

            // Prepare test data - append file to table
            mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
            mockedNativeTableA.refresh();

            int numThreads = 5;
            CountDownLatch startLatch = new CountDownLatch(1);
            CountDownLatch endLatch = new CountDownLatch(numThreads);
            AtomicInteger successCount = new AtomicInteger(0);
            List<Exception> exceptions = new ArrayList<>();

            ExecutorService executor = Executors.newFixedThreadPool(numThreads);

            // Submit multiple concurrent commits to the same table
            for (int i = 0; i < numThreads; i++) {
                final int threadId = i;
                executor.submit(() -> {
                    try {
                        startLatch.await();

                        // Create commit info for this thread
                        TIcebergDataFile dataFile = new TIcebergDataFile();
                        dataFile.setPath(FILE_A.path().toString() + "_thread_" + threadId);
                        dataFile.setFormat("parquet");
                        dataFile.setRecord_count(10);
                        dataFile.setFile_size_in_bytes(1024);
                        dataFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=0/");

                        TSinkCommitInfo commitInfo = new TSinkCommitInfo();
                        commitInfo.setIceberg_data_file(dataFile);

                        // This should be serialized by the commit queue
                        metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(commitInfo), null);

                        successCount.incrementAndGet();
                    } catch (Exception e) {
                        exceptions.add(e);
                    } finally {
                        endLatch.countDown();
                    }
                });
            }

            // Start all threads
            startLatch.countDown();

            // Wait for all commits to complete
            assertTrue(endLatch.await(60, TimeUnit.SECONDS),
                    "All commits should complete within timeout");
            executor.shutdown();

            // Verify all commits succeeded
            assertEquals(numThreads, successCount.get(),
                    "All commits should succeed when using commit queue");
            assertTrue(exceptions.isEmpty(),
                    "There should be no exceptions: " + exceptions);

            // Verify that the commit queue manager was used
            assertEquals(1, manager.getActiveTableCount(),
                    "Commit queue should have one active table");

        } finally {
            manager.shutdownAll();
        }
    }

    @Test
    public void testFinishSinkWithCommitQueueDisabled() throws Exception {
        // Test that commits work when commit queue is disabled

        // Save original config values
        boolean originalEnableQueue = Config.enable_iceberg_commit_queue;

        try {
            // Disable commit queue
            Config.enable_iceberg_commit_queue = false;

            IcebergHiveCatalog icebergHiveCatalog =
                    new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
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

            // Prepare test data
            mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();

            // Create commit info
            TIcebergDataFile dataFile = new TIcebergDataFile();
            dataFile.setPath(FILE_A.path().toString());
            dataFile.setFormat("parquet");
            dataFile.setRecord_count(10);
            dataFile.setFile_size_in_bytes(1024);
            dataFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=0/");

            TSinkCommitInfo commitInfo = new TSinkCommitInfo();
            commitInfo.setIceberg_data_file(dataFile);

            // Mock NodeMgr and Frontend for commit audit info
            new MockUp<NodeMgr>() {
                @Mock
                public Frontend getMySelf() {
                    Frontend frontend = new Frontend(FrontendNodeType.LEADER, "test-fe", "127.0.0.1", 9010);
                    return frontend;
                }
            };

            new MockUp<Frontend>() {
                @Mock
                public String getFeVersion() {
                    return "test-version";
                }
            };

            // Commit should succeed even when queue is disabled
            metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(commitInfo), null);

            // Verify commit succeeded
            mockedNativeTableA.refresh();
            List<FileScanTask> fileScanTasks = Lists.newArrayList(mockedNativeTableA.newScan().planFiles());
            Assertions.assertFalse(fileScanTasks.isEmpty());

        } finally {
            // Restore original config values
            Config.enable_iceberg_commit_queue = originalEnableQueue;
        }
    }

    @Test
    public void testFinishSinkNormalizesCaseForHiveCatalogCommitQueue() throws Exception {
        IcebergCommitQueueManager.Config config = new IcebergCommitQueueManager.Config(true, 30, 100);
        IcebergCommitQueueManager manager = new IcebergCommitQueueManager(config);
        try {
            IcebergHiveCatalog icebergHiveCatalog =
                    new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
            IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                    Executors.newSingleThreadExecutor(), null,
                    new ConnectorProperties(ConnectorType.ICEBERG), new IcebergProcedureRegistry(), manager);
            IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                    "iceberg_table", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

            new Expectations(metadata) {
                {
                    metadata.getTable((ConnectContext) any, anyString, anyString);
                    result = icebergTable;
                    minTimes = 0;
                }
            };

            // Prepare test data
            mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();

            TIcebergDataFile dataFile = new TIcebergDataFile();
            dataFile.setPath(FILE_A.path().toString());
            dataFile.setFormat("parquet");
            dataFile.setRecord_count(10);
            dataFile.setFile_size_in_bytes(1024);
            dataFile.setPartition_path(mockedNativeTableA.location() + "/data/data_bucket=0/");

            TSinkCommitInfo commitInfo = new TSinkCommitInfo();
            commitInfo.setIceberg_data_file(dataFile);

            metadata.finishSink("Iceberg_DB", "Iceberg_Table", Lists.newArrayList(commitInfo), null);
            metadata.finishSink("ICEBERG_DB", "ICEBERG_TABLE", Lists.newArrayList(commitInfo), null);

            assertEquals(1, manager.getActiveTableCount(),
                    "Commit queue key should be normalized for Hive catalog");
        } finally {
            manager.shutdownAll();
        }
    }

    @Test
    public void testFinishSinkDirectExecutionWrapsCheckedException() throws Exception {
        IcebergCommitQueueManager disabledManager = new IcebergCommitQueueManager(
                new IcebergCommitQueueManager.Config(false, 120, 10));
        IcebergHiveCatalog icebergHiveCatalog =
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(
                CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(),
                DEFAULT_CATALOG_PROPERTIES, new ConnectorProperties(ConnectorType.ICEBERG),
                new IcebergProcedureRegistry(), disabledManager) {
            @Override
            public Table getTable(ConnectContext context, String dbName, String tblName) {
                throw new StarRocksConnectorException("checked failure");
            }
        };

        // Provide a non-empty commit list so finishSink does not short-circuit on the
        // empty-commit path (see testFinishSinkSkipsEmptyCommit) and actually reaches getTable().
        TSinkCommitInfo dummyCommit = new TSinkCommitInfo();
        dummyCommit.setIceberg_data_file(new TIcebergDataFile());
        RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                () -> metadata.finishSink("iceberg_db", "iceberg_table", Lists.newArrayList(dummyCommit), null));
        Assertions.assertTrue(exception.getMessage().contains("checked failure"));
    }

    @Test
    public void testCanDeleteUsingMetadataWithPartitionLevelDelete() {
        // Test partition-level delete detection for identity partition spec
        // When delete expression matches entire partition, canDeleteUsingMetadata should return true
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).appendFile(FILE_B_2).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        // Create predicate: k2 = 2 (which matches entire partition k2=2)
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, INT, "k2", true), ConstantOperator.createInt(2));

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        // For identity partition, this should return true since k2 is partition column
        boolean canUseMetadataDelete = metadata.canDeleteUsingMetadata(icebergTable, predicate);
        Assertions.assertTrue(canUseMetadataDelete,
                "Partition-level delete should be eligible for metadata delete");
    }

    @Test
    public void testCanDeleteUsingMetadataWithPartialMatch() {
        // Test when delete expression does not match entire partition or file
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_3).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        // Create predicate: k1 = 1 (which only matches some rows, not entire file)
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(0, INT, "k1", true), ConstantOperator.createInt(1));

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        // This should return false since expression doesn't match entire file
        boolean canUseMetadataDelete = metadata.canDeleteUsingMetadata(icebergTable, predicate);
        Assertions.assertFalse(canUseMetadataDelete,
                "Partial row match should not be eligible for metadata delete");
    }

    @Test
    public void testCanDeleteUsingMetadataClosesTaskIteratorOnEarlyReturn() {
        // Some scans (e.g. REST server-side planning) only stop their planning workers when the task iterator is
        // closed, not the iterable. The early "return false" must close the iterator as well.
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_3).commit();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(0, INT, "k1", true), ConstantOperator.createInt(1));
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        AtomicBoolean iteratorOpened = new AtomicBoolean(false);
        AtomicBoolean iteratorClosed = new AtomicBoolean(false);
        new MockUp<DataTableScan>() {
            @Mock
            public CloseableIterable<FileScanTask> doPlanFiles(Invocation inv) {
                CloseableIterable<FileScanTask> real = inv.proceed();
                return new CloseableIterable<FileScanTask>() {
                    @Override
                    public CloseableIterator<FileScanTask> iterator() {
                        iteratorOpened.set(true);
                        CloseableIterator<FileScanTask> it = real.iterator();
                        return new CloseableIterator<FileScanTask>() {
                            @Override
                            public boolean hasNext() {
                                return it.hasNext();
                            }

                            @Override
                            public FileScanTask next() {
                                return it.next();
                            }

                            @Override
                            public void close() throws IOException {
                                iteratorClosed.set(true);
                                it.close();
                            }
                        };
                    }

                    @Override
                    public void close() throws IOException {
                        real.close();
                    }
                };
            }
        };

        Assertions.assertFalse(metadata.canDeleteUsingMetadata(icebergTable, predicate));
        Assertions.assertTrue(iteratorOpened.get(), "planFiles should have been iterated");
        Assertions.assertTrue(iteratorClosed.get(), "task iterator must be closed on early return");
    }

    @Test
    public void testCanDeleteUsingMetadataWithAlwaysTrue() {
        // Test delete all rows (no predicate)
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).appendFile(FILE_B_2).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        // Create predicate: null represents delete all (alwaysTrue)
        ScalarOperator predicate = null;

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        // Delete all should be eligible for metadata delete
        boolean canUseMetadataDelete = metadata.canDeleteUsingMetadata(icebergTable, predicate);
        Assertions.assertTrue(canUseMetadataDelete,
                "Delete all should be eligible for metadata delete");
    }

    @Test
    public void testExecuteMetadataDelete() throws Exception {
        // Test metadata delete execution
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).appendFile(FILE_B_2).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        // Create predicate: k2 = 2 (delete entire partition)
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, INT, "k2", true), ConstantOperator.createInt(2));

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        new MockUp<NodeMgr>() {
            @Mock
            public Frontend getMySelf() {
                Frontend frontend = new Frontend(FrontendNodeType.LEADER, "test-fe", "127.0.0.1", 9010);
                return frontend;
            }
        };

        new MockUp<Frontend>() {
            @Mock
            public String getFeVersion() {
                return "test-version";
            }
        };

        // Execute metadata delete
        metadata.executeMetadataDelete(icebergTable, predicate, connectContext);

        // Verify the delete was committed
        mockedNativeTableB.refresh();
        List<FileScanTask> fileScanTasks = Lists.newArrayList(mockedNativeTableB.newScan().planFiles());

        // After deleting partition k2=2, only files with k2=3 should remain
        Assertions.assertEquals(1, fileScanTasks.size(), "Only one file should remain after partition delete");
        Assertions.assertEquals("PartitionData{k2=3}", fileScanTasks.get(0).file().partition().toString(),
                "Remaining file should be from partition k2=3");
    }

    @Test
    public void testExecuteMetadataDeleteDeletesAll() throws Exception {
        // Test metadata delete that removes all data
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).appendFile(FILE_B_2).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        // Create predicate: null represents delete all (alwaysTrue)
        ScalarOperator predicate = null;

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        // Mock NodeMgr.getMySelf() to return a valid Frontend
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

        // Execute metadata delete
        metadata.executeMetadataDelete(icebergTable, predicate, connectContext);

        // Verify all data was deleted
        mockedNativeTableB.refresh();
        List<FileScanTask> fileScanTasks = Lists.newArrayList(mockedNativeTableB.newScan().planFiles());

        Assertions.assertEquals(0, fileScanTasks.size(), "All files should be deleted");
    }

    @Test
    public void testCanDeleteUsingMetadataStringDatePartitionCast() throws Exception {
        // A STRING date partition column compared with a temporal value coerces to CAST(k2 AS DATETIME) = <ts>.
        // The whole predicate is on the identity partition column, so metadata (whole-file) delete is eligible;
        // the specific matching partitions are resolved StarRocks-side at execution time.
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        TestTables.TestTable table = create(SCHEMA_J, spec, "tbDeleteStrPartCanDelete", 1);
        table.newFastAppend().appendFile(DataFiles.builder(spec)
                .withPath("/path/to/del-0614.parquet").withFileSizeInBytes(20)
                .withPartitionPath("k2=2020-06-14").withRecordCount(3).build()).commit();
        table.refresh();
        List<Column> columns = Lists.newArrayList(
                new Column("id", INT), new Column("k1", INT), new Column("k2", VARCHAR));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, table, Maps.newHashMap());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        Assertions.assertTrue(metadata.canDeleteUsingMetadata(icebergTable, k2EqDate(2020, 6, 14)),
                "cast-on-string-partition predicate is partition level -> metadata delete eligible");
    }

    @Test
    public void testCanDeleteUsingMetadataStringDatePartitionCastMixedIneligible() throws Exception {
        // A residual (cast on the partition column) combined with a non-partition pushable conjunct must NOT be
        // eligible for metadata delete: a file could contain both matching and non-matching rows.
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        TestTables.TestTable table = create(SCHEMA_J, spec, "tbDeleteStrPartMixed", 1);
        table.newFastAppend().appendFile(DataFiles.builder(spec)
                .withPath("/path/to/del-mix-0614.parquet").withFileSizeInBytes(20)
                .withPartitionPath("k2=2020-06-14").withRecordCount(3).build()).commit();
        table.refresh();
        List<Column> columns = Lists.newArrayList(
                new Column("id", INT), new Column("k1", INT), new Column("k2", VARCHAR));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, table, Maps.newHashMap());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        // residual + a data-column (non-partition) conjunct: the pushable part is not partition level, so a file
        // could hold both matching and non-matching rows -> not metadata-delete eligible -> row-level fallback.
        ScalarOperator dataColConj = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(2, INT, "k1", true), ConstantOperator.createInt(1));
        Assertions.assertFalse(metadata.canDeleteUsingMetadata(icebergTable,
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, k2EqDate(2020, 6, 14), dataColConj)),
                "residual + non-partition data-column conjunct must not be metadata-delete eligible");
    }

    @Test
    public void testExecuteMetadataDeleteStringDatePartitionCast() throws Exception {
        // Regression: previously CAST(k2 AS DATETIME) = <ts> was pushed to Iceberg as a string-domain filter
        // (k2 = '2020-06-14 00:00:00'), which never matched the 'yyyy-MM-dd' partition value, so the delete was a
        // silent no-op. Now the matching partition file is deleted and the non-matching one is kept.
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        TestTables.TestTable table = create(SCHEMA_J, spec, "tbDeleteStrPartExec", 1);
        table.newFastAppend()
                .appendFile(DataFiles.builder(spec).withPath("/path/to/del-0614.parquet").withFileSizeInBytes(20)
                        .withPartitionPath("k2=2020-06-14").withRecordCount(3).build())
                .appendFile(DataFiles.builder(spec).withPath("/path/to/del-0615.parquet").withFileSizeInBytes(20)
                        .withPartitionPath("k2=2020-06-15").withRecordCount(4).build())
                .commit();
        table.refresh();
        List<Column> columns = Lists.newArrayList(
                new Column("id", INT), new Column("k1", INT), new Column("k2", VARCHAR));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, table, Maps.newHashMap());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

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

        metadata.executeMetadataDelete(icebergTable, k2EqDate(2020, 6, 14), connectContext);

        table.refresh();
        List<FileScanTask> fileScanTasks = Lists.newArrayList(table.newScan().planFiles());
        Assertions.assertEquals(1, fileScanTasks.size(), "only the 2020-06-14 partition file should be deleted");
        Assertions.assertEquals("PartitionData{k2=2020-06-15}", fileScanTasks.get(0).file().partition().toString(),
                "the non-matching 2020-06-15 partition must remain");
    }

    @Test
    public void testExecuteMetadataDeleteStringDatePartitionCastDisjunction() throws Exception {
        // An OR of casts was never decided for a partition, so the delete reported success and deleted nothing.
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        TestTables.TestTable table = create(SCHEMA_J, spec, "tbDeleteStrPartOr", 1);
        AppendFiles append = table.newFastAppend();
        for (String day : List.of("2020-06-14", "2020-06-15", "2020-06-16")) {
            append.appendFile(DataFiles.builder(spec).withPath("/path/to/or-" + day + ".parquet").withFileSizeInBytes(20)
                    .withPartitionPath("k2=" + day).withRecordCount(3).build());
        }
        append.commit();
        table.refresh();
        List<Column> columns = Lists.newArrayList(
                new Column("id", INT), new Column("k1", INT), new Column("k2", VARCHAR));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, table, Maps.newHashMap());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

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

        ScalarOperator predicate = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                k2EqDate(2020, 6, 14), k2EqDate(2020, 6, 15));
        Assertions.assertTrue(metadata.canDeleteUsingMetadata(icebergTable, predicate));
        metadata.executeMetadataDelete(icebergTable, predicate, connectContext);

        table.refresh();
        List<FileScanTask> fileScanTasks = Lists.newArrayList(table.newScan().planFiles());
        Assertions.assertEquals(1, fileScanTasks.size());
        Assertions.assertEquals("PartitionData{k2=2020-06-16}", fileScanTasks.get(0).file().partition().toString());
    }

    @Test
    public void testExecuteMetadataDeleteStringDatePartitionCastStaleHandle() throws Exception {
        // The FE serves the native table from a cross-query cache, so executeMetadataDelete can run against a
        // handle that lags behind the real table. The cast-on-string-partition branch enumerates the files to
        // delete (and decides whether to commit at all) from that handle, so it must refresh first: otherwise a
        // file appended by an external writer after the handle was cached is silently left behind while the
        // DELETE reports success.
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        TestTables.TestTable cachedHandle = create(SCHEMA_J, spec, "tbDeleteStrPartStale", 1);
        cachedHandle.newFastAppend()
                .appendFile(DataFiles.builder(spec).withPath("/path/to/stale-0608.parquet").withFileSizeInBytes(20)
                        .withPartitionPath("k2=2020-06-08").withRecordCount(3).build())
                .commit();
        cachedHandle.refresh();

        // An external writer appends the partition the DELETE targets; the cached handle does not see it.
        TestTables.TestTable writerHandle = TestTables.load(tableDir, "tbDeleteStrPartStale");
        writerHandle.newFastAppend()
                .appendFile(DataFiles.builder(spec).withPath("/path/to/stale-0614.parquet").withFileSizeInBytes(20)
                        .withPartitionPath("k2=2020-06-14").withRecordCount(4).build())
                .commit();

        List<Column> columns = Lists.newArrayList(
                new Column("id", INT), new Column("k1", INT), new Column("k2", VARCHAR));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, cachedHandle, Maps.newHashMap());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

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

        metadata.executeMetadataDelete(icebergTable, k2EqDate(2020, 6, 14), connectContext);

        writerHandle.refresh();
        List<FileScanTask> fileScanTasks = Lists.newArrayList(writerHandle.newScan().planFiles());
        Assertions.assertEquals(1, fileScanTasks.size(),
                "the externally appended 2020-06-14 file must be deleted despite the stale cached handle");
        Assertions.assertEquals("PartitionData{k2=2020-06-08}", fileScanTasks.get(0).file().partition().toString(),
                "only the pre-existing 2020-06-08 partition must remain");
    }

    @Test
    public void testExecuteMetadataDeleteStringDatePartitionCastRefreshFailure() {
        // If the pre-scan refresh in the residual branch fails (e.g. remote metadata unavailable), the delete
        // must surface a StarRocksConnectorException carrying table context, consistent with the other failure
        // paths in executeMetadataDelete, rather than propagating a raw Iceberg exception.
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA_J).identity("k2").build();
        TestTables.TestTable table = create(SCHEMA_J, spec, "tbDeleteStrPartRefreshFail", 1);
        table.newFastAppend()
                .appendFile(DataFiles.builder(spec).withPath("/path/to/rf-0614.parquet").withFileSizeInBytes(20)
                        .withPartitionPath("k2=2020-06-14").withRecordCount(3).build())
                .commit();

        List<Column> columns = Lists.newArrayList(
                new Column("id", INT), new Column("k1", INT), new Column("k2", VARCHAR));
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", columns, table, Maps.newHashMap());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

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
        // Make the residual branch's pre-scan refresh fail.
        new MockUp<BaseTable>() {
            @Mock
            public void refresh() {
                throw new RuntimeException("mock metastore unavailable");
            }
        };

        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metadata.executeMetadataDelete(icebergTable, k2EqDate(2020, 6, 14), connectContext));
        Assertions.assertTrue(e.getMessage().contains("Failed to refresh Iceberg table"),
                "unexpected message: " + e.getMessage());
    }

    @Test
    public void testMetadataDeleteNodeExplainString() {
        // Test that IcebergMetadataDeleteNode generates correct EXPLAIN output
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).appendFile(FILE_B_2).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME,
                "resource_name", "iceberg_db", "iceberg_table", "",
                Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        // Create predicate: k2 = 2
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, INT, "k2", true), ConstantOperator.createInt(2));

        // Create the metadata delete node
        IcebergMetadataDeleteNode node = new IcebergMetadataDeleteNode(
                new PlanNodeId(0), icebergTable, predicate);

        // Verify EXPLAIN output contains expected information
        String explainString = node.getExplainString();
        Assertions.assertTrue(explainString.contains("ICEBERG METADATA DELETE"),
                "EXPLAIN should contain 'ICEBERG METADATA DELETE'");
        Assertions.assertTrue(explainString.contains("catalog: " + CATALOG_NAME),
                "EXPLAIN should contain catalog name");
        Assertions.assertTrue(explainString.contains("database: iceberg_db"),
                "EXPLAIN should contain database name");
        Assertions.assertTrue(explainString.contains("table: iceberg_table"),
                "EXPLAIN should contain table name");
        Assertions.assertTrue(explainString.contains("predicate:"),
                "EXPLAIN should contain predicate info");
    }

    @Test
    public void testMetadataDeleteNodeExplainStringDigestsPredicate() {
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME,
                "resource_name", "iceberg_db", "iceberg_table", "",
                Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, INT, "k2", true), ConstantOperator.createInt(987654));
        IcebergMetadataDeleteNode node = new IcebergMetadataDeleteNode(new PlanNodeId(0), icebergTable, predicate);

        Assertions.assertTrue(node.getExplainString().contains("987654"));
        String digested = ExprToSql.withDigestedLiterals(node::getExplainString);
        Assertions.assertTrue(digested.contains("predicate: ?"), digested);
        Assertions.assertFalse(digested.contains("987654"), digested);
    }

    @Test
    public void testMetadataDeleteNodeExplainStringWithNullPredicate() {
        // Test EXPLAIN output when predicate is null (delete all)
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME,
                "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        // Create node with null predicate (delete all)
        IcebergMetadataDeleteNode node = new IcebergMetadataDeleteNode(
                new PlanNodeId(0), icebergTable, null);

        // Verify EXPLAIN output
        String explainString = node.getExplainString();
        Assertions.assertTrue(explainString.contains("ICEBERG METADATA DELETE"),
                "EXPLAIN should contain 'ICEBERG METADATA DELETE'");
        Assertions.assertTrue(explainString.contains("predicate: ALL (delete all rows)"),
                "EXPLAIN should indicate 'delete all rows' when predicate is null");
    }

    @Test
    public void testExecuteMetadataDeleteMetrics() throws Exception {
        // Test metadata delete execution with metrics recording
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).appendFile(FILE_B_2).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        // Create predicate: k2 = 2 (delete entire partition)
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, INT, "k2", true), ConstantOperator.createInt(2));

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        new MockUp<NodeMgr>() {
            @Mock
            public Frontend getMySelf() {
                Frontend frontend = new Frontend(FrontendNodeType.LEADER, "test-fe", "127.0.0.1", 9010);
                return frontend;
            }
        };

        new MockUp<Frontend>() {
            @Mock
            public String getFeVersion() {
                return "test-version";
            }
        };

        // Execute metadata delete
        metadata.executeMetadataDelete(icebergTable, predicate, connectContext);

        // Verify the delete was committed
        mockedNativeTableB.refresh();
        List<FileScanTask> fileScanTasks = Lists.newArrayList(mockedNativeTableB.newScan().planFiles());

        // After deleting partition k2=2, only files with k2=3 should remain
        Assertions.assertEquals(1, fileScanTasks.size(), "Only one file should remain after partition delete");

        // Verify a new snapshot was created after metadata delete
        org.apache.iceberg.Snapshot latestSnapshot = mockedNativeTableB.currentSnapshot();
        Assertions.assertNotNull(latestSnapshot, "Latest snapshot should exist after metadata delete");
    }

    @Test
    public void testExecuteMetadataDeleteWithNullPredicate() throws Exception {
        // Test metadata delete with null predicate (delete all)
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        // Mock NodeMgr.getMySelf() to return a valid Frontend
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

        // Test that null predicate is handled correctly (returns alwaysTrue expression)
        // This should succeed, not throw exception
        Assertions.assertDoesNotThrow(() -> {
            metadata.executeMetadataDelete(icebergTable, null, connectContext);
        }, "Null predicate should be handled as delete all");

        // Verify all data was deleted
        mockedNativeTableB.refresh();
        List<FileScanTask> fileScanTasks = Lists.newArrayList(mockedNativeTableB.newScan().planFiles());
        Assertions.assertEquals(0, fileScanTasks.size(), "All files should be deleted with null predicate");

        // Verify a new snapshot was created after metadata delete
        org.apache.iceberg.Snapshot latestSnapshot = mockedNativeTableB.currentSnapshot();
        Assertions.assertNotNull(latestSnapshot, "Latest snapshot should exist after metadata delete");
    }

    @Test
    public void testSplitFileScanTaskCoalescesPositionDeleteTasks() throws Exception {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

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
    public void testSplitFileScanTaskMergesSmallSplitsWithoutPositionDeletes() throws Exception {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);

        FileScanTask task = Mockito.mock(FileScanTask.class);
        DeleteFile deleteFile = Mockito.mock(DeleteFile.class);
        Mockito.when(deleteFile.content()).thenReturn(FileContent.EQUALITY_DELETES);
        Mockito.when(task.deletes()).thenReturn(List.of(deleteFile));
        Mockito.when(task.start()).thenReturn(0L);
        Mockito.when(task.length()).thenReturn(180L);

        FileScanTask splitTask1 = Mockito.mock(FileScanTask.class);
        Mockito.when(splitTask1.start()).thenReturn(4L);
        Mockito.when(splitTask1.length()).thenReturn(60L);
        FileScanTask splitTask2 = Mockito.mock(FileScanTask.class);
        Mockito.when(splitTask2.start()).thenReturn(64L);
        Mockito.when(splitTask2.length()).thenReturn(60L);
        FileScanTask splitTask3 = Mockito.mock(FileScanTask.class);
        Mockito.when(splitTask3.start()).thenReturn(124L);
        Mockito.when(splitTask3.length()).thenReturn(56L);
        Mockito.when(task.split(128L)).thenReturn(List.of(splitTask1, splitTask2, splitTask3));

        List<FileScanTask> actualTasks = invokeSplitFileScanTask(metadata, task, 128L);

        // 60 + 60 fits in 128; adding 56 would not
        Assertions.assertEquals(2, actualTasks.size());
        Assertions.assertEquals(4L, actualTasks.get(0).start());
        Assertions.assertEquals(120L, actualTasks.get(0).length());
        Assertions.assertEquals(124L, actualTasks.get(1).start());
        Assertions.assertEquals(56L, actualTasks.get(1).length());
        Assertions.assertSame(task.deletes(), actualTasks.get(0).deletes());
    }

    // Iceberg splits a Parquet file into one task per split offset (row group) whatever the target size; a small file
    // with several row groups must become one scan range.
    @Test
    public void testSplitFileScanTaskMergesRowGroupsOfSmallFile() throws Exception {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        FileScanTask task = planRowGroupFile(mockedNativeTableA, 1000L, List.of(4L, 300L, 600L));
        long targetSplitSize = 64L * 1024 * 1024;
        Assertions.assertEquals(3, Lists.newArrayList(task.split(targetSplitSize)).size());

        List<FileScanTask> actualTasks = invokeSplitFileScanTask(metadata, task, targetSplitSize);

        Assertions.assertEquals(1, actualTasks.size());
        Assertions.assertEquals(4L, actualTasks.get(0).start());
        Assertions.assertEquals(996L, actualTasks.get(0).length());
        Assertions.assertSame(task.file(), actualTasks.get(0).file());
    }

    // Only small row groups are merged, up to 4 MB: bigger ones keep a scan range each so that they are scanned in
    // parallel, even when the file is far below the target split size.
    @Test
    public void testSplitFileScanTaskKeepsBigRowGroupsApart() throws Exception {
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        long mb = 1024L * 1024;
        // row groups: three of 1 MB, one of 5 MB, one of 4 MB
        FileScanTask task = planRowGroupFile(mockedNativeTableA, 12 * mb, List.of(4L, mb, 2 * mb, 3 * mb, 8 * mb));

        List<FileScanTask> actualTasks = invokeSplitFileScanTask(metadata, task, 64 * mb);

        Assertions.assertEquals(3, actualTasks.size());
        Assertions.assertEquals(4L, actualTasks.get(0).start());
        Assertions.assertEquals(3 * mb - 4, actualTasks.get(0).length());
        Assertions.assertEquals(3 * mb, actualTasks.get(1).start());
        Assertions.assertEquals(5 * mb, actualTasks.get(1).length());
        Assertions.assertEquals(8 * mb, actualTasks.get(2).start());
        Assertions.assertEquals(4 * mb, actualTasks.get(2).length());
    }

    private static FileScanTask planRowGroupFile(org.apache.iceberg.Table table, long fileSize, List<Long> splitOffsets) {
        DataFile file = DataFiles.builder(table.spec())
                .withPath("/path/to/row-groups.parquet")
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(fileSize)
                .withPartitionPath("data_bucket=0")
                .withRecordCount(3000)
                .withSplitOffsets(splitOffsets)
                .build();
        table.newAppend().appendFile(file).commit();
        List<FileScanTask> tasks = Lists.newArrayList(table.newScan().planFiles());
        Assertions.assertEquals(1, tasks.size());
        return tasks.get(0);
    }

    @SuppressWarnings("unchecked")
    private static List<FileScanTask> invokeSplitFileScanTask(IcebergMetadata metadata, FileScanTask task,
                                                              long targetSplitSize) throws Exception {
        Method splitMethod = IcebergMetadata.class.getDeclaredMethod("splitFileScanTask",
                FileScanTask.class, long.class);
        splitMethod.setAccessible(true);
        return Lists.newArrayList(
                (CloseableIterable<FileScanTask>) splitMethod.invoke(metadata, task, targetSplitSize));
    }

    private CreateTableStmt buildIcebergCreateTableStmt(String dbName, String tableName,
                                                        Map<String, String> properties) {
        CreateTableStmt stmt = new CreateTableStmt(
                false,
                false,
                new TableRef(QualifiedName.of(Lists.newArrayList(CATALOG_NAME, dbName, tableName)),
                        null, NodePosition.ZERO),
                Lists.newArrayList(
                        new ColumnDef("c1", new TypeDef(TypeFactory.createType(PrimitiveType.INT)))),
                "iceberg",
                null,
                null,
                null,
                properties == null ? new HashMap<>() : properties,
                new HashMap<>(),
                null);
        List<Column> columns = stmt.getColumnDefs().stream()
                .map(def -> ColumnBuilder.buildGeneratedColumn(null, def))
                .collect(Collectors.toList());
        stmt.setColumns(columns);
        return stmt;
    }

    @Test
    public void testListTableDeltaTraitsSkipsReplaceSnapshots() {
        // Step 1: APPEND FILE_A
        mockedNativeTableA.newAppend().appendFile(FILE_A).commit();
        Snapshot snap1 = mockedNativeTableA.currentSnapshot();
        Assertions.assertEquals("append", snap1.operation());

        // Step 2: REPLACE (rewrite FILE_A -> FILE_A_1, simulating compaction)
        mockedNativeTableA.newRewrite().deleteFile(FILE_A).addFile(FILE_A_1).commit();
        Snapshot snap2 = mockedNativeTableA.currentSnapshot();
        Assertions.assertEquals("replace", snap2.operation());

        // Step 3: APPEND FILE_A_2
        mockedNativeTableA.newAppend().appendFile(FILE_A_2).commit();
        Snapshot snap3 = mockedNativeTableA.currentSnapshot();
        Assertions.assertEquals("append", snap3.operation());

        // Build IcebergTable wrapping the native table
        IcebergTable icebergTable = new IcebergTable(1, "testTbl", CATALOG_NAME, CATALOG_NAME,
                "db", "testTbl", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), null);

        // Query delta traits from snap1 (exclusive) to snap3 (inclusive)
        // This range includes snap2 (REPLACE) and snap3 (APPEND)
        TvrTableSnapshot from = TvrTableSnapshot.of(Optional.of(snap1.snapshotId()));
        TvrTableSnapshot to = TvrTableSnapshot.of(Optional.of(snap3.snapshotId()));

        List<TvrTableDeltaTrait> traits = metadata.listTableDeltaTraits("db", icebergTable, from, to);

        // REPLACE snapshot should be skipped, only APPEND (snap3) should remain
        Assertions.assertEquals(1, traits.size());
        Assertions.assertTrue(traits.get(0).isAppendOnly());

        // Verify the returned trait corresponds to snap3, not snap2
        TvrTableDelta delta = traits.get(0).getTvrDelta();
        Assertions.assertEquals(snap3.snapshotId(), delta.end().get());
    }

    private Map<String, String> createTableWithProperties(IcebergCatalog icebergCatalog, Map<String, String> props)
            throws DdlException {
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<String, String>> propsCaptor = ArgumentCaptor.forClass(Map.class);
        Mockito.when(icebergCatalog.createTable(Mockito.eq(connectContext), Mockito.eq("db"), Mockito.eq("tbl"),
                Mockito.any(Schema.class), Mockito.any(PartitionSpec.class), Mockito.isNull(), Mockito.isNull(),
                propsCaptor.capture())).thenReturn(true);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), new IcebergCatalogProperties(DEFAULT_CONFIG));
        Assertions.assertTrue(metadata.createTable(connectContext,
                buildIcebergCreateTableStmt("db", "tbl", new HashMap<>(props))));
        return propsCaptor.getValue();
    }

    @Test
    public void testCreateTableRejectsValuesIcebergCannotParse() {
        List<Map<String, String>> invalid = List.of(
                Map.of("write.parquet.compression-codec", "xxx"),
                Map.of("write.parquet.compression-codec", "zlib"),
                Map.of("write.parquet.compression-codec", "none"),
                Map.of("write.delete.parquet.compression-codec", "xxx"),
                Map.of("write.format.default", "xxx"),
                Map.of("write.format.default", "metadata"),
                Map.of("write.target-file-size-bytes", "-100"),
                Map.of("write.target-file-size-bytes", "0"),
                Map.of("write.target-file-size-bytes", "abc"),
                Map.of("write.target-file-size-bytes", " 134217728 "),
                // the SR alias lands on the parquet codec key of a parquet table
                Map.of("compression_codec", "xxx"),
                Map.of("compression_codec", "zlib"),
                Map.of("compression_codec", "none"));
        for (Map<String, String> props : invalid) {
            IcebergCatalog icebergCatalog = Mockito.mock(IcebergCatalog.class);
            String value = props.values().iterator().next();
            StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> createTableWithProperties(icebergCatalog, props), props.toString());
            Assertions.assertTrue(e.getMessage().contains("'" + value + "'"), e.getMessage());
            Mockito.verify(icebergCatalog, Mockito.never()).createTable(Mockito.any(), Mockito.any(), Mockito.any(),
                    Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
        }
    }

    @Test
    public void testCreateTableKeepsValidValues() throws DdlException {
        Map<String, String> passed = createTableWithProperties(Mockito.mock(IcebergCatalog.class), Map.of(
                "write.parquet.compression-codec", "ZSTD",
                "write.delete.parquet.compression-codec", "lzo",
                "write.target-file-size-bytes", "134217728",
                "WRITE.PARQUET.COMPRESSION-CODEC", "xxx",
                "foo.bar", "baz"));
        Assertions.assertEquals("ZSTD", passed.get("write.parquet.compression-codec"));
        Assertions.assertEquals("lzo", passed.get("write.delete.parquet.compression-codec"));
        Assertions.assertEquals("134217728", passed.get("write.target-file-size-bytes"));
        Assertions.assertEquals("xxx", passed.get("WRITE.PARQUET.COMPRESSION-CODEC"));

        // an alias codec without a format lands on the parquet codec key
        passed = createTableWithProperties(Mockito.mock(IcebergCatalog.class), Map.of("compression_codec", "snappy"));
        Assertions.assertEquals("snappy", passed.get("write.parquet.compression-codec"));

        passed = createTableWithProperties(Mockito.mock(IcebergCatalog.class), Map.of("write.format.default", "avro"));
        Assertions.assertEquals("avro", passed.get("write.format.default"));

        // an alias codec that lands on the ORC key is not checked against the parquet codecs
        passed = createTableWithProperties(Mockito.mock(IcebergCatalog.class),
                Map.of("file_format", "orc", "compression_codec", "lzo"));
        Assertions.assertEquals("orc", passed.get("write.format.default"));
        Assertions.assertEquals("lzo", passed.get("write.orc.compression-codec"));

        // without the file_format alias, the alias codec follows the native default format
        passed = createTableWithProperties(Mockito.mock(IcebergCatalog.class),
                Map.of("write.format.default", "orc", "compression_codec", "zlib"));
        Assertions.assertEquals("zlib", passed.get("write.orc.compression-codec"));
        Assertions.assertFalse(passed.containsKey("write.parquet.compression-codec"));
    }

    @Test
    public void testListTableDeltaTraitsSkipsReplacePreservesContiguousBoundaries() {
        // snap1: APPEND
        mockedNativeTableA.newAppend().appendFile(FILE_A).commit();
        Snapshot snap1 = mockedNativeTableA.currentSnapshot();

        // snap2: APPEND
        mockedNativeTableA.newAppend().appendFile(FILE_A_1).commit();
        Snapshot snap2 = mockedNativeTableA.currentSnapshot();

        // snap3: REPLACE (compaction)
        mockedNativeTableA.newRewrite().deleteFile(FILE_A).addFile(FILE_A_2).commit();
        Snapshot snap3 = mockedNativeTableA.currentSnapshot();
        Assertions.assertEquals("replace", snap3.operation());

        // snap4: APPEND
        mockedNativeTableA.newAppend().appendFile(FILE_A).commit();
        Snapshot snap4 = mockedNativeTableA.currentSnapshot();

        IcebergTable icebergTable = new IcebergTable(1, "testTbl", CATALOG_NAME, CATALOG_NAME,
                "db", "testTbl", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), null);

        // Query from snap1 (exclusive) to snap4 (inclusive): snap2(APPEND), snap3(REPLACE), snap4(APPEND)
        TvrTableSnapshot from = TvrTableSnapshot.of(Optional.of(snap1.snapshotId()));
        TvrTableSnapshot to = TvrTableSnapshot.of(Optional.of(snap4.snapshotId()));

        List<TvrTableDeltaTrait> traits = metadata.listTableDeltaTraits("db", icebergTable, from, to);

        // Two APPENDs should remain, REPLACE skipped
        Assertions.assertEquals(2, traits.size());
        Assertions.assertTrue(traits.get(0).isAppendOnly());
        Assertions.assertTrue(traits.get(1).isAppendOnly());

        // A mid-range REPLACE keeps owning the boundary: cutting a refresh batch at snap3 covers snap2's
        // appends and nothing more, which is exactly what this trait's stats account for.
        TvrTableDelta delta0 = traits.get(0).getTvrDelta();
        Assertions.assertEquals(snap2.snapshotId(), delta0.start().get());
        Assertions.assertEquals(snap3.snapshotId(), delta0.end().get());

        TvrTableDelta delta1 = traits.get(1).getTvrDelta();
        Assertions.assertEquals(snap4.snapshotId(), delta1.start().get());
        Assertions.assertEquals(snap4.snapshotId(), delta1.end().get());
    }

    @Test
    public void testListTableDeltaTraitsAllReplaceSpansWholeRangeWithoutStats() {
        // snap1: APPEND (used as exclusive start)
        mockedNativeTableA.newAppend().appendFile(FILE_A).commit();
        Snapshot snap1 = mockedNativeTableA.currentSnapshot();

        // snap2: REPLACE
        mockedNativeTableA.newRewrite().deleteFile(FILE_A).addFile(FILE_A_1).commit();
        Snapshot snap2 = mockedNativeTableA.currentSnapshot();
        Assertions.assertEquals("replace", snap2.operation());

        IcebergTable icebergTable = new IcebergTable(1, "testTbl", CATALOG_NAME, CATALOG_NAME,
                "db", "testTbl", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), null);

        TvrTableSnapshot from = TvrTableSnapshot.of(Optional.of(snap1.snapshotId()));
        TvrTableSnapshot to = TvrTableSnapshot.of(Optional.of(snap2.snapshotId()));

        List<TvrTableDeltaTrait> traits = metadata.listTableDeltaTraits("db", icebergTable, from, to);

        // Compaction-only range: one append-only delta spanning it, carrying no rows. An empty list would
        // read as "no delta derivable" and permanently break the incremental refresh.
        Assertions.assertEquals(1, traits.size());
        Assertions.assertTrue(traits.get(0).isAppendOnly());
        Assertions.assertEquals(snap1.snapshotId(), traits.get(0).getTvrDelta().start().get());
        Assertions.assertEquals(snap2.snapshotId(), traits.get(0).getTvrDelta().end().get());
        Assertions.assertEquals(0, traits.get(0).getTvrDeltaStats().getAddedRows());
        Assertions.assertEquals(0, traits.get(0).getTvrDeltaStats().getAddedFileSize());
    }

    @Test
    public void testListTableDeltaTraitsTrailingConsecutiveReplacesKeepRangeEnd() {
        // snap1: APPEND (used as exclusive start)
        mockedNativeTableA.newAppend().appendFile(FILE_A).commit();
        Snapshot snap1 = mockedNativeTableA.currentSnapshot();

        // snap2: APPEND — the only logical change in range
        mockedNativeTableA.newAppend().appendFile(FILE_A_1).commit();
        Snapshot snap2 = mockedNativeTableA.currentSnapshot();

        // snap3, snap4: two back-to-back compactions closing the range
        mockedNativeTableA.newRewrite().deleteFile(FILE_A).addFile(FILE_A_2).commit();
        Snapshot snap3 = mockedNativeTableA.currentSnapshot();
        Assertions.assertEquals("replace", snap3.operation());
        mockedNativeTableA.newRewrite().deleteFile(FILE_A_2).addFile(FILE_A).commit();
        Snapshot snap4 = mockedNativeTableA.currentSnapshot();
        Assertions.assertEquals("replace", snap4.operation());

        IcebergTable icebergTable = new IcebergTable(1, "testTbl", CATALOG_NAME, CATALOG_NAME,
                "db", "testTbl", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());

        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), null);

        TvrTableSnapshot from = TvrTableSnapshot.of(Optional.of(snap1.snapshotId()));
        TvrTableSnapshot to = TvrTableSnapshot.of(Optional.of(snap4.snapshotId()));

        List<TvrTableDeltaTrait> traits = metadata.listTableDeltaTraits("db", icebergTable, from, to);

        // MVIVMRefreshProcessor rejects the refresh unless the newest delta ends exactly at the range end,
        // so a trailing run of skipped REPLACEs must not pull that boundary back onto one of them.
        Assertions.assertEquals(1, traits.size());
        Assertions.assertTrue(traits.get(0).isAppendOnly());
        Assertions.assertEquals(snap2.snapshotId(), traits.get(0).getTvrDelta().start().get());
        Assertions.assertEquals(snap4.snapshotId(), traits.get(0).getTvrDelta().end().get());
        Assertions.assertNotEquals(snap3.snapshotId(), traits.get(0).getTvrDelta().end().get());
    }

    @Test
    public void testListTableDeltaTraitsAllowsExpiredExclusiveStartSnapshot() {
        mockedNativeTableA.newAppend().appendFile(FILE_A).commit();
        Snapshot snap1 = mockedNativeTableA.currentSnapshot();

        mockedNativeTableA.newAppend().appendFile(FILE_A_1).commit();
        Snapshot snap2 = mockedNativeTableA.currentSnapshot();

        mockedNativeTableA.expireSnapshots().expireSnapshotId(snap1.snapshotId()).commit();
        mockedNativeTableA.refresh();

        IcebergTable icebergTable = new IcebergTable(1, "testTbl", CATALOG_NAME, CATALOG_NAME,
                "db", "testTbl", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), null);

        TvrTableSnapshot from = TvrTableSnapshot.of(Optional.of(snap1.snapshotId()));
        TvrTableSnapshot to = TvrTableSnapshot.of(Optional.of(snap2.snapshotId()));

        List<TvrTableDeltaTrait> traits = metadata.listTableDeltaTraits("db", icebergTable, from, to);
        Assertions.assertEquals(1, traits.size());
        Assertions.assertTrue(traits.get(0).isAppendOnly());
        Assertions.assertEquals(snap2.snapshotId(), traits.get(0).getTvrDelta().start().get());
        Assertions.assertEquals(snap2.snapshotId(), traits.get(0).getTvrDelta().end().get());
    }

    @Test
    public void testListTableDeltaTraitsFailsWhenSnapshotLineageIsBroken() {
        mockedNativeTableA.newAppend().appendFile(FILE_A).commit();
        Snapshot snap1 = mockedNativeTableA.currentSnapshot();

        mockedNativeTableA.newAppend().appendFile(FILE_A_1).commit();
        Snapshot snap2 = mockedNativeTableA.currentSnapshot();

        mockedNativeTableA.newAppend().appendFile(FILE_A_2).commit();
        Snapshot snap3 = mockedNativeTableA.currentSnapshot();

        mockedNativeTableA.expireSnapshots().expireSnapshotId(snap2.snapshotId()).commit();
        mockedNativeTableA.refresh();

        IcebergTable icebergTable = new IcebergTable(1, "testTbl", CATALOG_NAME, CATALOG_NAME,
                "db", "testTbl", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), null);

        TvrTableSnapshot from = TvrTableSnapshot.of(Optional.of(snap1.snapshotId()));
        TvrTableSnapshot to = TvrTableSnapshot.of(Optional.of(snap3.snapshotId()));

        StarRocksConnectorException exception = assertThrows(StarRocksConnectorException.class,
                () -> metadata.listTableDeltaTraits("db", icebergTable, from, to));
        assertTrue(exception.getMessage().contains("Starting snapshot (exclusive)"));
        assertTrue(exception.getMessage().contains(String.valueOf(snap1.snapshotId())));
        assertTrue(exception.getMessage().contains(String.valueOf(snap3.snapshotId())));
    }

    @Test
    public void testTimeTravelHonorsSnapshotSchema() {
        // S1 committed under the original schema (k1, k2); then k2 is renamed; then S2 is
        // committed under the new schema (k1, k2_renamed). A time-travel read of S1 must honor
        // S1's schema (k2), not the latest table schema (k2_renamed). See POST-1557.
        mockedNativeTableB.newAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableB.refresh();
        long s1 = mockedNativeTableB.currentSnapshot().snapshotId();
        int s1SchemaId = mockedNativeTableB.currentSnapshot().schemaId();

        mockedNativeTableB.updateSchema().renameColumn("k2", "k2_renamed").commit();
        mockedNativeTableB.newAppend().appendFile(FILE_B_2).commit();
        mockedNativeTableB.refresh();

        // The current (latest) schema carries the renamed column.
        Assertions.assertNotEquals(s1SchemaId, mockedNativeTableB.schema().schemaId());
        Assertions.assertNotNull(mockedNativeTableB.schema().findField("k2_renamed"));
        Assertions.assertNull(mockedNativeTableB.schema().findField("k2"));

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", IcebergApiConverter.toFullSchemas(mockedNativeTableB.schema(), mockedNativeTableB),
                mockedNativeTableB, Maps.newHashMap());
        Assertions.assertNotNull(icebergTable.getColumn("k2_renamed"));
        Assertions.assertNull(icebergTable.getColumn("k2"));

        // getSnapshotSchema resolves the schema bound to the targeted snapshot.
        Schema snapshotSchema = IcebergMetadata.getSnapshotSchema(mockedNativeTableB, s1);
        Assertions.assertNotNull(snapshotSchema);
        Assertions.assertEquals(s1SchemaId, snapshotSchema.schemaId());
        Assertions.assertNotNull(snapshotSchema.findField("k2"));
        Assertions.assertNull(snapshotSchema.findField("k2_renamed"));

        // Rebinding the table to the snapshot schema must flip both the StarRocks-side full
        // schema (column resolution / result-set metadata) and the schema fed to the BE.
        icebergTable = icebergTable.withReadMetadata(snapshotSchema,
                IcebergMetadata.getSnapshotSpecs(mockedNativeTableB, s1));
        Assertions.assertNotNull(icebergTable.getColumn("k2"));
        Assertions.assertNull(icebergTable.getColumn("k2_renamed"));
        Assertions.assertNotNull(icebergTable.getReadSchema().findField("k2"));
        Assertions.assertNull(icebergTable.getReadSchema().findField("k2_renamed"));

        // The table is partitioned by identity(k2): partition columns must resolve through the
        // snapshot schema (old name) instead of going null on the renamed current name.
        List<Column> partitionColumns = icebergTable.getPartitionColumns();
        Assertions.assertEquals(1, partitionColumns.size());
        Assertions.assertNotNull(partitionColumns.get(0));
        Assertions.assertEquals("k2", partitionColumns.get(0).getName());

        // The BE descriptor must also build its partition info from the snapshot schema:
        // expressions and source column names reference the old name, matching fullSchema.
        TTableDescriptor tableDescriptor = icebergTable.toThrift(Lists.newArrayList());
        TIcebergTable tIcebergTable = tableDescriptor.getIcebergTable();
        Assertions.assertEquals("k2", tIcebergTable.getPartition_info().get(0).getSource_column_name());
        Assertions.assertEquals("k2", tIcebergTable.getIceberg_schema().getFields().get(1).getName());

        // Scan planning converts predicates against the snapshot schema, so filtering on the
        // old column name must plan files of the targeted snapshot instead of failing.
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.GE,
                new ColumnRefOperator(1, INT, "k2", true), ConstantOperator.createInt(1));
        List<RemoteFileInfo> res = metadata.getRemoteFiles(icebergTable,
                GetRemoteFilesParams.newBuilder().setTableVersionRange(TvrTableSnapshot.of(Optional.of(s1)))
                        .setPredicate(predicate).setFieldNames(Lists.newArrayList()).setLimit(10).build());
        Assertions.assertEquals(3, res.stream()
                .map(f -> (IcebergRemoteFileInfo) f)
                .map(fileInfo -> fileInfo.getFileScanTask().file().recordCount()).reduce(0L, Long::sum), 0.001);
    }

    @Test
    public void testCurrentReadHonorsSchemaAfterMetadataOnlyAddColumn() {
        // ADD COLUMN is a metadata-only commit: it advances the schema without a new snapshot, so the
        // current snapshot still references the pre-evolution schema (no k3). An ordinary current read
        // must resolve the new column against the current table schema (backfilled NULL) instead of the
        // stale snapshot schema, so a filter on k3 binds instead of failing with "Cannot find field".
        mockedNativeTableC.newAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableC.updateSchema().addColumn("k3", Types.IntegerType.get()).commit();
        mockedNativeTableC.refresh();
        long currentSnapshotId = mockedNativeTableC.currentSnapshot().snapshotId();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", IcebergApiConverter.toFullSchemas(mockedNativeTableC.schema(), mockedNativeTableC),
                mockedNativeTableC, Maps.newHashMap());
        // Ordinary read: no time-travel read view, so getReadSchema() is the current schema (has k3).
        Assertions.assertFalse(icebergTable.isTimeTravelRead());
        Assertions.assertNotNull(icebergTable.getReadSchema().findField("k3"));

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        ScalarOperator predicate = new IsNullPredicateOperator(false,
                new ColumnRefOperator(3, INT, "k3", true));
        List<RemoteFileInfo> res = metadata.getRemoteFiles(icebergTable,
                GetRemoteFilesParams.newBuilder().setTableVersionRange(TvrTableSnapshot.of(Optional.of(currentSnapshotId)))
                        .setPredicate(predicate).setFieldNames(Lists.newArrayList("k1", "k3")).setLimit(10).build());
        Assertions.assertEquals(1, res.size());
        Assertions.assertEquals(3, ((IcebergRemoteFileInfo) res.get(0)).getFileScanTask().file().recordCount());
    }

    @Test
    public void testTimeTravelSnapshotBeforePartitionEvolution() {
        // S1 committed when the table was partitioned only by k2. Later a new column `k3` is
        // added and the partition spec evolves to also partition by k3. Time travel to S1 must
        // still be readable: the partition column added after S1 is dropped from the snapshot's
        // partitioning rather than rejecting the query or failing to resolve column `k3`.
        mockedNativeTableB.newAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableB.refresh();
        long s1 = mockedNativeTableB.currentSnapshot().snapshotId();

        mockedNativeTableB.updateSchema().addColumn("k3", Types.IntegerType.get()).commit();
        mockedNativeTableB.updateSpec().addField("k3").commit();
        mockedNativeTableB.refresh();

        Schema snapshotSchema = IcebergMetadata.getSnapshotSchema(mockedNativeTableB, s1);
        Assertions.assertNotNull(snapshotSchema);
        Assertions.assertNull(snapshotSchema.findField("k3"));

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", IcebergApiConverter.toFullSchemas(mockedNativeTableB.schema(), mockedNativeTableB),
                mockedNativeTableB, Maps.newHashMap());
        // Latest table is partitioned by both k2 and k3.
        Assertions.assertEquals(List.of("k2", "k3"), icebergTable.getPartitionColumnNames());

        // Binding the snapshot read metadata must not throw, and must drop the k3 partition column.
        IcebergTable snapshotTable = icebergTable.withReadMetadata(snapshotSchema,
                IcebergMetadata.getSnapshotSpecs(mockedNativeTableB, s1));
        Assertions.assertEquals(List.of("k2"), snapshotTable.getPartitionColumnNames());
        Assertions.assertTrue(snapshotTable.getPartitionColumns().stream().allMatch(java.util.Objects::nonNull));

        // The BE descriptor must build without referencing the evolved partition column.
        TTableDescriptor tableDescriptor = snapshotTable.toThrift(Lists.newArrayList());
        TIcebergTable tIcebergTable = tableDescriptor.getIcebergTable();
        Assertions.assertEquals(1, tIcebergTable.getPartition_info().size());
        Assertions.assertEquals("k2", tIcebergTable.getPartition_info().get(0).getSource_column_name());
        Assertions.assertNull(tIcebergTable.getIceberg_schema().getFields().stream()
                .filter(f -> f.getName().equals("k3")).findAny().orElse(null));

        // A scan of the pre-evolution snapshot plans its files (which use the old spec).
        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        List<RemoteFileInfo> res = metadata.getRemoteFiles(snapshotTable,
                GetRemoteFilesParams.newBuilder().setTableVersionRange(TvrTableSnapshot.of(Optional.of(s1)))
                        .setFieldNames(Lists.newArrayList()).setLimit(10).build());
        Assertions.assertEquals(3, res.stream()
                .map(f -> (IcebergRemoteFileInfo) f)
                .map(fileInfo -> fileInfo.getFileScanTask().file().recordCount()).reduce(0L, Long::sum), 0.001);
    }

    @Test
    public void testTimeTravelDropsPartitionFieldAddedOnPreexistingColumn() {
        // S1 committed when the table was partitioned only by k2. Later the spec evolves to also
        // partition by k1 -- a column that ALREADY existed at S1. Filtering the current spec by
        // schema membership would wrongly keep k1 (its source column is in the snapshot schema), so
        // the snapshot must be read with its own spec: at S1 only k2 is a partition column.
        mockedNativeTableB.newAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableB.refresh();
        long s1 = mockedNativeTableB.currentSnapshot().snapshotId();

        mockedNativeTableB.updateSpec().addField("k1").commit();
        mockedNativeTableB.refresh();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", IcebergApiConverter.toFullSchemas(mockedNativeTableB.schema(), mockedNativeTableB),
                mockedNativeTableB, Maps.newHashMap());
        // Latest table is partitioned by both k2 and the newly added k1.
        Assertions.assertTrue(icebergTable.getPartitionColumnNames().contains("k1"));

        Schema snapshotSchema = IcebergMetadata.getSnapshotSchema(mockedNativeTableB, s1);
        IcebergTable snapshotTable = icebergTable.withReadMetadata(snapshotSchema,
                IcebergMetadata.getSnapshotSpecs(mockedNativeTableB, s1));
        // The k1 partition field was added after S1, so S1 is partitioned only by k2.
        Assertions.assertEquals(List.of("k2"), snapshotTable.getPartitionColumnNames());
        Assertions.assertFalse(snapshotTable.isUnPartitioned());
        TTableDescriptor tableDescriptor = snapshotTable.toThrift(Lists.newArrayList());
        Assertions.assertEquals(1, tableDescriptor.getIcebergTable().getPartition_info().size());
        Assertions.assertEquals("k2",
                tableDescriptor.getIcebergTable().getPartition_info().get(0).getSource_column_name());
    }

    @Test
    public void testTimeTravelForcesLocalPlanning() throws Exception {
        // Time travel must plan locally even when the session requests distributed planning: the remote
        // metadata scanner binds pushed-down predicates against the current specs, which fails for a
        // column renamed after the snapshot. Local planning rebinds to the snapshot spec, so a predicate
        // on the old column name plans the snapshot's files instead of routing to the remote scanner.
        StarRocksAssert starRocksAssert = new StarRocksAssert();
        // Restore the plan mode afterwards: this test shares the thread-local ConnectContext, so leaking
        // DISTRIBUTED would push later tests (e.g. testGetRemoteFileStringDatePartitionPrune) onto the remote
        // metadata-planning path and make them fail.
        String previousPlanMode = starRocksAssert.getCtx().getSessionVariable().getPlanMode();
        starRocksAssert.getCtx().getSessionVariable().setPlanMode(PlanMode.DISTRIBUTED.modeName());
        try {
            mockedNativeTableB.newAppend().appendFile(FILE_B_1).commit();
            mockedNativeTableB.refresh();
            long s1 = mockedNativeTableB.currentSnapshot().snapshotId();
            mockedNativeTableB.updateSchema().renameColumn("k2", "k2_renamed").commit();
            mockedNativeTableB.newAppend().appendFile(FILE_B_2).commit();
            mockedNativeTableB.refresh();

            IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
            IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                    Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
            IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                    "iceberg_table", "", IcebergApiConverter.toFullSchemas(mockedNativeTableB.schema(), mockedNativeTableB),
                    mockedNativeTableB, Maps.newHashMap());
            icebergTable = icebergTable.withReadMetadata(IcebergMetadata.getSnapshotSchema(mockedNativeTableB, s1),
                    IcebergMetadata.getSnapshotSpecs(mockedNativeTableB, s1));

            ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.GE,
                    new ColumnRefOperator(1, INT, "k2", true), ConstantOperator.createInt(1));
            List<RemoteFileInfo> res = metadata.getRemoteFiles(icebergTable,
                    GetRemoteFilesParams.newBuilder().setTableVersionRange(TvrTableSnapshot.of(Optional.of(s1)))
                            .setPredicate(predicate).setFieldNames(Lists.newArrayList()).setLimit(10).build());
            Assertions.assertEquals(3, res.stream()
                    .map(f -> (IcebergRemoteFileInfo) f)
                    .map(fileInfo -> fileInfo.getFileScanTask().file().recordCount()).reduce(0L, Long::sum), 0.001);
        } finally {
            starRocksAssert.getCtx().getSessionVariable().setPlanMode(previousPlanMode);
        }
    }

    @Test
    public void testGetDeleteFilesBindsReadSchemaForTimeTravel() {
        // The equality-delete rewrite path (getDeleteFiles) converts its predicate against getReadSchema(),
        // so it must also pin that read schema on the scan context -- mirroring buildFileScanTaskIterator --
        // otherwise useSnapshot falls back to the snapshot's per-snapshot schema and the pushed predicate /
        // file specs bind against the wrong schema. Capture the context handed to getTableScan and assert the
        // targeted snapshot schema is set on it.
        mockedNativeTableB.newAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableB.refresh();
        long s1 = mockedNativeTableB.currentSnapshot().snapshotId();
        mockedNativeTableB.updateSchema().renameColumn("k2", "k2_renamed").commit();
        mockedNativeTableB.newAppend().appendFile(FILE_B_2).commit();
        mockedNativeTableB.refresh();

        Schema snapshotSchema = IcebergMetadata.getSnapshotSchema(mockedNativeTableB, s1);
        Assertions.assertNotNull(snapshotSchema);

        IcebergHiveCatalog icebergHiveCatalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), DEFAULT_CONFIG);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergHiveCatalog,
                Executors.newSingleThreadExecutor(), DEFAULT_CATALOG_PROPERTIES);
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", CATALOG_NAME, "resource_name", "iceberg_db",
                "iceberg_table", "", IcebergApiConverter.toFullSchemas(mockedNativeTableB.schema(), mockedNativeTableB),
                mockedNativeTableB, Maps.newHashMap());
        IcebergTable snapshotTable = icebergTable.withReadMetadata(snapshotSchema,
                IcebergMetadata.getSnapshotSpecs(mockedNativeTableB, s1));
        Assertions.assertTrue(snapshotTable.isTimeTravelRead());

        // Capture the read schema bound onto the scan context. Intercept setReadSchema directly (a regular
        // instance method) rather than the inherited default getTableScan, which MockUp cannot fake:
        // getDeleteFiles must call setReadSchema with the targeted snapshot schema (it never did before the fix).
        Schema[] boundReadSchema = new Schema[1];
        new MockUp<StarRocksIcebergTableScanContext>() {
            @Mock
            public void setReadSchema(Schema schema) {
                boundReadSchema[0] = schema;
            }
        };

        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.GE,
                new ColumnRefOperator(1, INT, "k2", true), ConstantOperator.createInt(1));
        try {
            metadata.getDeleteFiles(snapshotTable, s1, predicate, FileContent.EQUALITY_DELETES);
        } catch (Exception ignore) {
            // The mock table carries no equality deletes; we assert only the read-schema binding, which happens
            // before the scan runs.
        }

        Assertions.assertSame(snapshotSchema, boundReadSchema[0],
                "getDeleteFiles must bind the targeted snapshot schema on the scan context for time travel");
    }

    @Test
    public void testTimeTravelSnapshotSchemaThroughAnalyzer() throws Exception {
        // End-to-end through QueryAnalyzer: SELECT * VERSION AS OF <old snapshot> must expose the
        // old column name, and the analyzer must pin the resolved version range on the relation
        // so the transformer does not resolve the query period a second time.
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
        String createCatalog = "CREATE EXTERNAL CATALOG iceberg_tt_catalog PROPERTIES(\"type\"=\"iceberg\", " +
                "\"iceberg.catalog.hive.metastore.uris\"=\"thrift://127.0.0.1:9083\", \"iceberg.catalog.type\"=\"hive\")";
        StarRocksAssert starRocksAssert = new StarRocksAssert();
        starRocksAssert.withCatalog(createCatalog);

        mockedNativeTableB.newAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableB.refresh();
        long s1 = mockedNativeTableB.currentSnapshot().snapshotId();
        // TestTables snapshot ids are small integers whose SQL literals don't parse as BIGINT,
        // so target the snapshot through a tag (the VARCHAR version path).
        mockedNativeTableB.manageSnapshots().createTag("tag_s1", s1).commit();
        mockedNativeTableB.updateSchema().renameColumn("k2", "k2_renamed").commit();
        mockedNativeTableB.newAppend().appendFile(FILE_B_2).commit();
        mockedNativeTableB.refresh();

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
                return mockedNativeTableB;
            }

            @Mock
            boolean tableExists(ConnectContext context, String dbName, String tableName) {
                return true;
            }
        };

        String sql = "SELECT * FROM iceberg_tt_catalog.db.tb VERSION AS OF 'tag_s1'";
        QueryStatement stmt = (QueryStatement) AnalyzeTestUtil.analyzeSuccess(sql);
        Assertions.assertEquals(List.of("k1", "k2"), stmt.getQueryRelation().getColumnOutputNames());

        TableRelation tableRelation =
                (TableRelation) ((SelectRelation) stmt.getQueryRelation()).getRelation();
        Assertions.assertNotNull(tableRelation.getTvrVersionRange());
        Assertions.assertEquals(Optional.of(s1), tableRelation.getTvrVersionRange().end());

        // The latest schema keeps working without a query period.
        QueryStatement latestStmt =
                (QueryStatement) AnalyzeTestUtil.analyzeSuccess("SELECT * FROM iceberg_tt_catalog.db.tb");
        Assertions.assertEquals(List.of("k1", "k2_renamed"), latestStmt.getQueryRelation().getColumnOutputNames());
    }

    @Test
    public void testBranchReadUsesCurrentSchema() throws Exception {
        // A branch is read with the table's current schema; a tag keeps the schema of its snapshot.
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
        String createCatalog = "CREATE EXTERNAL CATALOG iceberg_branch_catalog PROPERTIES(\"type\"=\"iceberg\", " +
                "\"iceberg.catalog.hive.metastore.uris\"=\"thrift://127.0.0.1:9083\", \"iceberg.catalog.type\"=\"hive\")";
        new StarRocksAssert().withCatalog(createCatalog);

        mockedNativeTableB.newAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableB.refresh();
        long s1 = mockedNativeTableB.currentSnapshot().snapshotId();
        mockedNativeTableB.manageSnapshots().createTag("tag_s1", s1).createBranch("branch_s1", s1).commit();
        // Rename k2, and drop and re-add k1 under the same name (a new field id), after the branch head.
        mockedNativeTableB.updateSchema().renameColumn("k2", "k2_renamed").commit();
        mockedNativeTableB.updateSchema().deleteColumn("k1").commit();
        mockedNativeTableB.updateSchema().addColumn("k1", Types.IntegerType.get()).commit();
        // and partition by the new k1, so a DML on the branch writes with a spec the branch head does not use
        mockedNativeTableB.updateSpec().addField("k1").commit();
        mockedNativeTableB.refresh();
        Schema currentSchema = mockedNativeTableB.schema();
        int currentSpecId = mockedNativeTableB.spec().specId();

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
                return mockedNativeTableB;
            }

            @Mock
            boolean tableExists(ConnectContext context, String dbName, String tableName) {
                return true;
            }
        };

        QueryStatement branchStmt = (QueryStatement) AnalyzeTestUtil.analyzeSuccess(
                "SELECT * FROM iceberg_branch_catalog.db.tb VERSION AS OF 'branch_s1'");
        Assertions.assertEquals(List.of("k2_renamed", "k1"), branchStmt.getQueryRelation().getColumnOutputNames());
        TableRelation branchRelation = (TableRelation) ((SelectRelation) branchStmt.getQueryRelation()).getRelation();
        Assertions.assertEquals(Optional.of(s1), branchRelation.getTvrVersionRange().end());
        Schema branchReadSchema = ((IcebergTable) branchRelation.getTable()).getReadSchema();
        Assertions.assertEquals(currentSchema.schemaId(), branchReadSchema.schemaId());
        Assertions.assertEquals(currentSchema.findField("k1").fieldId(), branchReadSchema.findField("k1").fieldId());
        Assertions.assertEquals(currentSpecId, ((IcebergTable) branchRelation.getTable()).getReadSpec().specId());

        QueryStatement tagStmt = (QueryStatement) AnalyzeTestUtil.analyzeSuccess(
                "SELECT * FROM iceberg_branch_catalog.db.tb VERSION AS OF 'tag_s1'");
        Assertions.assertEquals(List.of("k1", "k2"), tagStmt.getQueryRelation().getColumnOutputNames());
        TableRelation tagRelation = (TableRelation) ((SelectRelation) tagStmt.getQueryRelation()).getRelation();
        Schema tagReadSchema = ((IcebergTable) tagRelation.getTable()).getReadSchema();
        Assertions.assertNotEquals(currentSchema.findField("k1").fieldId(), tagReadSchema.findField("k1").fieldId());
        Assertions.assertNotEquals(currentSpecId, ((IcebergTable) tagRelation.getTable()).getReadSpec().specId());
    }

    @Test
    public void testTimeTravelSnapshotSchemaThroughExternalTablePreparse() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
        String createCatalog = "CREATE EXTERNAL CATALOG iceberg_tt_catalog_preparse PROPERTIES(\"type\"=\"iceberg\", " +
                "\"iceberg.catalog.hive.metastore.uris\"=\"thrift://127.0.0.1:9083\", \"iceberg.catalog.type\"=\"hive\")";
        new StarRocksAssert().withCatalog(createCatalog);

        mockedNativeTableB.newAppend().appendFile(FILE_B_1).commit();
        mockedNativeTableB.refresh();
        long s1 = mockedNativeTableB.currentSnapshot().snapshotId();
        mockedNativeTableB.manageSnapshots().createTag("tag_s1", s1).commit();
        mockedNativeTableB.updateSchema().renameColumn("k2", "k2_renamed").commit();
        mockedNativeTableB.newAppend().appendFile(FILE_B_2).commit();
        mockedNativeTableB.refresh();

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
                return mockedNativeTableB;
            }

            @Mock
            boolean tableExists(ConnectContext context, String dbName, String tableName) {
                return true;
            }
        };

        StatementBase statement =
                AnalyzeTestUtil.parseSql("SELECT * FROM iceberg_tt_catalog_preparse.db.tb VERSION AS OF 'tag_s1'");
        QueryAnalyzer queryAnalyzer = new QueryAnalyzer(AnalyzeTestUtil.getConnectContext());
        queryAnalyzer.analyzeExternalTablesOnly(statement);
        queryAnalyzer.analyze(statement);

        QueryStatement stmt = (QueryStatement) statement;
        Assertions.assertEquals(List.of("k1", "k2"), stmt.getQueryRelation().getColumnOutputNames());

        TableRelation tableRelation =
                (TableRelation) ((SelectRelation) stmt.getQueryRelation()).getRelation();
        Assertions.assertNotNull(tableRelation.getTvrVersionRange());
        Assertions.assertEquals(Optional.of(s1), tableRelation.getTvrVersionRange().end());
    }

    private Schema createTableWithIdentifierFields(String identifierFields) throws DdlException {
        IcebergCatalog icebergCatalog = Mockito.mock(IcebergCatalog.class);
        ArgumentCaptor<Schema> schemaCaptor = ArgumentCaptor.forClass(Schema.class);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<String, String>> propsCaptor = ArgumentCaptor.forClass(Map.class);
        Mockito.when(icebergCatalog.createTable(Mockito.eq(connectContext), Mockito.eq("db"), Mockito.eq("tbl"),
                schemaCaptor.capture(), Mockito.any(PartitionSpec.class), Mockito.isNull(), Mockito.isNull(),
                propsCaptor.capture())).thenReturn(true);
        IcebergMetadata metadata = new IcebergMetadata(CATALOG_NAME, HDFS_ENVIRONMENT, icebergCatalog,
                Executors.newSingleThreadExecutor(), new IcebergCatalogProperties(DEFAULT_CONFIG));

        Map<String, String> props = new HashMap<>();
        props.put("identifier-fields", identifierFields);
        CreateTableStmt stmt = buildIcebergCreateTableStmt("db", "tbl", props);
        stmt.setColumns(Lists.newArrayList(
                new Column("id", IntegerType.BIGINT, false),
                new Column("region", VARCHAR, false),
                new Column("v", INT, true)));
        Assertions.assertTrue(metadata.createTable(connectContext, stmt));
        Assertions.assertFalse(propsCaptor.getValue().containsKey("identifier-fields"));
        return schemaCaptor.getValue();
    }

    @Test
    public void testCreateTableSetsIdentifierFields() throws DdlException {
        Assertions.assertEquals(Set.of("id"), createTableWithIdentifierFields("id").identifierFieldNames());
        Assertions.assertEquals(Set.of("id", "region"),
                createTableWithIdentifierFields(" ID , region ").identifierFieldNames());
    }

    @Test
    public void testCreateTableRejectsInvalidIdentifierFields() {
        DdlException e = Assertions.assertThrows(DdlException.class, () -> createTableWithIdentifierFields("v"));
        Assertions.assertTrue(e.getMessage().contains("not a required field"), e.getMessage());
        e = Assertions.assertThrows(DdlException.class, () -> createTableWithIdentifierFields("id,nope"));
        Assertions.assertTrue(e.getMessage().contains("nope"), e.getMessage());
        Assertions.assertThrows(DdlException.class, () -> createTableWithIdentifierFields(" , "));
        e = Assertions.assertThrows(DdlException.class, () -> createTableWithIdentifierFields("id,ID"));
        Assertions.assertTrue(e.getMessage().contains("Duplicate"), e.getMessage());
    }

    @Test
    public void testShowCreateTableWithIdentifierFields() {
        Schema schema = new Schema(List.of(required(1, "id", Types.LongType.get()),
                required(2, "region", Types.StringType.get())), Set.of(2, 1));
        IcebergTable table = IcebergTable.builder()
                .setSrTableName("t_ident")
                .setCatalogName(CATALOG_NAME)
                .setCatalogDBName("db")
                .setCatalogTableName("t_ident")
                .setFullSchema(IcebergApiConverter.toFullSchemas(schema))
                .setNativeTable(create(schema, PartitionSpec.unpartitioned(), "t_ident", 2))
                .build();
        table.getNativeTable().updateProperties().set("identifier-fields", "stale").commit();

        String createSql = AstToStringBuilder.getExternalCatalogTableDdlStmt(table);
        Assertions.assertTrue(createSql.contains("\"identifier-fields\" = \"id,region\""), createSql);
        Assertions.assertFalse(createSql.contains("stale"), createSql);
    }

    @Test
    public void testShowCreateTableOmitsNestedIdentifierFields() {
        Schema schema = new Schema(List.of(required(1, "id", Types.LongType.get()),
                required(2, "key", Types.StructType.of(required(3, "kid", Types.LongType.get())))), Set.of(1, 3));
        Assertions.assertNull(IcebergApiConverter.toIdentifierFieldsProperty(schema));
    }

    @Test
    public void testShowCreateTableOmitsIdentifierFieldsWithComma() {
        Schema schema = new Schema(List.of(required(1, "id", Types.LongType.get()),
                required(2, "a,b", Types.LongType.get())), Set.of(1, 2));
        Assertions.assertNull(IcebergApiConverter.toIdentifierFieldsProperty(schema));
        // also when a,b resolve to other columns
        schema = new Schema(List.of(required(1, "a", Types.LongType.get()), required(2, "b", Types.LongType.get()),
                required(3, "a,b", Types.LongType.get())), Set.of(3));
        Assertions.assertNull(IcebergApiConverter.toIdentifierFieldsProperty(schema));
    }

    @Test
    public void testShowCreateTableOmitsIdentifierFieldsThatResolveElsewhere() {
        // CREATE trims names and matches case-insensitively, so these would resolve to the other column
        Schema schema = new Schema(List.of(required(1, "id", Types.LongType.get()),
                required(2, " id", Types.LongType.get())), Set.of(2));
        Assertions.assertNull(IcebergApiConverter.toIdentifierFieldsProperty(schema));
        schema = new Schema(List.of(required(1, "id", Types.LongType.get()),
                required(2, "ID", Types.LongType.get())), Set.of(2));
        Assertions.assertNull(IcebergApiConverter.toIdentifierFieldsProperty(schema));
    }

    // RB-1253: V1 keeps a removed partition field as a void field, so its source column can then be dropped. The
    // sink shuffle skips that field, and the commit parses a partition path that leaves it out.
    @Test
    public void testInsertIntoV1TableWithVoidFieldWhoseSourceIsDropped() throws Exception {
        UtFrameUtils.createMinStarRocksCluster(); // the shuffle looks up the builtin __iceberg_transform_* functions
        Schema schema = new Schema(required(1, "id", Types.IntegerType.get()),
                required(2, "c", Types.StringType.get()),
                required(3, "ts", Types.TimestampType.withoutZone()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("c").day("ts").build();
        TestTables.TestTable nativeTable = create(schema, spec, "void_dropped_source", 1);
        nativeTable.updateSpec().removeField("c").commit();
        nativeTable.updateSchema().deleteColumn("c").commit();

        IcebergTable table = new IcebergTable(1, "t", "catalog", "resource", "db", "t", "",
                IcebergApiConverter.toFullSchemas(nativeTable.schema()), nativeTable, Maps.newHashMap());
        ColumnRefFactory factory = new ColumnRefFactory();
        List<ColumnRefOperator> outputColumns = new ArrayList<>();
        for (Column column : table.getFullSchema()) {
            outputColumns.add(factory.create(column.getName(), column.getType(), column.isAllowNull()));
        }
        ConnectorSinkShuffleSpec.PreOptimizeResult result = new IcebergSinkShuffleSpec(table).prepare(null,
                outputColumns, factory, OptExpression.create(new LogicalValuesOperator(outputColumns)),
                new ColumnRefSet(outputColumns));
        // shuffled on day(ts) only
        Assertions.assertEquals(1, result.partitionColumnIDs.size());
        ScalarOperator shuffleColumn = ((LogicalProjectOperator) result.root.getOp()).getColumnRefMap()
                .get(factory.getColumnRef(result.partitionColumnIDs.get(0)));
        Assertions.assertEquals("__iceberg_transform_day", ((CallOperator) shuffleColumn).getFnName());

        // the sink writes no segment for the void field; it stays null
        IcebergPartitionData partition =
                IcebergPartitionData.partitionDataFromPath("ts_day=2026-01-03", "0", nativeTable.spec());
        Assertions.assertNull(partition.get(0, Object.class));
        Assertions.assertEquals((int) LocalDateTime.of(2026, 1, 3, 0, 0).toLocalDate().toEpochDay(),
                partition.get(1, Integer.class));
        // a field that is not void must still be in the path
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> IcebergPartitionData.partitionDataFromPath("ts_day=2026-01-03", "0", spec));
    }
}
