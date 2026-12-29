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

package com.starrocks.connector.paimon;

import com.google.common.collect.Lists;
import com.google.common.util.concurrent.MoreExecutors;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionName;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.PaimonView;
import com.starrocks.catalog.Table;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.VectorIndexParams;
import com.starrocks.common.proc.ExternalSchemaProcNode;
import com.starrocks.common.proc.ProcResult;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.tvr.TvrTableDelta;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.ConnectorProperties;
import com.starrocks.connector.ConnectorTableVersion;
import com.starrocks.connector.ConnectorType;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.PointerType;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.ConnectorTableMetadataProcessor;
import com.starrocks.connector.paimon.PaimonGlobalIndexCollectJob.CollectedIndex;
import com.starrocks.connector.paimon.PaimonGlobalIndexPlanInfo.Reason;
import com.starrocks.connector.paimon.PaimonGlobalIndexPlanInfo.Result;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.credential.CloudType;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.PaimonScanNode;
import com.starrocks.planner.PlanNodeId;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.VariableMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.sql.analyzer.AstToStringBuilder;
import com.starrocks.sql.analyzer.SetStmtAnalyzer;
import com.starrocks.sql.ast.ColWithComment;
import com.starrocks.sql.ast.CreateViewStmt;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.sql.ast.KeyPartitionRef;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.SetType;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TruncateTablePartitionStmt;
import com.starrocks.sql.ast.TruncateTableStmt;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.logical.LogicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.transformation.ExternalScanPartitionPruneRule;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsDeadline;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.system.Frontend;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.type.ArrayType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import mockit.Verifications;
import org.apache.commons.io.FileUtils;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.CachingCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.DataEvolutionBatchScan;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexBuilder;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.ColStats;
import org.apache.paimon.stats.Statistics;
import org.apache.paimon.table.FallbackReadFileStoreTable.FallbackDataSplit;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.system.ManifestsTable;
import org.apache.paimon.table.system.SnapshotsTable;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BooleanType;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.paimon.utils.SerializationUtils;
import org.apache.paimon.utils.SnapshotManager;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.nio.file.Files;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static com.starrocks.catalog.Table.TableType.PAIMON_VIEW;
import static com.starrocks.type.IntegerType.INT;
import static com.starrocks.type.VarcharType.VARCHAR;
import static org.apache.paimon.io.DataFileMeta.DUMMY_LEVEL;
import static org.apache.paimon.io.DataFileMeta.EMPTY_MAX_KEY;
import static org.apache.paimon.io.DataFileMeta.EMPTY_MIN_KEY;
import static org.apache.paimon.stats.SimpleStats.EMPTY_STATS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PaimonMetadataTest {
    @Mocked
    Catalog paimonNativeCatalog;
    @Mocked
    org.apache.paimon.table.Table nativeTable;
    private PaimonMetadata metadata;
    private final List<DataSplit> splits = new ArrayList<>();

    private static ConnectContext connectContext;
    private static OptimizerContext optimizerContext;
    private static ColumnRefFactory columnRefFactory;

    @BeforeEach
    public void setUp() {
        this.metadata = new PaimonMetadata("paimon_catalog", new HdfsEnvironment(), paimonNativeCatalog,
                new ConnectorProperties(ConnectorType.PAIMON));

        BinaryRow row1 = new BinaryRow(2);
        BinaryRowWriter writer = new BinaryRowWriter(row1, 10);
        writer.writeInt(0, 2000);
        writer.writeInt(1, 4444);
        writer.complete();

        BinaryRow row2 = new BinaryRow(2);
        writer = new BinaryRowWriter(row2, 10);
        writer.writeInt(0, 3000);
        writer.writeInt(1, 5555);
        writer.complete();
        List<DataFileMeta> meta1 = new ArrayList<>();
        meta1.add(DataFileMeta.create("file1", 100L, 200L, EMPTY_MIN_KEY, EMPTY_MAX_KEY,
                EMPTY_STATS, EMPTY_STATS, 100L, 200L, 1L, DUMMY_LEVEL, 0L, null, null, null, null, null));
        meta1.add(DataFileMeta.create("file2", 100L, 300L, EMPTY_MIN_KEY, EMPTY_MAX_KEY,
                EMPTY_STATS, EMPTY_STATS, 100L, 300L, 1L, DUMMY_LEVEL, 0L, null, null, null, null, null));

        List<DataFileMeta> meta2 = new ArrayList<>();
        meta2.add(DataFileMeta.create("file3", 100L, 400L, EMPTY_MIN_KEY, EMPTY_MAX_KEY,
                EMPTY_STATS, EMPTY_STATS, 100L, 400L, 1L, DUMMY_LEVEL, 0L, null, null, null, null, null));
        this.splits.add(DataSplit.builder().withSnapshot(1L).withPartition(row1).withBucket(1)
                .withBucketPath("not used").withDataFiles(meta1).isStreaming(false).build());
        this.splits.add(DataSplit.builder().withSnapshot(1L).withPartition(row2).withBucket(1)
                .withBucketPath("not used").withDataFiles(meta2).isStreaming(false).build());

        connectContext = UtFrameUtils.createDefaultCtx();
        columnRefFactory = new ColumnRefFactory();
        optimizerContext = OptimizerFactory.mockContext(connectContext, columnRefFactory);
    }

    @Test
    public void testRowCount() {
        long rowCount = metadata.getRowCount(splits);
        assertEquals(900, rowCount);
    }

    @Test
    public void testGetTable(@Mocked FileStoreTable paimonNativeTable) throws Catalog.TableNotExistException, AnalysisException {
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(1, "col2", new IntType(false)));
        fields.add(new DataField(2, "col3", new DoubleType(true)));
        new Expectations() {
            {
                paimonNativeCatalog.getTable((Identifier) any);
                result = paimonNativeTable;
                paimonNativeTable.rowType().getFields();
                result = fields;
                paimonNativeTable.partitionKeys();
                result = new ArrayList<>(Collections.singleton("col1"));
                paimonNativeTable.location().toString();
                result = "hdfs://127.0.0.1:10000/paimon";
                paimonNativeTable.primaryKeys();
                result = List.of("col2");
                paimonNativeTable.uuid();
                result = "fake_uuid";
            }
        };
        com.starrocks.catalog.Table table = metadata.getTable(connectContext, "db1", "tbl1");
        PaimonTable paimonTable = (PaimonTable) table;
        org.junit.jupiter.api.Assertions.assertTrue(metadata.tableExists(connectContext, "db1", "tbl1"));
        assertEquals("db1", paimonTable.getCatalogDBName());
        assertEquals("tbl1", paimonTable.getCatalogTableName());
        assertEquals("CREATE TABLE `tbl1` (\n" +
                        "  `col2` int(11) DEFAULT NULL,\n" +
                        "  `col3` double DEFAULT NULL\n" +
                        ")\n" +
                        "PRIMARY KEY (`col2`)\n" +
                        "PARTITION BY (col1);",
                AstToStringBuilder.getExternalCatalogTableDdlStmt(paimonTable));
        assertEquals(Lists.newArrayList("col1"), paimonTable.getPartitionColumnNames());
        assertEquals("hdfs://127.0.0.1:10000/paimon", paimonTable.getTableLocation());
        assertEquals(IntegerType.INT, paimonTable.getBaseSchema().get(0).getType());
        org.junit.jupiter.api.Assertions.assertTrue(paimonTable.getBaseSchema().get(0).isAllowNull());
        assertEquals(FloatType.DOUBLE, paimonTable.getBaseSchema().get(1).getType());
        org.junit.jupiter.api.Assertions.assertTrue(paimonTable.getBaseSchema().get(1).isAllowNull());
        assertEquals("paimon_catalog", paimonTable.getCatalogName());
        assertEquals("paimon_catalog.db1.tbl1.fake_uuid", paimonTable.getUUID());

        // Verify DESC shows primary key
        ExternalSchemaProcNode descNode = new ExternalSchemaProcNode(paimonTable);
        ProcResult descResult = descNode.fetchResult();
        List<List<String>> rows = descResult.getRows();
        assertEquals("true", rows.get(0).get(3));
        assertEquals("false", rows.get(1).get(3));
    }

    @Test
    public void testGetDatabaseDoesNotExist() throws Exception {
        String dbName = "nonexistentDb";
        new Expectations() {
            {
                paimonNativeCatalog.getDatabase(dbName);
                result = new Catalog.DatabaseNotExistException("Database does not exist");
            }
        };
        org.junit.jupiter.api.Assertions.assertNull(metadata.getDb(connectContext, "nonexistentDb"));
    }

    @Test
    public void testGetTableDoesNotExist() throws Exception {
        Identifier identifier = new Identifier("nonexistentDb", "nonexistentTbl");
        new Expectations() {
            {
                paimonNativeCatalog.getTable(identifier);
                result = new Catalog.TableNotExistException(identifier);
                paimonNativeCatalog.getView(identifier);
                result = new Catalog.ViewNotExistException(identifier);
            }
        };
        org.junit.jupiter.api.Assertions.assertFalse(metadata.tableExists(connectContext, "nonexistentDb", "nonexistentTbl"));
        org.junit.jupiter.api.Assertions.assertNull(metadata.getTable(connectContext, "nonexistentDb", "nonexistentTbl"));
    }

    @Test
    public void testMissingSystemTableDoesNotResolveToView() throws Exception {
        Identifier identifier = Identifier.create("db", "orders$schemas");
        new Expectations() {
            {
                paimonNativeCatalog.getTable(identifier);
                result = new Catalog.TableNotExistException(identifier);
                paimonNativeCatalog.getView(identifier);
                times = 0;
            }
        };
        assertNull(metadata.getTable(connectContext, "db", "orders$schemas"));
    }

    @Test
    public void testGetSystemTable(@Mocked ManifestsTable paimonSystemTable,
                                   @Mocked ReadBuilder readBuilder,
                                   @Mocked InnerTableScan scan) throws Exception {
        new Expectations() {
            {
                paimonNativeCatalog.getTable((Identifier) any);
                result = paimonSystemTable;
                paimonSystemTable.latestSnapshot();
                result = new Exception("Readonly Table tbl1$manifests does not support currentSnapshot.");
                // according to PaimonMetadata::getTableVersionRange，the snapshot id of system table is -1L,
                // so the above paimonSystemTable.latestSnapshotId() would not be called.
                minTimes = 0;
                paimonSystemTable.newReadBuilder();
                result = readBuilder;
                readBuilder.withFilter((List<Predicate>) any).withProjection((int[]) any).newScan();
                result = scan;
            }
        };
        PaimonTable paimonTable = (PaimonTable) metadata.getTable(connectContext, "db1", "tbl1$manifests");
        List<String> requiredNames = Lists.newArrayList("file_name", "file_size");
        List<RemoteFileInfo> result =
                metadata.getRemoteFiles(paimonTable, GetRemoteFilesParams.newBuilder().setFieldNames(requiredNames)
                        .setTableVersionRange(TvrTableSnapshot.of(Optional.of(-1L))).build());
        assertEquals(1, result.size());
    }

    @Test
    public void testListPartitionNames(@Mocked FileStoreTable mockPaimonTable)
            throws Catalog.TableNotExistException {
        List<String> partitionNames = Lists.newArrayList("year", "month");
        RowType partitionRowType = new RowType(
                Arrays.asList(
                        new DataField(0, "year", SerializationUtils.newStringType(false)),
                        new DataField(1, "month", SerializationUtils.newStringType(false))
                ));
        Identifier tblIdentifier = new Identifier("db1", "tbl1");
        org.apache.paimon.partition.Partition partition1 = new Partition(Map.of("year", "2020", "month", "1"),
                100L, 1L, 1L, 1741327322000L, 1, true);
        org.apache.paimon.partition.Partition partition2 = new Partition(Map.of("year", "2020", "month", "2"),
                100L, 1L, 1L, 1741327322000L, 1, true);

        new Expectations() {
            {
                paimonNativeCatalog.getTable(tblIdentifier);
                result = mockPaimonTable;
                mockPaimonTable.partitionKeys();
                result = partitionNames;
                mockPaimonTable.rowType();
                result = partitionRowType;
                paimonNativeCatalog.listPartitions(tblIdentifier);
                result = Arrays.asList(partition1, partition2);
            }
        };
        List<String> result = metadata.listPartitionNames("db1", "tbl1", ConnectorMetadataRequestContext.DEFAULT);
        assertEquals(2, result.size());
        List<String> expectations = Lists.newArrayList("year=2020/month=1", "year=2020/month=2");
        Assertions.assertThat(result).hasSameElementsAs(expectations);
        Config.enable_paimon_refresh_manifest_files = true;
        metadata.refreshTable("db1", metadata.getTable(connectContext, "db1", "tbl1"), new ArrayList<>(), false);
        metadata.refreshTable("db1", metadata.getTable(connectContext, "db1", "tbl1"), expectations, false);

    }

    @Test
    public void testListPartitionNamesWithDateNullPartition(@Mocked FileStoreTable mockPaimonTable)
            throws Catalog.TableNotExistException {
        List<String> partitionNames = Lists.newArrayList("dt");
        RowType partitionRowType = new RowType(
                Arrays.asList(new DataField(0, "dt", new org.apache.paimon.types.DateType(true))));
        Identifier tblIdentifier = new Identifier("db1", "tbl_date_null");
        org.apache.paimon.partition.Partition partitionDate = new Partition(
                Map.of("dt", "19723"), 100L, 1L, 1L, 1741327322000L, 1, true);
        org.apache.paimon.partition.Partition partitionNull = new Partition(
                Map.of("dt", "__DEFAULT_PARTITION__"), 50L, 1L, 1L, 1741327322000L, 1, true);

        new Expectations() {
            {
                paimonNativeCatalog.getTable(tblIdentifier);
                result = mockPaimonTable;
                mockPaimonTable.partitionKeys();
                result = partitionNames;
                mockPaimonTable.rowType();
                result = partitionRowType;
                paimonNativeCatalog.listPartitions(tblIdentifier);
                result = Arrays.asList(partitionDate, partitionNull);
            }
        };
        List<String> result = metadata.listPartitionNames("db1", "tbl_date_null",
                ConnectorMetadataRequestContext.DEFAULT);
        assertEquals(2, result.size());
        Assertions.assertThat(result).hasSameElementsAs(
                Lists.newArrayList("dt=2024-01-01", "dt=__DEFAULT_PARTITION__"));
    }

    private static CachingPaimonCatalog newCachingCatalog(Catalog wrapped) {
        Options options = new Options();
        // default max-num is 0, i.e. no partition cache at all
        options.set(CatalogOptions.CACHE_PARTITION_MAX_NUM, 1000L);
        // inline executor: the queued refresh runs before maybeRefreshAsync returns
        return newCachingCatalog(wrapped, 60L);
    }

    private static CachingPaimonCatalog newCachingCatalog(Catalog wrapped, long refreshIntervalSec) {
        Options options = new Options();
        options.set(CatalogOptions.CACHE_PARTITION_MAX_NUM, 1000L);
        // inline executor: the queued refresh runs before maybeRefreshAsync returns
        return new CachingPaimonCatalog("paimon_catalog", wrapped, options,
                MoreExecutors.newDirectExecutorService(), refreshIntervalSec);
    }

    @Test
    public void testAccessQueuesRefresh(@Mocked FileStoreTable paimonTable,
                                        @Mocked SnapshotManager snapshotManager) throws Exception {
        Identifier id = new Identifier("db", "tbl");
        new Expectations() {
            {
                paimonNativeCatalog.getTable(id);
                result = paimonTable;
                paimonTable.snapshotManager();
                result = snapshotManager;
                snapshotManager.latestSnapshotId();
                result = 6L;
            }
        };
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog);

        // the access itself queues the refresh, no caller has to ask for it
        cachingCatalog.getTable(id);
        assertEquals(CachingPaimonCatalog.revision(6L, -1L), cachingCatalog.getLastRefreshedRevision().get(id));
    }

    @Test
    public void testRefreshQueueHonorsMinInterval(@Mocked FileStoreTable paimonTable,
                                                  @Mocked SnapshotManager snapshotManager) throws Exception {
        Identifier id = new Identifier("db", "tbl");
        new Expectations() {
            {
                paimonNativeCatalog.getTable(id);
                result = paimonTable;
                paimonTable.snapshotManager();
                result = snapshotManager;
                snapshotManager.latestSnapshotId();
                returns(5L, 9L);
            }
        };
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog, 3600L);

        // the first access refreshes and stamps the time
        cachingCatalog.getTable(id);
        assertEquals(CachingPaimonCatalog.revision(5L, -1L), cachingCatalog.getLastRefreshedRevision().get(id));

        // within the interval further accesses leave the lake alone, the daemon still covers it:
        // had a refresh run, the revision would have moved to the lake's snapshot 9
        cachingCatalog.getTable(id);
        cachingCatalog.getTable(id);
        assertEquals(CachingPaimonCatalog.revision(5L, -1L), cachingCatalog.getLastRefreshedRevision().get(id));
    }

    @Test
    public void testRefreshQueueOffWhenIntervalNotPositive(@Mocked FileStoreTable paimonTable,
                                                           @Mocked SnapshotManager snapshotManager) throws Exception {
        Identifier id = new Identifier("db", "tbl");
        new Expectations() {
            {
                paimonNativeCatalog.getTable(id);
                result = paimonTable;
                paimonTable.snapshotManager();
                result = snapshotManager;
                minTimes = 0;
                snapshotManager.latestSnapshotId();
                result = 6L;
                minTimes = 0;
            }
        };
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog, 0L);

        cachingCatalog.getTable(id);
        assertTrue(cachingCatalog.getLastRefreshedRevision().isEmpty());
    }

    @Test
    public void testRefreshQueueSkipsSystemAndBranchTables(@Mocked FileStoreTable paimonTable,
                                                           @Mocked SnapshotManager snapshotManager) throws Exception {
        new Expectations() {
            {
                paimonNativeCatalog.getTable((Identifier) any);
                result = paimonTable;
                paimonTable.snapshotManager();
                result = snapshotManager;
                minTimes = 0;
                snapshotManager.latestSnapshotId();
                result = 6L;
                minTimes = 0;
            }
        };
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog);

        // a branch pins a fixed version, it never goes stale
        Identifier branch = new Identifier("db", "tbl$branch_dev");
        cachingCatalog.getTable(branch);
        assertNull(cachingCatalog.getLastRefreshedRevision().get(branch));

        // a system table has no snapshot of its own; the base table it reads through still counts
        Identifier system = new Identifier("db", "tbl$snapshots");
        cachingCatalog.getTable(system);
        assertNull(cachingCatalog.getLastRefreshedRevision().get(system));
    }

    @Test
    public void testBackgroundRefreshChangedTable(@Mocked FileStoreTable paimonTable,
                                                  @Mocked SnapshotManager snapshotManager) throws Exception {
        Identifier id = new Identifier("db", "tbl");
        new Expectations() {
            {
                paimonNativeCatalog.getTable(id);
                result = paimonTable;
                paimonTable.snapshotManager();
                result = snapshotManager;
                snapshotManager.latestSnapshotId();
                result = 5L;
            }
        };
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog);
        cachingCatalog.getTable(id);
        ConnectorTableMetadataProcessor processor = new ConnectorTableMetadataProcessor();
        processor.registerPaimonCatalog("paimon_catalog", cachingCatalog);
        processor.refreshPaimonCachingCatalog();
        assertEquals(CachingPaimonCatalog.revision(5L, -1L), cachingCatalog.getLastRefreshedRevision().get(id));
        // dropped and reloaded by the refresh
        assertEquals(1, cachingCatalog.estimatedCacheSizes().tableCacheSize());
    }

    @Test
    public void testBackgroundRefreshSkipsUnchangedSnapshot(@Mocked FileStoreTable paimonTable,
                                                            @Mocked SnapshotManager snapshotManager) throws Exception {
        Identifier id = new Identifier("db", "tbl");
        new Expectations() {
            {
                paimonNativeCatalog.getTable(id);
                result = paimonTable;
                paimonTable.snapshotManager();
                result = snapshotManager;
                snapshotManager.latestSnapshotId();
                result = 5L;
            }
        };
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog);
        cachingCatalog.getTable(id);
        cachingCatalog.getLastRefreshedRevision().put(id, CachingPaimonCatalog.revision(5L, -1L));
        cachingCatalog.refreshCatalog();
        // the cached entry survived the round
        assertEquals(1, cachingCatalog.estimatedCacheSizes().tableCacheSize());
    }

    @Test
    public void testBackgroundRefreshOnSchemaOnlyChange(@Mocked FileStoreTable paimonTable,
                                                        @Mocked SnapshotManager snapshotManager,
                                                        @Mocked SchemaManager schemaManager,
                                                        @Mocked TableSchema tableSchema) throws Exception {
        Identifier id = new Identifier("db", "tbl");
        new Expectations() {
            {
                paimonNativeCatalog.getTable(id);
                result = paimonTable;
                paimonTable.snapshotManager();
                result = snapshotManager;
                snapshotManager.latestSnapshotId();
                result = 5L;
                paimonTable.schemaManager();
                result = schemaManager;
                schemaManager.latest();
                result = java.util.Optional.of(tableSchema);
                tableSchema.id();
                result = 2L;
            }
        };
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog);
        cachingCatalog.getTable(id);
        cachingCatalog.getLastRefreshedRevision().put(id, CachingPaimonCatalog.revision(5L, 1L));
        // schema id moved, snapshot did not: still a change
        cachingCatalog.refreshCatalog();
        assertEquals(CachingPaimonCatalog.revision(5L, 2L), cachingCatalog.getLastRefreshedRevision().get(id));
        // dropped and reloaded by the refresh
        assertEquals(1, cachingCatalog.estimatedCacheSizes().tableCacheSize());
    }

    @Test
    public void testBackgroundRefreshSkipsNonDataTable(@Mocked FormatTable formatTable) throws Exception {
        Identifier id = new Identifier("db", "format_tbl");
        new Expectations() {
            {
                paimonNativeCatalog.getTable(id);
                result = formatTable;
            }
        };
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog);
        cachingCatalog.getTable(id);
        cachingCatalog.refreshCatalog();
        assertTrue(cachingCatalog.getLastRefreshedRevision().isEmpty());
        // the cached entry survived the round
        assertEquals(1, cachingCatalog.estimatedCacheSizes().tableCacheSize());
    }

    @Test
    public void testBackgroundRefreshEvictsIdleTable() {
        Identifier id = new Identifier("db", "tbl");
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog);
        long idleWindowSec = Config.background_refresh_metadata_time_secs_since_last_access_secs;
        cachingCatalog.getTableLatestAccessTime().put(id, System.currentTimeMillis() - (idleWindowSec + 10) * 1000);
        cachingCatalog.getLastRefreshedRevision().put(id, CachingPaimonCatalog.revision(5L, 1L));
        cachingCatalog.refreshCatalog();
        assertTrue(cachingCatalog.getTableLatestAccessTime().isEmpty());
        assertTrue(cachingCatalog.getLastRefreshedRevision().isEmpty());
    }

    @Test
    public void testBackgroundRefreshEvictsTableOnFailure(@Mocked FileStoreTable paimonTable,
                                                          @Mocked SnapshotManager snapshotManager,
                                                          @Mocked SchemaManager schemaManager,
                                                          @Mocked TableSchema tableSchema) throws Exception {
        Identifier id = new Identifier("db", "object_tbl");
        new Expectations() {
            {
                paimonNativeCatalog.getTable(id);
                result = paimonTable;
                paimonTable.snapshotManager();
                result = snapshotManager;
                snapshotManager.latestSnapshotId();
                result = 5L;
                paimonTable.schemaManager();
                result = schemaManager;
                schemaManager.latest();
                result = java.util.Optional.of(tableSchema);
                tableSchema.id();
                result = 0L;
                // refreshPartitions delegates down to listPartitions
                paimonNativeCatalog.listPartitions(id);
                result = new ClassCastException(
                        "class org.apache.paimon.table.object.ObjectTableImpl cannot be cast to " +
                                "class org.apache.paimon.table.FileStoreTable");
            }
        };
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog);
        cachingCatalog.getTable(id);
        // must not throw: the table is evicted instead
        cachingCatalog.refreshCatalog();
        assertTrue(cachingCatalog.getTableLatestAccessTime().isEmpty());
        assertTrue(cachingCatalog.getLastRefreshedRevision().isEmpty());
    }

    @Test
    public void testManualRefreshTableReachesPartitionCache(@Mocked FileStoreTable paimonNativeTable) throws Exception {
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(1, "col2", new IntType(false)));
        new Expectations() {
            {
                paimonNativeCatalog.getTable((Identifier) any);
                result = paimonNativeTable;
                paimonNativeTable.rowType().getFields();
                result = fields;
            }
        };
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog);
        PaimonMetadata newMetadata = new PaimonMetadata("paimon_catalog", new HdfsEnvironment(), cachingCatalog,
                new ConnectorProperties(ConnectorType.PAIMON));
        com.starrocks.catalog.Table table = newMetadata.getTable(connectContext, "db1", "tbl1");
        newMetadata.refreshTable("db1", table, new ArrayList<>(), false);
        // REFRESH EXTERNAL TABLE must reach the partition cache
        new Verifications() {
            {
                paimonNativeCatalog.listPartitions(new Identifier("db1", "tbl1"));
                minTimes = 1;
            }
        };
    }

    @Test
    public void testInvalidateTableKeepsAccessTime() {
        Identifier id = new Identifier("db", "tbl");
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog);
        cachingCatalog.getTableLatestAccessTime().put(id, System.currentTimeMillis());
        cachingCatalog.getLastRefreshedRevision().put(id, CachingPaimonCatalog.revision(5L, 1L));
        cachingCatalog.invalidateTable(id);
        // ledgers cleared, but the table stays in the refresh set
        assertTrue(cachingCatalog.getLastRefreshedRevision().isEmpty());
        assertEquals(1, cachingCatalog.getTableLatestAccessTime().size());
        assertEquals(0, cachingCatalog.estimatedCacheSizes().tableCacheSize());
    }

    @Test
    public void testBackgroundRefreshOnSnapshotRollback(@Mocked FileStoreTable paimonTable,
                                                        @Mocked SnapshotManager snapshotManager) throws Exception {
        Identifier id = new Identifier("db", "tbl");
        new Expectations() {
            {
                paimonNativeCatalog.getTable(id);
                result = paimonTable;
                paimonTable.snapshotManager();
                result = snapshotManager;
                snapshotManager.latestSnapshotId();
                result = 3L;
            }
        };
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog);
        cachingCatalog.getTable(id);
        cachingCatalog.getLastRefreshedRevision().put(id, CachingPaimonCatalog.revision(5L, -1L));
        // rollbackTo moves the snapshot backwards: still a change
        cachingCatalog.refreshCatalog();
        assertEquals(CachingPaimonCatalog.revision(3L, -1L), cachingCatalog.getLastRefreshedRevision().get(id));
        // dropped and reloaded by the refresh
        assertEquals(1, cachingCatalog.estimatedCacheSizes().tableCacheSize());
    }

    @Test
    public void testAccessTimeSkipsSystemAndBranchTables(@Mocked FileStoreTable paimonTable) throws Exception {
        new Expectations() {
            {
                paimonNativeCatalog.getTable((Identifier) any);
                result = paimonTable;
            }
        };
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog);
        // a branch reference pins a fixed version
        cachingCatalog.getTable(new Identifier("db", "tbl$branch_dev"));
        assertTrue(cachingCatalog.getTableLatestAccessTime().isEmpty());
        // a system table resolves through its base table, so the base table is what gets recorded
        cachingCatalog.getTable(new Identifier("db", "tbl$snapshots"));
        Assertions.assertThat(cachingCatalog.getTableLatestAccessTime().keySet())
                .containsExactly(new Identifier("db", "tbl"));
    }

    @Test
    public void testNegativeIdleWindowNeverEvicts(@Mocked FileStoreTable paimonTable,
                                                  @Mocked SnapshotManager snapshotManager) throws Exception {
        Identifier id = new Identifier("db", "tbl");
        new Expectations() {
            {
                paimonNativeCatalog.getTable(id);
                result = paimonTable;
                paimonTable.snapshotManager();
                result = snapshotManager;
                snapshotManager.latestSnapshotId();
                result = 5L;
            }
        };
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog);
        cachingCatalog.getTableLatestAccessTime().put(id, 0L);
        long saved = Config.background_refresh_metadata_time_secs_since_last_access_secs;
        Config.background_refresh_metadata_time_secs_since_last_access_secs = -1;
        try {
            cachingCatalog.refreshCatalog();
        } finally {
            Config.background_refresh_metadata_time_secs_since_last_access_secs = saved;
        }
        assertEquals(1, cachingCatalog.getTableLatestAccessTime().size());
        assertEquals(CachingPaimonCatalog.revision(5L, -1L), cachingCatalog.getLastRefreshedRevision().get(id));
    }

    @Test
    public void testBackgroundRefreshSkipsEmptyTable(@Mocked FileStoreTable paimonTable,
                                                     @Mocked SnapshotManager snapshotManager) throws Exception {
        Identifier id = new Identifier("db", "tbl");
        new Expectations() {
            {
                paimonNativeCatalog.getTable(id);
                result = paimonTable;
                paimonTable.snapshotManager();
                result = snapshotManager;
                snapshotManager.latestSnapshotId();
                result = null;
            }
        };
        CachingPaimonCatalog cachingCatalog = newCachingCatalog(paimonNativeCatalog);
        cachingCatalog.getTable(id);
        cachingCatalog.refreshCatalog();
        assertTrue(cachingCatalog.getLastRefreshedRevision().isEmpty());
        // the cached entry survived the round
        assertEquals(1, cachingCatalog.estimatedCacheSizes().tableCacheSize());
    }

    @Test
    public void testBackgroundRefreshLifecycleWithRealCatalog() throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("tmp_");
        Options catalogOptions = new Options();
        catalogOptions.setString(CatalogOptions.WAREHOUSE.key(), tmpDir.toString());
        // mirror PaimonConnector: without it the partition cache is disabled (default max-num is 0)
        catalogOptions.setString("cache.partition.max-num", "1000");
        CatalogContext context = CatalogContext.create(catalogOptions);
        // same chain PaimonConnector builds
        Catalog unwrapped = CatalogFactory.createUnwrappedCatalog(context, CatalogFactory.class.getClassLoader());
        CachingPaimonCatalog realCatalog = new CachingPaimonCatalog("paimon_catalog", unwrapped, catalogOptions,
                MoreExecutors.newDirectExecutorService(), 60L);

        realCatalog.createDatabase("test_db", true);
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.partitionKeys("dt");
        schemaBuilder.column("dt", DataTypes.STRING());
        schemaBuilder.column("user", DataTypes.STRING());
        Options options = new Options();
        options.set(CoreOptions.BUCKET, 2);
        options.set(CoreOptions.BUCKET_KEY, "user");
        schemaBuilder.options(options.toMap());
        Identifier id = Identifier.create("test_db", "test_tbl");
        realCatalog.createTable(id, schemaBuilder.build(), true);
        org.apache.paimon.table.Table table = realCatalog.getTable(id);

        // snapshot 1: partition dt=1
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite()) {
            write.write(GenericRow.of(BinaryString.fromString("1"), BinaryString.fromString("u1")));
            try (BatchTableCommit commit = writeBuilder.newCommit()) {
                commit.commit(write.prepareCommit());
            }
        }

        CachingPaimonCatalog cachingCatalog = realCatalog;
        cachingCatalog.getTable(id);
        cachingCatalog.refreshCatalog();
        assertEquals(CachingPaimonCatalog.revision(1L, 0L), cachingCatalog.getLastRefreshedRevision().get(id));
        assertEquals(1, cachingCatalog.listPartitions(id).size());

        // snapshot 2: new partition dt=2
        writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite()) {
            write.write(GenericRow.of(BinaryString.fromString("2"), BinaryString.fromString("u1")));
            try (BatchTableCommit commit = writeBuilder.newCommit()) {
                commit.commit(write.prepareCommit());
            }
        }
        // our cache still serves the old list, the lake already has two
        assertEquals(1, cachingCatalog.listPartitions(id).size());
        assertEquals(2, unwrapped.listPartitions(id).size());
        cachingCatalog.refreshCatalog();
        assertEquals(CachingPaimonCatalog.revision(2L, 0L), cachingCatalog.getLastRefreshedRevision().get(id));
        assertEquals(2, cachingCatalog.listPartitions(id).size());

        // no write: the ledger stays put
        cachingCatalog.refreshCatalog();
        assertEquals(CachingPaimonCatalog.revision(2L, 0L), cachingCatalog.getLastRefreshedRevision().get(id));
    }

    @Test
    public void testGetRemoteFiles(@Mocked FileStoreTable paimonNativeTable,
                                   @Mocked ReadBuilder readBuilder,
                                   @Mocked InnerTableScan scan)
            throws Catalog.TableNotExistException {
        new Expectations() {
            {
                paimonNativeCatalog.getTable((Identifier) any);
                result = paimonNativeTable;
                paimonNativeTable.newReadBuilder();
                result = readBuilder;
                readBuilder.withFilter((List<Predicate>) any).withProjection((int[]) any).newScan().plan().splits();
                result = splits;
                readBuilder.newScan();
                result = scan;
            }
        };
        PaimonTable paimonTable = (PaimonTable) metadata.getTable(connectContext, "db1", "tbl1");
        List<String> requiredNames = Lists.newArrayList("f2", "dt");
        // according to PaimonMetadata::getTableVersionRange, empty table's snapshot id is -1L.
        List<RemoteFileInfo> result =
                metadata.getRemoteFiles(paimonTable, GetRemoteFilesParams.newBuilder().setFieldNames(requiredNames)
                        .setTableVersionRange(TvrTableSnapshot.of(Optional.of(-1L))).build());
        assertEquals(1, result.size());
        assertEquals(1, result.get(0).getFiles().size());
        PaimonRemoteFileDesc desc = (PaimonRemoteFileDesc) result.get(0).getFiles().get(0);
        assertEquals(2, desc.getPaimonSplitsInfo().getPaimonSplits().size());
    }

    @Test
    public void testGetRemoteFileInfosWithLimit() throws Exception {

        java.nio.file.Path tmpDir = Files.createTempDirectory("tmp_");

        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())));

        catalog.createDatabase("test_db", true);

        // create schema
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.partitionKeys("create_date");
        schemaBuilder.column("create_date", DataTypes.STRING());
        schemaBuilder.column("user", DataTypes.STRING());
        schemaBuilder.column("record_time", DataTypes.STRING());

        Options options = new Options();
        options.set(CoreOptions.BUCKET, 2);
        options.set(CoreOptions.BUCKET_KEY, "user");
        schemaBuilder.options(options.toMap());

        Schema schema = schemaBuilder.build();

        // create table
        Identifier identifier = Identifier.create("test_db", "test_table");
        catalog.createTable(identifier, schema, true);

        // insert data
        org.apache.paimon.table.Table table = catalog.getTable(identifier);
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder().withOverwrite();
        BatchTableWrite write = writeBuilder.newWrite();

        DateTimeFormatter dateFormatter = DateTimeFormatter.ofPattern("yyyyMMdd");

        DateTimeFormatter dateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

        LocalDateTime now = LocalDateTime.now();
        GenericRow record1 = GenericRow.of(BinaryString.fromString(dateFormatter.format(now)),
                BinaryString.fromString("user_1"),
                BinaryString.fromString(dateTimeFormatter.format(now)));
        GenericRow record2 = GenericRow.of(BinaryString.fromString(dateFormatter.format(now)),
                BinaryString.fromString("user_2"),
                BinaryString.fromString(dateTimeFormatter.format(now)));

        now = now.minusDays(1);
        GenericRow record3 = GenericRow.of(BinaryString.fromString(dateFormatter.format(now)),
                BinaryString.fromString("user_1"),
                BinaryString.fromString(dateTimeFormatter.format(now)));
        GenericRow record4 = GenericRow.of(BinaryString.fromString(dateFormatter.format(now)),
                BinaryString.fromString("user_2"),
                BinaryString.fromString(dateTimeFormatter.format(now)));

        now = now.minusDays(1);
        GenericRow record5 = GenericRow.of(BinaryString.fromString(dateFormatter.format(now)),
                BinaryString.fromString("user_1"),
                BinaryString.fromString(dateTimeFormatter.format(now)));
        GenericRow record6 = GenericRow.of(BinaryString.fromString(dateFormatter.format(now)),
                BinaryString.fromString("user_2"),
                BinaryString.fromString(dateTimeFormatter.format(now)));

        write.write(record1);
        write.write(record2);
        write.write(record3);
        write.write(record4);
        write.write(record5);
        write.write(record6);

        List<CommitMessage> messages = write.prepareCommit();

        BatchTableCommit commit = writeBuilder.newCommit();
        commit.commit(messages);

        List<String> fieldNames = Lists.newArrayList("create_date", "user", "record_time");

        HdfsEnvironment environment = new HdfsEnvironment();
        ConnectorProperties properties = new ConnectorProperties(ConnectorType.PAIMON);

        // no predicate, limit 1
        PaimonMetadata metadata = new PaimonMetadata("paimon", environment, catalog, properties);
        // commit one batch data, so the latest snapshot id is 1L.
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder().setFieldNames(fieldNames).setLimit(1)
                .setTableVersionRange(TvrTableSnapshot.of(Optional.of(1L))).build();
        List<RemoteFileInfo> result = metadata.getRemoteFiles(metadata.getTable(connectContext, "test_db", "test_table"), params);
        assertEquals(1, result.size());
        assertEquals(1, result.get(0).getFiles().size());
        assertEquals(1, ((PaimonRemoteFileDesc) result.get(0).getFiles().get(0))
                .getPaimonSplitsInfo().getPaimonSplits().size());

        // no predicate, no limit
        metadata = new PaimonMetadata("paimon", environment, catalog, properties);
        params = GetRemoteFilesParams.newBuilder().setFieldNames(fieldNames).setLimit(-1)
                .setTableVersionRange(TvrTableSnapshot.of(Optional.of(1L))).build();
        result = metadata.getRemoteFiles(metadata.getTable(connectContext, "test_db", "test_table"), params);
        assertEquals(1, result.size());
        assertEquals(1, result.get(0).getFiles().size());
        assertEquals(6, ((PaimonRemoteFileDesc) result.get(0).getFiles().get(0))
                .getPaimonSplitsInfo().getPaimonSplits().size());

        ColumnRefOperator createDateColumn = new ColumnRefOperator(1, StringType.STRING, "create_date", false);
        ScalarOperator createDateEqualPredicate = new BinaryPredicateOperator(BinaryType.EQ, createDateColumn,
                ConstantOperator.createVarchar(dateFormatter.format(now)));

        // partition predicate, limit 1
        metadata = new PaimonMetadata("paimon", environment, catalog, properties);
        params = GetRemoteFilesParams.newBuilder().setFieldNames(fieldNames).setPredicate(createDateEqualPredicate)
                .setLimit(1).setTableVersionRange(TvrTableSnapshot.of(Optional.of(1L))).build();
        result = metadata.getRemoteFiles(metadata.getTable(connectContext, "test_db", "test_table"), params);
        assertEquals(1, result.size());
        assertEquals(1, result.get(0).getFiles().size());
        assertEquals(1, ((PaimonRemoteFileDesc) result.get(0).getFiles().get(0))
                .getPaimonSplitsInfo().getPaimonSplits().size());

        // partition predicate, no limit
        metadata = new PaimonMetadata("paimon", environment, catalog, properties);
        params = GetRemoteFilesParams.newBuilder().setFieldNames(fieldNames).setPredicate(createDateEqualPredicate)
                .setLimit(-1).setTableVersionRange(TvrTableSnapshot.of(Optional.of(1L))).build();
        result = metadata.getRemoteFiles(metadata.getTable(connectContext, "test_db", "test_table"), params);
        assertEquals(1, result.size());
        assertEquals(1, result.get(0).getFiles().size());
        assertEquals(2, ((PaimonRemoteFileDesc) result.get(0).getFiles().get(0))
                .getPaimonSplitsInfo().getPaimonSplits().size());

        ColumnRefOperator userColumn = new ColumnRefOperator(2, StringType.STRING, "user", false);
        ScalarOperator userEqualPredicate = new BinaryPredicateOperator(BinaryType.EQ, userColumn,
                ConstantOperator.createVarchar("user_1"));

        // none partition predicate, limit 1
        metadata = new PaimonMetadata("paimon", environment, catalog, properties);
        params = GetRemoteFilesParams.newBuilder().setFieldNames(fieldNames).setPredicate(userEqualPredicate)
                .setLimit(1).setTableVersionRange(TvrTableSnapshot.of(Optional.of(1L))).build();
        result = metadata.getRemoteFiles(metadata.getTable(connectContext, "test_db", "test_table"), params);
        assertEquals(1, result.size());
        assertEquals(1, result.get(0).getFiles().size());
        assertEquals(3, ((PaimonRemoteFileDesc) result.get(0).getFiles().get(0))
                .getPaimonSplitsInfo().getPaimonSplits().size());

        ScalarOperator createDateGreaterPredicate = new BinaryPredicateOperator(BinaryType.GT, createDateColumn,
                ConstantOperator.createVarchar(dateFormatter.format(now)));

        // partition and none partition predicate, limit 1
        metadata = new PaimonMetadata("paimon", environment, catalog, properties);
        params = GetRemoteFilesParams.newBuilder().setFieldNames(fieldNames)
                .setPredicate(Utils.compoundAnd(createDateGreaterPredicate, userEqualPredicate))
                .setLimit(1).setTableVersionRange(TvrTableSnapshot.of(Optional.of(1L))).build();
        result = metadata.getRemoteFiles(metadata.getTable(connectContext, "test_db", "test_table"), params);
        assertEquals(1, result.size());
        assertEquals(1, result.get(0).getFiles().size());
        assertEquals(2, ((PaimonRemoteFileDesc) result.get(0).getFiles().get(0))
                .getPaimonSplitsInfo().getPaimonSplits().size());

        Function coalesce = GlobalStateMgr.getCurrentState().getFunction(
                new Function(new FunctionName(FunctionSet.COALESCE),
                        Lists.newArrayList(VarcharType.VARCHAR, VarcharType.VARCHAR),
                        VarcharType.VARCHAR, false),
                Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);

        CallOperator createDateCoalesce = new CallOperator("coalesce", VarcharType.VARCHAR,
                List.of(createDateColumn, ConstantOperator.createVarchar("unknown")), coalesce);

        ScalarOperator createDateCoalescePredicate = new BinaryPredicateOperator(BinaryType.EQ, createDateCoalesce,
                ConstantOperator.createVarchar(dateFormatter.format(now)));

        // partition with function predicate, limit 1
        metadata = new PaimonMetadata("paimon", environment, catalog, properties);
        params = GetRemoteFilesParams.newBuilder().setFieldNames(fieldNames).setPredicate(createDateCoalescePredicate)
                .setLimit(1).setTableVersionRange(TvrTableSnapshot.of(Optional.of(1L))).build();
        result = metadata.getRemoteFiles(metadata.getTable(connectContext, "test_db", "test_table"), params);
        assertEquals(1, result.size());
        assertEquals(1, result.get(0).getFiles().size());
        // not converted, so no limit pruning; folded per partition value it keeps the 2 splits of one partition
        assertEquals(2, ((PaimonRemoteFileDesc) result.get(0).getFiles().get(0))
                .getPaimonSplitsInfo().getPaimonSplits().size());

        // partition LIKE that cannot be pushed down ('_' is a wildcard), limit 1: no limit pruning, otherwise
        // Paimon could return a split the BE filters out entirely while the matching ones are never scanned
        ScalarOperator createDateLikePredicate = new LikePredicateOperator(LikePredicateOperator.LikeType.LIKE,
                createDateColumn, ConstantOperator.createVarchar(dateFormatter.format(now).substring(0, 2) + "__%"));
        metadata = new PaimonMetadata("paimon", environment, catalog, properties);
        params = GetRemoteFilesParams.newBuilder().setFieldNames(fieldNames).setPredicate(createDateLikePredicate)
                .setLimit(1).setTableVersionRange(TvrTableSnapshot.of(Optional.of(1L))).build();
        result = metadata.getRemoteFiles(metadata.getTable(connectContext, "test_db", "test_table"), params);
        assertEquals(1, result.size());
        assertEquals(1, result.get(0).getFiles().size());
        assertEquals(6, ((PaimonRemoteFileDesc) result.get(0).getFiles().get(0))
                .getPaimonSplitsInfo().getPaimonSplits().size());

        // A supported prefix filter can prune by LIMIT. Compare against the unlimited plan over the
        // same real table so this exercises the SDK's withLimit behavior, not just converter output.
        ScalarOperator startsWith = new CallOperator("starts_with", com.starrocks.type.BooleanType.BOOLEAN,
                List.of(createDateColumn, ConstantOperator.createVarchar(dateFormatter.format(now).substring(0, 2))));
        for (long limit : List.of(1L, -1L)) {
            metadata = new PaimonMetadata("paimon", environment, catalog, properties);
            params = GetRemoteFilesParams.newBuilder().setFieldNames(fieldNames).setPredicate(startsWith)
                    .setLimit(limit).setTableVersionRange(TvrTableSnapshot.of(Optional.of(1L))).build();
            result = metadata.getRemoteFiles(metadata.getTable(connectContext, "test_db", "test_table"), params);
            PaimonSplitsInfo info = ((PaimonRemoteFileDesc) result.get(0).getFiles().get(0)).getPaimonSplitsInfo();
            assertEquals(limit == 1 ? 1 : 6, info.getPaimonSplits().size());
            assertEquals(1, info.getPredicate().size());
        }

        // An unresolved literal CAST must remain residual. Pushing LIMIT before evaluating it could select
        // only a nonmatching partition. The residual evaluator can still prune to the two matching splits.
        ScalarOperator castLiteralPredicate = new BinaryPredicateOperator(BinaryType.EQ, createDateColumn,
                new CastOperator(VarcharType.VARCHAR, ConstantOperator.createVarchar(dateFormatter.format(now))));
        metadata = new PaimonMetadata("paimon", environment, catalog, properties);
        params = GetRemoteFilesParams.newBuilder().setFieldNames(fieldNames).setPredicate(castLiteralPredicate)
                .setLimit(1).setTableVersionRange(TvrTableSnapshot.of(Optional.of(1L))).build();
        result = metadata.getRemoteFiles(metadata.getTable(connectContext, "test_db", "test_table"), params);
        PaimonSplitsInfo castSplits = ((PaimonRemoteFileDesc) result.get(0).getFiles().get(0)).getPaimonSplitsInfo();
        assertTrue(castSplits.getPredicate().isEmpty());
        assertEquals(2, castSplits.getPaimonSplits().size());
        for (org.apache.paimon.table.source.Split split : castSplits.getPaimonSplits()) {
            assertEquals(dateFormatter.format(now), ((DataSplit) split).partition().getString(0).toString());
        }

        catalog.dropTable(identifier, true);
        catalog.dropDatabase("test_db", true, true);
        Files.delete(tmpDir);
    }

    @Test
    public void testMetadataCountOverPartitionSummary() throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_metadata_count_");
        Identifier identifier = Identifier.create("test_db", "partitioned");
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.setThreadLocalInfo();
        com.starrocks.connector.statistics.ConnectorMetadataSummaryStore store =
                com.starrocks.connector.statistics.ConnectorMetadataSummaryStore.get();
        store.clear();
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())))) {
            catalog.createDatabase(identifier.getDatabaseName(), true);
            catalog.createTable(identifier, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("p", DataTypes.STRING())
                    .partitionKeys("p")
                    .option(CoreOptions.BUCKET.key(), "-1")
                    .build(), false);
            writeRows((FileStoreTable) catalog.getTable(identifier),
                    GenericRow.of(1, BinaryString.fromString("a")), GenericRow.of(2, BinaryString.fromString("a")),
                    GenericRow.of(3, BinaryString.fromString("b")));
            long snapshotId = catalog.getTable(identifier).latestSnapshot().orElseThrow().id();
            PaimonMetadata metadata = new PaimonMetadata("paimon", new HdfsEnvironment(), catalog,
                    new ConnectorProperties(ConnectorType.PAIMON));
            PaimonTable table = (PaimonTable) metadata.getTable(context, "test_db", "partitioned");
            ColumnRefOperator id = new ColumnRefOperator(1, IntegerType.INT, "id", true);
            ColumnRefOperator p = new ColumnRefOperator(2, VarcharType.VARCHAR, "p", true);
            ScalarOperator onP = new BinaryPredicateOperator(BinaryType.EQ, p, ConstantOperator.createVarchar("a"));
            OptimizerContext session = OptimizerFactory.mockContext(new ColumnRefFactory());
            session.getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(false);
            ScanStatsRequest request = new ScanStatsRequest(session, "paimon", table,
                    Map.of(id, new Column("id", IntegerType.INT), p, new Column("p", VarcharType.VARCHAR)),
                    List.of(), onP, -1, TvrTableSnapshot.of(Optional.of(snapshotId)));

            // no summary yet: the snapshot's record count, applying nothing; the summary is asked for
            com.starrocks.sql.optimizer.statistics.Statistics count = metadata.metadataCount(request);
            assertEquals(3, count.getOutputRowCount(), 0.1);
            assertEquals(com.starrocks.sql.optimizer.statistics.Statistics.RowCountGranularity.TABLE,
                    count.getRowCountGranularity());
            assertTrue(count.getAppliedConjuncts().isEmpty());
            store.awaitBuilds(30_000);

            // a later query: over the partitions of the summary
            session = OptimizerFactory.mockContext(new ColumnRefFactory());
            session.getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(false);
            request = new ScanStatsRequest(session, "paimon", table, request.columns(), List.of(), onP, -1,
                    request.versionRange());
            count = metadata.metadataCount(request);
            assertEquals(2, count.getOutputRowCount(), 0.1);
            assertEquals(com.starrocks.sql.optimizer.statistics.Statistics.RowCountGranularity.PARTITION,
                    count.getRowCountGranularity());
            assertEquals(List.of(onP), count.getAppliedConjuncts());
            assertTrue(count.getVersionDistinctValues().containsKey(p));

            // an append since: counted over the summary of the earlier snapshot, missing the appended row, without
            // the partition NDVs; the summary of the new snapshot is asked for
            writeRows((FileStoreTable) catalog.getTable(identifier), GenericRow.of(4, BinaryString.fromString("a")));
            long appended = catalog.getTable(identifier).latestSnapshot().orElseThrow().id();
            session = OptimizerFactory.mockContext(new ColumnRefFactory());
            session.getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(false);
            ScanStatsRequest later = new ScanStatsRequest(session, "paimon", table, request.columns(), List.of(), onP,
                    -1, TvrTableSnapshot.of(Optional.of(appended)));
            count = metadata.metadataCount(later);
            assertEquals(2, count.getOutputRowCount(), 0.1);
            assertEquals(com.starrocks.sql.optimizer.statistics.Statistics.RowCountGranularity.PARTITION,
                    count.getRowCountGranularity());
            assertTrue(count.getVersionDistinctValues().isEmpty());
            store.awaitBuilds(30_000);
            session = OptimizerFactory.mockContext(new ColumnRefFactory());
            session.getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(false);
            later = new ScanStatsRequest(session, "paimon", table, request.columns(), List.of(), onP, -1,
                    later.versionRange());
            assertEquals(3, metadata.metadataCount(later).getOutputRowCount(), 0.1);

            // ANALYZE statistics describe a read of the latest snapshot only; Paimon keeps its own budget
            assertTrue(metadata.analyzedStatisticsDescribe(table, request.versionRange()));
            assertFalse(metadata.analyzedStatisticsDescribe(table, TvrTableDelta.of(1, snapshotId)));
            assertEquals(Config.paimon_scan_stats_planning_budget_ms, metadata.fileStatisticsBudgetMs(table));

            // a scan without a pinned snapshot (an empty table when planned): no count
            assertNull(metadata.metadataCount(new ScanStatsRequest(session, "paimon", table, request.columns(),
                    List.of(), onP, -1, TvrTableSnapshot.of(Optional.of(-1L)))));

            // a limit, or an incremental read: no count
            assertNull(metadata.metadataCount(new ScanStatsRequest(session, "paimon", table, request.columns(),
                    List.of(), onP, 10, request.versionRange())));
        } finally {
            store.clear();
            ConnectContext.remove();
        }
    }

    @Test
    public void testMetadataCountSkipsPrimaryKeyTable() throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_metadata_count_pk_");
        Identifier identifier = Identifier.create("test_db", "pk_table");
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.setThreadLocalInfo();
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())))) {
            catalog.createDatabase(identifier.getDatabaseName(), true);
            catalog.createTable(identifier, Schema.newBuilder()
                    .column("id", DataTypes.INT().notNull())
                    .column("p", DataTypes.STRING())
                    .primaryKey("id")
                    .option(CoreOptions.BUCKET.key(), "1")
                    .build(), false);
            writeRows((FileStoreTable) catalog.getTable(identifier),
                    GenericRow.of(1, BinaryString.fromString("a")), GenericRow.of(1, BinaryString.fromString("b")));
            long snapshotId = catalog.getTable(identifier).latestSnapshot().orElseThrow().id();
            PaimonMetadata metadata = new PaimonMetadata("paimon", new HdfsEnvironment(), catalog,
                    new ConnectorProperties(ConnectorType.PAIMON));
            PaimonTable table = (PaimonTable) metadata.getTable(context, "test_db", "pk_table");
            ColumnRefOperator id = new ColumnRefOperator(1, IntegerType.INT, "id", true);
            ColumnRefOperator p = new ColumnRefOperator(2, VarcharType.VARCHAR, "p", true);
            OptimizerContext session = OptimizerFactory.mockContext(new ColumnRefFactory());
            session.getSessionVariable().setDisableTableStatsFromMetadataForSingleTable(false);
            ScanStatsRequest request = new ScanStatsRequest(session, "paimon", table,
                    Map.of(id, new Column("id", IntegerType.INT), p, new Column("p", VarcharType.VARCHAR)),
                    List.of(), null, -1, TvrTableSnapshot.of(Optional.of(snapshotId)));
            // a primary-key table counts records before they are merged: the metadata count declines, so the table's
            // native statistics (its merged record count) answer the scan instead
            assertNull(metadata.metadataCount(request));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testScalarGlobalIndexUsesFullMode() throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_scalar_index_");
        Identifier identifier = Identifier.create("test_db", "indexed_table");
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.getSessionVariable().setPaimonGlobalIndexMode("local");
        context.setThreadLocalInfo();
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())))) {
            catalog.createDatabase(identifier.getDatabaseName(), true);
            Schema schema = Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("payload", DataTypes.STRING())
                    .option(CoreOptions.BUCKET.key(), "-1")
                    .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                    .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                    .build();
            catalog.createTable(identifier, schema, false);

            FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
            writeRows(table,
                    GenericRow.of(1, BinaryString.fromString("indexed")),
                    GenericRow.of(2, BinaryString.fromString("other")));
            buildBtreeIndex(table, "id", tmpDir);
            writeRows((FileStoreTable) catalog.getTable(identifier),
                    GenericRow.of(3, BinaryString.fromString("not-indexed-yet")));

            long snapshotId = catalog.getTable(identifier).latestSnapshot().orElseThrow().id();
            ColumnRefOperator idColumn = new ColumnRefOperator(1, IntegerType.INT, "id", true);
            ScalarOperator predicate = new InPredicateOperator(false, List.of(
                    idColumn, ConstantOperator.createInt(1), ConstantOperator.createInt(3)));

            PaimonMetadata fullMetadata = new PaimonMetadata(
                    "paimon", new HdfsEnvironment(), catalog, new ConnectorProperties(ConnectorType.PAIMON));
            PaimonSplitsInfo fullSplits = planSplits(fullMetadata, context, predicate, snapshotId);
            assertEquals(new PaimonGlobalIndexPlanInfo(PaimonGlobalIndexMode.LOCAL, Result.SDK_MANAGED, null, null),
                    fullSplits.getGlobalIndexPlanInfo());
            assertTrue(fullSplits.getPaimonSplits().stream().allMatch(IndexedSplit.class::isInstance));
            assertEquals(List.of(1, 3), readIds((FileStoreTable) catalog.getTable(identifier), fullSplits));

            catalog.alterTable(identifier,
                    SchemaChange.setOption(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "FAST"), false);
            PaimonMetadata fastMetadata = new PaimonMetadata(
                    "paimon", new HdfsEnvironment(), catalog, new ConnectorProperties(ConnectorType.PAIMON));
            PaimonSplitsInfo fastSplits = planSplits(fastMetadata, context, predicate, snapshotId);
            assertTrue(fastSplits.getPaimonSplits().stream().allMatch(IndexedSplit.class::isInstance));
            assertEquals(List.of(1), readIds((FileStoreTable) catalog.getTable(identifier), fastSplits));

            catalog.dropTable(identifier, true);
            catalog.dropDatabase(identifier.getDatabaseName(), true, true);
        } finally {
            ConnectContext.remove();
            FileUtils.deleteDirectory(tmpDir.toFile());
        }
    }

    @Test
    public void testEmptyAppendOnlyAndDataEvolutionTablesDoNotUseInvalidSnapshot() throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_empty_table_");
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.setThreadLocalInfo();
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())))) {
            catalog.createDatabase("test_db", true);
            createEmptyTable(catalog, "empty_append", false);
            createEmptyTable(catalog, "empty_data_evolution", true);
            createEmptyPrimaryKeyTable(catalog, "empty_primary_key");

            ColumnRefOperator idColumn = new ColumnRefOperator(1, IntegerType.INT, "id", true);
            ScalarOperator predicate = new BinaryPredicateOperator(
                    BinaryType.EQ, idColumn, ConstantOperator.createInt(1));
            for (String tableName : List.of("empty_append", "empty_data_evolution", "empty_primary_key")) {
                for (ScalarOperator tablePredicate : Arrays.asList(null, predicate)) {
                    PaimonMetadata emptyTableMetadata = new PaimonMetadata(
                            "paimon", new HdfsEnvironment(), catalog,
                            new ConnectorProperties(ConnectorType.PAIMON));
                    PaimonSplitsInfo splitsInfo = planEmptyTableSplits(
                            emptyTableMetadata, context, tableName, tablePredicate);
                    assertTrue(splitsInfo.getPaimonSplits().isEmpty());
                }
            }
        } finally {
            ConnectContext.remove();
            FileUtils.deleteDirectory(tmpDir.toFile());
        }
    }

    @Test
    public void testGlobalIndexModeVariableSettings() throws Exception {
        VariableMgr variables = new VariableMgr();
        SessionVariable session = variables.newSessionVariable();
        assertEquals(PaimonGlobalIndexMode.AUTO, session.getPaimonGlobalIndexMode());
        for (String mode : List.of("OFF", "LOCAL", "AUTO", "DisTributed")) {
            SystemVariable variable = new SystemVariable(SetType.SESSION,
                    SessionVariable.PAIMON_GLOBAL_INDEX_MODE, new StringLiteral(mode));
            SetStmtAnalyzer.analyze(new SetStmt(List.of(variable)), connectContext);
            variables.setSystemVariable(session, variable, false);
            assertEquals(PaimonGlobalIndexMode.fromName(mode), session.getPaimonGlobalIndexMode());
        }
        variables.applySessionVariable(Map.of(SessionVariable.PAIMON_GLOBAL_INDEX_MODE, "AuTo"), session);
        assertEquals(PaimonGlobalIndexMode.AUTO, session.getPaimonGlobalIndexMode());
        assertThrows(com.starrocks.common.DdlException.class, () -> variables.applySessionVariable(
                Map.of(SessionVariable.PAIMON_GLOBAL_INDEX_MODE, "invalid"), session));
        assertEquals(PaimonGlobalIndexMode.AUTO, session.getPaimonGlobalIndexMode());
        session.setPaimonGlobalIndexMode("local");
        SystemVariable reset = new SystemVariable(SetType.SESSION, SessionVariable.PAIMON_GLOBAL_INDEX_MODE, null);
        SetStmtAnalyzer.analyze(new SetStmt(List.of(reset)), connectContext);
        variables.setSystemVariable(session, reset, false);
        assertEquals(PaimonGlobalIndexMode.AUTO, session.getPaimonGlobalIndexMode());
    }

    private static Stream<Arguments> globalIndexPlanningCases() {
        return Stream.concat(
                Stream.of("auto", "distributed").flatMap(mode ->
                        Stream.of("prepare", "collection", "attachment", "planning", "fallback", "empty", "success",
                                "timeout", "cancelled", "unsupported", "success timeout", "success cancelled")
                                .map(scenario -> Arguments.of(mode, scenario))),
                Stream.of("retry timeout", "retry cancelled").map(scenario -> Arguments.of("auto", scenario)));
    }

    @ParameterizedTest
    @MethodSource("globalIndexPlanningCases")
    public void testGlobalIndexFailurePolicy(String mode, String failure) throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_index_failure_");
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.setQueryId(java.util.UUID.randomUUID());
        context.getSessionVariable().setPaimonGlobalIndexMode(mode);
        context.getSessionVariable().setQueryTimeoutS(30);
        context.setStartTime();
        context.setThreadLocalInfo();
        boolean stopsDuringRetry = failure.startsWith("retry ");
        boolean stopsAfterIndexedPlanning = failure.startsWith("success ");
        RuntimeException indexFailure = new IllegalStateException("test index " + failure);
        RuntimeException ordinaryFailure = new IllegalStateException("test ordinary planning failure");
        AtomicInteger collections = new AtomicInteger();
        AtomicBoolean injectFailure = new AtomicBoolean();
        List<DataEvolutionBatchScan> scans = new ArrayList<>();
        Map<DataEvolutionBatchScan, GlobalIndexResult> attached = new IdentityHashMap<>();
        new MockUp<PaimonGlobalIndexPlanner>() {
            @Mock
            public PaimonGlobalIndexPlanner.Selection discover(Invocation invocation, FileStoreTable table,
                    long snapshotId, PaimonVectorSearchQuery vectorQuery, ScalarOperator predicate,
                    Map<Integer, String> columnNames) {
                return failure.equals("unsupported")
                        ? null
                        : invocation.proceed(table, snapshotId, vectorQuery, predicate, columnNames);
            }
        };
        new MockUp<PaimonGlobalIndexCollectJob>() {
            @Mock
            public void prepare(ConnectContext caller) {
                assertSame(context, caller);
                if (failure.equals("prepare")) {
                    throw indexFailure;
                }
            }

            @Mock
            public CollectedIndex collect(PaimonGlobalIndexPlanner.Metadata metadata) {
                collections.incrementAndGet();
                if (failure.equals("collection")) {
                    throw indexFailure;
                }
                if (failure.equals("timeout")) {
                    context.setStartTime(Instant.now().minusSeconds(31));
                    throw indexFailure;
                }
                if (failure.equals("cancelled")) {
                    context.setKilled();
                    throw indexFailure;
                }
                return mockCollectedIndex(failure.equals("empty"));
            }
        };
        new MockUp<DataEvolutionBatchScan>() {
            @Mock
            public DataEvolutionBatchScan withGlobalIndexResult(Invocation invocation, GlobalIndexResult result) {
                if (!injectFailure.get()) {
                    return invocation.proceed(result);
                }
                DataEvolutionBatchScan scan = invocation.getInvokedInstance();
                attached.put(scan, result);
                DataEvolutionBatchScan updated = invocation.proceed(result);
                if (failure.equals("attachment")) {
                    // The SDK stores the bitmap before rejecting incompatible row ranges.
                    throw indexFailure;
                }
                return updated;
            }

            @Mock
            public TableScan.Plan plan(Invocation invocation) {
                if (!injectFailure.get()) {
                    return invocation.proceed();
                }
                DataEvolutionBatchScan scan = invocation.getInvokedInstance();
                scans.add(scan);
                if (attached.containsKey(scan)
                        && (failure.equals("planning") || failure.equals("fallback") || stopsDuringRetry)) {
                    throw indexFailure;
                }
                if (!attached.containsKey(scan) && failure.equals("fallback")) {
                    throw ordinaryFailure;
                }
                TableScan.Plan plan = invocation.proceed();
                if (stopsDuringRetry || stopsAfterIndexedPlanning) {
                    if (failure.endsWith("timeout")) {
                        context.setStartTime(Instant.now().minusSeconds(31));
                    } else {
                        context.setKilled();
                    }
                }
                return plan;
            }
        };
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())))) {
            catalog.createDatabase("test_db", true);
            createEmptyTable(catalog, "indexed_table", true);
            Identifier identifier = Identifier.create("test_db", "indexed_table");
            FileStoreTable nativeTable = (FileStoreTable) catalog.getTable(identifier);
            writeRows(nativeTable, GenericRow.of(1, BinaryString.fromString("match")),
                    GenericRow.of(2, BinaryString.fromString("residual")));
            buildBtreeIndex((FileStoreTable) catalog.getTable(identifier), "id", tmpDir);
            long snapshotId = catalog.getTable(identifier).latestSnapshot().orElseThrow().id();
            PaimonMetadata metadata = new PaimonMetadata("paimon", new HdfsEnvironment(), catalog,
                    new ConnectorProperties(ConnectorType.PAIMON));
            PaimonTable table = (PaimonTable) metadata.getTable(context, "test_db", "indexed_table");
            ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                    new ColumnRefOperator(1, IntegerType.INT, "id", true), ConstantOperator.createInt(1));
            GetRemoteFilesParams params = new PaimonScanRangeParams(GetRemoteFilesParams.newBuilder()
                    .setFieldNames(List.of("id", "payload")).setPredicate(predicate)
                    .setTableVersionRange(TvrTableSnapshot.of(snapshotId)), Map.of(1, "id", 2, "payload"));
            Tracers.register(context);
            Tracers.init(Tracers.Mode.VARS, Tracers.Module.EXTERNAL, true, false);
            injectFailure.set(true);
            if (stopsDuringRetry || stopsAfterIndexedPlanning) {
                RuntimeException error = assertThrows(RuntimeException.class, () -> metadata.getRemoteFiles(table, params));
                assertTrue(error.getMessage().contains(failure.endsWith("timeout") ? "timed out" : "cancelled"),
                        error.getMessage());
                assertEquals(stopsDuringRetry ? 2 : 1, scans.size());
                if (stopsDuringRetry) {
                    assertNotSame(scans.get(0), scans.get(1));
                    assertFalse(attached.containsKey(scans.get(1)));
                } else {
                    assertTrue(attached.containsKey(scans.get(0)));
                }
            } else if (failure.equals("timeout") || failure.equals("cancelled")) {
                RuntimeException error = assertThrows(RuntimeException.class, () -> metadata.getRemoteFiles(table, params));
                if (mode.equals("distributed")) {
                    assertSame(indexFailure, error);
                } else {
                    assertTrue(error.getMessage().contains(failure.equals("timeout") ? "timed out" : "cancelled"),
                            error.getMessage());
                    assertSame(indexFailure, error.getCause());
                }
                assertTrue(scans.isEmpty());
            } else if (!List.of("empty", "success", "unsupported").contains(failure) && mode.equals("distributed")) {
                assertSame(indexFailure, assertThrows(RuntimeException.class, () -> metadata.getRemoteFiles(table, params)));
                assertEquals(failure.equals("planning") || failure.equals("fallback") ? 1 : 0, scans.size());
            } else if (failure.equals("fallback")) {
                RuntimeException error = assertThrows(RuntimeException.class, () -> metadata.getRemoteFiles(table, params));
                assertSame(ordinaryFailure, error);
                assertEquals(List.of(indexFailure), Arrays.asList(error.getSuppressed()));
                assertEquals(2, scans.size());
                assertNotSame(scans.get(0), scans.get(1));
            } else {
                PaimonSplitsInfo planned = ((PaimonRemoteFileDesc) metadata.getRemoteFiles(table, params)
                        .get(0).getFiles().get(0)).getPaimonSplitsInfo();
                assertEquals("false", planned.getNativeTable().options().get("global-index.enabled"));
                assertEquals(String.valueOf(snapshotId), planned.getNativeTable().options().get("scan.snapshot-id"));
                PaimonGlobalIndexMode requested = PaimonGlobalIndexMode.fromName(mode);
                PaimonGlobalIndexPlanInfo expected = switch (failure) {
                    case "success", "empty" -> new PaimonGlobalIndexPlanInfo(
                            requested, Result.APPLIED, null, mockCollectedIndex(failure.equals("empty")).details());
                    case "unsupported" -> new PaimonGlobalIndexPlanInfo(requested, Result.SKIPPED, Reason.NO_INDEX_REQUEST, null);
                    case "prepare", "collection" -> new PaimonGlobalIndexPlanInfo(
                            requested, Result.FALLBACK, Reason.INDEX_EVALUATION_FAILED, null);
                    case "attachment", "planning" -> new PaimonGlobalIndexPlanInfo(
                            requested, Result.FALLBACK, Reason.INDEXED_SPLIT_PLANNING_FAILED, null);
                    default -> throw new AssertionError(failure);
                };
                assertEquals(expected, planned.getGlobalIndexPlanInfo());
                assertEquals(failure.equals("empty") ? List.of() : List.of(1),
                        readIds((FileStoreTable) planned.getNativeTable(), planned));
                if (failure.equals("planning")) {
                    assertEquals(2, scans.size());
                    assertNotSame(scans.get(0), scans.get(1));
                } else {
                    assertEquals(1, scans.size());
                }
                if (failure.equals("success")) {
                    assertTrue(planned.getPaimonSplits().stream().allMatch(IndexedSplit.class::isInstance));
                } else if (!failure.equals("empty")) {
                    assertFalse(attached.containsKey(scans.get(scans.size() - 1)));
                    assertTrue(planned.getPaimonSplits().stream().noneMatch(IndexedSplit.class::isInstance));
                    context.getSessionVariable().setPaimonGlobalIndexMode("off");
                    PaimonSplitsInfo baseline = ((PaimonRemoteFileDesc) metadata.getRemoteFiles(table, params)
                            .get(0).getFiles().get(0)).getPaimonSplitsInfo();
                    assertEquals(new PaimonGlobalIndexPlanInfo(PaimonGlobalIndexMode.OFF, Result.DISABLED, null, null),
                            baseline.getGlobalIndexPlanInfo());
                    assertEquals(readIds((FileStoreTable) baseline.getNativeTable(), baseline),
                            readIds((FileStoreTable) planned.getNativeTable(), planned));
                }
            }
            boolean skippedCollection = failure.equals("unsupported") || failure.equals("prepare");
            assertEquals(skippedCollection ? 0 : 1, collections.get(), mode + ": " + failure);
            Map<String, Object> trace = new HashMap<>();
            Tracers.getAllVars().forEach(var -> trace.put(var.getName(), var.getValue()));
            boolean applied = failure.equals("success") || failure.equals("empty") || stopsAfterIndexedPlanning;
            assertEquals(applied, "applied".equals(trace.get("PaimonGlobalIndex.Result")));
            boolean fellBack = mode.equals("auto") &&
                    (stopsDuringRetry ||
                            List.of("prepare", "collection", "attachment", "planning", "fallback").contains(failure));
            assertEquals(fellBack ? indexFailure.getMessage() : null, trace.get("PaimonGlobalIndex.Fallback"));
        } finally {
            Tracers.close();
            ConnectContext.remove();
            FileUtils.deleteDirectory(tmpDir.toFile());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"hit", "empty", "attachment"})
    public void testHybridScalarScanRetainsUnindexedMatches(String scenario) throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_hybrid_index_");
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.setQueryId(java.util.UUID.randomUUID());
        context.getSessionVariable().setPaimonGlobalIndexMode("auto");
        context.getSessionVariable().setPaimonAnnIndexedOnly(true);
        context.setStartTime();
        context.setThreadLocalInfo();
        boolean emptyHits = scenario.equals("empty");
        AtomicInteger collections = new AtomicInteger();
        new MockUp<PaimonGlobalIndexCollectJob>() {
            @Mock
            public void prepare(ConnectContext caller) {
                assertSame(context, caller);
            }

            @Mock
            public CollectedIndex collect(PaimonGlobalIndexPlanner.Metadata metadata) {
                collections.incrementAndGet();
                assertFalse(metadata.request().isAnn());
                assertEquals(1, metadata.shards().size());
                return mockCollectedIndex(emptyHits);
            }
        };
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())))) {
            catalog.createDatabase("test_db", true);
            createEmptyTable(catalog, "indexed_table", true);
            Identifier identifier = Identifier.create("test_db", "indexed_table");
            FileStoreTable nativeTable = (FileStoreTable) catalog.getTable(identifier);
            writeRows(nativeTable, GenericRow.of(1, BinaryString.fromString("hit")),
                    GenericRow.of(2, BinaryString.fromString("other")));
            buildBtreeIndex((FileStoreTable) catalog.getTable(identifier), "id", tmpDir);
            writeRows((FileStoreTable) catalog.getTable(identifier), GenericRow.of(3, BinaryString.fromString("gap")));
            long snapshotId = catalog.getTable(identifier).latestSnapshot().orElseThrow().id();
            PaimonMetadata metadata = new PaimonMetadata("paimon", new HdfsEnvironment(), catalog,
                    new ConnectorProperties(ConnectorType.PAIMON));
            PaimonTable table = (PaimonTable) metadata.getTable(context, "test_db", "indexed_table");
            ScalarOperator predicate = new InPredicateOperator(false, List.of(
                    new ColumnRefOperator(1, IntegerType.INT, "id", true),
                    ConstantOperator.createInt(emptyHits ? 4 : 1), ConstantOperator.createInt(3)));
            GetRemoteFilesParams params = new PaimonScanRangeParams(GetRemoteFilesParams.newBuilder()
                    .setFieldNames(List.of("id", "payload")).setPredicate(predicate)
                    .setTableVersionRange(TvrTableSnapshot.of(snapshotId)), Map.of(1, "id", 2, "payload"));
            if (scenario.equals("attachment")) {
                new MockUp<DataEvolutionBatchScan>() {
                    @Mock
                    public InnerTableScan withRowRanges(
                            Invocation invocation, List<org.apache.paimon.utils.Range> ranges) {
                        invocation.proceed(ranges);
                        throw new IllegalArgumentException("injected range attachment failure");
                    }
                };
            }
            var planned = ((PaimonRemoteFileDesc) metadata.getRemoteFiles(table, params)
                    .get(0).getFiles().get(0)).getPaimonSplitsInfo();
            assertEquals(1, collections.get());
            var info = planned.getGlobalIndexPlanInfo();
            assertEquals(2, info.coverage().covered());
            assertEquals(1, info.coverage().uncovered());
            assertFalse(info.coverage().indexedOnly());
            if (scenario.equals("attachment")) {
                assertEquals(Reason.INDEXED_SPLIT_PLANNING_FAILED, info.reason());
                assertFalse(info.coverage().hybrid());
                assertTrue(planned.getPaimonSplits().stream().noneMatch(IndexedSplit.class::isInstance));
            } else {
                assertEquals(Result.APPLIED, info.result());
                assertTrue(info.coverage().hybrid());
                assertTrue(planned.getPaimonSplits().stream().allMatch(IndexedSplit.class::isInstance));
            }
            assertEquals(emptyHits ? List.of(3) : List.of(1, 3),
                    readIds((FileStoreTable) catalog.getTable(identifier), planned));
        } finally {
            ConnectContext.remove();
            FileUtils.deleteDirectory(tmpDir.toFile());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"auto", "distributed"})
    public void testIndexedOnlyDoesNotReuseOrdinaryProbeForZeroCoverage(String mode) throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_ann_zero_");
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.setQueryId(java.util.UUID.randomUUID());
        context.getSessionVariable().setPaimonGlobalIndexMode(mode);
        context.getSessionVariable().setPaimonAnnIndexedOnly(true);
        context.setStartTime();
        context.setThreadLocalInfo();
        AtomicInteger attempts = new AtomicInteger();
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())))) {
            catalog.createDatabase("test_db", true);
            createEmptyTable(catalog, "indexed_table", true);
            Identifier identifier = Identifier.create("test_db", "indexed_table");
            writeRows((FileStoreTable) catalog.getTable(identifier), GenericRow.of(1, BinaryString.fromString("gap")));
            long snapshotId = catalog.getTable(identifier).latestSnapshot().orElseThrow().id();
            PaimonMetadata metadata = new PaimonMetadata("paimon", new HdfsEnvironment(), catalog,
                    new ConnectorProperties(ConnectorType.PAIMON));
            PaimonTable table = (PaimonTable) metadata.getTable(context, "test_db", "indexed_table");
            // Isolate the final split decision. The planner tests exercise discovery and actual vector schemas.
            new MockUp<PaimonGlobalIndexPlanner>() {
                @Mock
                public PaimonGlobalIndexPlanner.ScanPlan plan(
                        FileStoreTable nativeTable, long snapshot, PaimonVectorSearchQuery vector,
                        ScalarOperator predicate, Map<Integer, String> columns, Runnable beforeCoverage,
                        PaimonGlobalIndexPlanner.ScanPolicy policy) {
                    assertEquals(PaimonGlobalIndexPlanner.ScanPolicy.ANN_ONLY, policy);
                    assertEquals(snapshotId, snapshot);
                    if (attempts.incrementAndGet() != 1) {
                        throw new IllegalArgumentException("unknown ANN coverage");
                    }
                    var domain = PaimonIndexCoverage.of(snapshot, true, true,
                            List.of(new org.apache.paimon.utils.Range(0, 0)), List.of());
                    return new PaimonGlobalIndexPlanner.ScanPlan(null, domain);
                }
            };
            var builder = GetRemoteFilesParams.newBuilder().setFieldNames(List.of("id", "payload"))
                    .setTableVersionRange(TvrTableSnapshot.of(snapshotId));
            var probe = ((PaimonRemoteFileDesc) metadata.getRemoteFiles(table, builder.build())
                    .get(0).getFiles().get(0)).getPaimonSplitsInfo();
            assertFalse(probe.getPaimonSplits().isEmpty());
            assertEquals(0, attempts.get());
            assertTrue(context.getWarnings().isEmpty());
            var vector = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F), 1);
            var params = new PaimonScanRangeParams(builder, Map.of(), vector);
            var zero = ((PaimonRemoteFileDesc) metadata.getRemoteFiles(table, params)
                    .get(0).getFiles().get(0)).getPaimonSplitsInfo();
            assertTrue(zero.getPaimonSplits().isEmpty());
            assertEquals(Result.EMPTY, zero.getGlobalIndexPlanInfo().result());
            assertEquals("zero", zero.getGlobalIndexPlanInfo().coverage().state());
            assertEquals(1, context.getWarnings().size());
            assertTrue(context.getWarnings().get(0).getMessage().contains("excluded 1 row IDs"));
            var error = assertThrows(IllegalArgumentException.class, () -> metadata.getRemoteFiles(table, params));
            assertEquals("unknown ANN coverage", error.getMessage());
            assertEquals(2, attempts.get());
        } finally {
            ConnectContext.remove();
            FileUtils.deleteDirectory(tmpDir.toFile());
        }
    }

    private static CollectedIndex mockCollectedIndex(boolean empty) {
        GlobalIndexResult result = empty ? GlobalIndexResult.create(new RoaringNavigableMap64())
                : GlobalIndexResult.fromRange(new org.apache.paimon.utils.Range(0, 0));
        var details = new PaimonGlobalIndexPlanInfo.Details("btree", List.of("id"), 2, 1, empty ? 0 : 1);
        return new CollectedIndex(result, details, false);
    }

    @Test
    public void testExpiredIndexDiscoveryDoesNotPlanFallback() throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_index_deadline_");
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.setQueryId(java.util.UUID.randomUUID());
        context.getSessionVariable().setPaimonGlobalIndexMode("auto");
        context.getSessionVariable().setQueryTimeoutS(30);
        context.setThreadLocalInfo();
        AtomicInteger discoveries = new AtomicInteger();
        new MockUp<PaimonGlobalIndexPlanner>() {
            @Mock
            public PaimonGlobalIndexPlanner.Selection discover(FileStoreTable table, long snapshotId,
                    PaimonVectorSearchQuery vectorQuery, ScalarOperator predicate,
                    Map<Integer, String> columnNames) {
                context.setStartTime(Instant.now().minusSeconds(31));
                if (discoveries.incrementAndGet() == 1) {
                    throw new IllegalStateException("index manifest unavailable");
                }
                return null;
            }
        };
        new MockUp<PaimonGlobalIndexCollectJob>() {
            @Mock
            public CollectedIndex collect(PaimonGlobalIndexPlanner.Metadata metadata) {
                throw new AssertionError("Expired discovery must not start an internal query");
            }
        };
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())))) {
            catalog.createDatabase("test_db", true);
            createEmptyTable(catalog, "indexed_table", true);
            PaimonMetadata scanMetadata = new PaimonMetadata("paimon", new HdfsEnvironment(), catalog,
                    new ConnectorProperties(ConnectorType.PAIMON));
            PaimonTable table = (PaimonTable) scanMetadata.getTable(context, "test_db", "indexed_table");
            GetRemoteFilesParams params = new PaimonScanRangeParams(GetRemoteFilesParams.newBuilder()
                    .setFieldNames(List.of("id")).setTableVersionRange(TvrTableSnapshot.of(-1L)), Map.of(1, "id"));
            // Both a failed discovery and an ineligible result must stop if the parent budget is exhausted.
            for (int attempt = 1; attempt <= 2; attempt++) {
                context.setStartTime();
                RuntimeException error = assertThrows(RuntimeException.class,
                        () -> scanMetadata.getRemoteFiles(table, params));
                assertTrue(error.getMessage().contains("timed out"), error.getMessage());
                assertEquals(attempt, discoveries.get());
            }
        } finally {
            ConnectContext.remove();
            FileUtils.deleteDirectory(tmpDir.toFile());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testAutoFinalPlanningSplitCache(boolean indexEnabled) throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_distributed_splits_");
        Identifier identifier = Identifier.create("test_db", "indexed_table");
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.setQueryId(java.util.UUID.randomUUID());
        context.getSessionVariable().setPaimonGlobalIndexMode("auto");
        context.setThreadLocalInfo();
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())))) {
            catalog.createDatabase(identifier.getDatabaseName(), true);
            catalog.createTable(identifier, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("payload", DataTypes.STRING())
                    .option(CoreOptions.BUCKET.key(), "-1")
                    .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                    .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                    .option("global-index.enabled", String.valueOf(indexEnabled))
                    .build(), false);
            FileStoreTable written = (FileStoreTable) catalog.getTable(identifier);
            writeRows(written, GenericRow.of(1, BinaryString.fromString("first")),
                    GenericRow.of(2, BinaryString.fromString("second")));
            if (indexEnabled) {
                buildBtreeIndex(written, "id", tmpDir);
            }
            long snapshotId = catalog.getTable(identifier).latestSnapshot().orElseThrow().id();
            PaimonMetadata scanMetadata = new PaimonMetadata("paimon", new HdfsEnvironment(), catalog,
                    new ConnectorProperties(ConnectorType.PAIMON));
            PaimonTable table = (PaimonTable) scanMetadata.getTable(context, "test_db", "indexed_table");
            ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                    new ColumnRefOperator(1, IntegerType.INT, "id", true), ConstantOperator.createInt(1));
            GetRemoteFilesParams.Builder builder = GetRemoteFilesParams.newBuilder()
                    .setPredicate(predicate).setFieldNames(List.of("id", "payload"))
                    .setTableVersionRange(TvrTableSnapshot.of(snapshotId));
            GetRemoteFilesParams probeParams = builder.build();
            GetRemoteFilesParams scanParams = new PaimonScanRangeParams(builder, Map.of(1, "id", 2, "payload"));
            AtomicInteger evaluations = new AtomicInteger();
            new MockUp<PaimonGlobalIndexCollectJob>() {
                @Mock
                public void prepare(ConnectContext caller) {
                    assertSame(context, caller);
                }

                @Mock
                public CollectedIndex collect(PaimonGlobalIndexPlanner.Metadata metadata) {
                    assertSame(context, ConnectContext.get());
                    if (evaluations.incrementAndGet() == 1) {
                        throw new IllegalStateException("index temporarily unavailable");
                    }
                    return mockCollectedIndex(false);
                }
            };

            // Optimizer probes keep their ordinary split cache and never evaluate the distributed index.
            PaimonSplitsInfo probe = ((PaimonRemoteFileDesc) scanMetadata.getRemoteFiles(table, probeParams)
                    .get(0).getFiles().get(0)).getPaimonSplitsInfo();
            assertSame(probe, ((PaimonRemoteFileDesc) scanMetadata.getRemoteFiles(table, probeParams)
                    .get(0).getFiles().get(0)).getPaimonSplitsInfo());
            assertEquals(0, evaluations.get());
            assertNull(probe.getGlobalIndexPlanInfo());

            if (!indexEnabled) {
                PaimonSplitsInfo planned = ((PaimonRemoteFileDesc) scanMetadata.getRemoteFiles(table, scanParams)
                        .get(0).getFiles().get(0)).getPaimonSplitsInfo();
                assertSame(probe.getPaimonSplits(), planned.getPaimonSplits());
                assertSame(probe.getNativeTable(), planned.getNativeTable());
                assertEquals(new PaimonGlobalIndexPlanInfo(
                                PaimonGlobalIndexMode.AUTO, Result.SKIPPED, Reason.TABLE_INDEX_DISABLED, null),
                        planned.getGlobalIndexPlanInfo());
                assertNull(probe.getGlobalIndexPlanInfo());
                assertEquals(0, evaluations.get());
                return;
            }

            // First planning falls back. Later planning retries the index instead of reusing that fallback.
            for (int attempt = 1; attempt <= 3; attempt++) {
                PaimonSplitsInfo planned = ((PaimonRemoteFileDesc) scanMetadata.getRemoteFiles(table, scanParams)
                        .get(0).getFiles().get(0)).getPaimonSplitsInfo();
                assertNotSame(probe, planned);
                assertEquals(attempt, evaluations.get());
                assertEquals(attempt == 1 ? Result.FALLBACK : Result.APPLIED, planned.getGlobalIndexPlanInfo().result());
                assertEquals(List.of(1), readIds((FileStoreTable) planned.getNativeTable(), planned));
                assertEquals(attempt > 1, planned.getPaimonSplits().stream().allMatch(IndexedSplit.class::isInstance));
            }
            assertSame(probe, ((PaimonRemoteFileDesc) scanMetadata.getRemoteFiles(table, probeParams)
                    .get(0).getFiles().get(0)).getPaimonSplitsInfo());
            assertEquals(3, evaluations.get());
        } finally {
            ConnectContext.remove();
            FileUtils.deleteDirectory(tmpDir.toFile());
        }
    }

    @Test
    public void testDistributedIndexSkipsFallbackBranchScan() throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_index_branch_fallback_");
        Identifier identifier = Identifier.create("test_db", "indexed_table");
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.setQueryId(java.util.UUID.randomUUID());
        context.getSessionVariable().setQueryTimeoutS(30);
        context.setThreadLocalInfo();
        AtomicInteger collections = new AtomicInteger();
        new MockUp<PaimonGlobalIndexCollectJob>() {
            @Mock
            public void prepare(ConnectContext caller) {
                assertSame(context, caller);
            }

            @Mock
            public CollectedIndex collect(PaimonGlobalIndexPlanner.Metadata metadata) {
                collections.incrementAndGet();
                return mockCollectedIndex(false);
            }
        };
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())))) {
            catalog.createDatabase(identifier.getDatabaseName(), true);
            catalog.createTable(identifier, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("part", DataTypes.INT())
                    .partitionKeys("part")
                    .option(CoreOptions.BUCKET.key(), "-1")
                    .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                    .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                    .build(), false);
            FileStoreTable main = (FileStoreTable) catalog.getTable(identifier);
            writeRows(main, GenericRow.of(1, 1), GenericRow.of(0, 1));
            main.createBranch("archive");
            writeRows(main.switchToBranch("archive"), GenericRow.of(2, 2));
            // The fallback snapshot is resolved as of the selected main snapshot's commit time.
            buildBtreeIndex(main, "id", tmpDir);
            catalog.alterTable(identifier, SchemaChange.setOption(CoreOptions.SCAN_FALLBACK_BRANCH.key(), "archive"),
                    false);

            PaimonMetadata scanMetadata = new PaimonMetadata("paimon", new HdfsEnvironment(), catalog,
                    new ConnectorProperties(ConnectorType.PAIMON));
            PaimonTable table = (PaimonTable) scanMetadata.getTable(context, "test_db", "indexed_table");
            long snapshotId = table.getNativeTable().latestSnapshot().orElseThrow().id();
            ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.GT,
                    new ColumnRefOperator(1, INT, "id", true), ConstantOperator.createInt(0));
            GetRemoteFilesParams params = new PaimonScanRangeParams(GetRemoteFilesParams.newBuilder()
                    .setFieldNames(List.of("id", "part")).setPredicate(predicate)
                    .setTableVersionRange(TvrTableSnapshot.of(snapshotId)), Map.of(1, "id"));
            for (String mode : List.of("off", "auto", "distributed")) {
                context.getSessionVariable().setPaimonGlobalIndexMode(mode);
                context.setStartTime();
                PaimonSplitsInfo planned = ((PaimonRemoteFileDesc) scanMetadata.getRemoteFiles(table, params)
                        .get(0).getFiles().get(0)).getPaimonSplitsInfo();
                FileStoreTable scanTable = (FileStoreTable) planned.getNativeTable();
                assertTrue(planned.getPaimonSplits().stream()
                        .anyMatch(split -> split instanceof FallbackDataSplit fallback && fallback.isFallback()));
                assertEquals(List.of(1, 2), readIds(scanTable, planned), mode);
            }
            assertEquals(0, collections.get(), "A fallback-branch scan cannot consume a single-branch bitmap");
        } finally {
            ConnectContext.remove();
            FileUtils.deleteDirectory(tmpDir.toFile());
        }
    }

    @Test
    public void testBranchSurvivesStatisticsAndAliasesAtEveryIndexMode() throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_branch_isolation_");
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.setQueryId(java.util.UUID.randomUUID());
        context.setThreadLocalInfo();
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())))) {
            catalog.createDatabase("test_db", true);
            Schema schema = Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .option(CoreOptions.BUCKET.key(), "-1")
                    .build();
            Identifier branchedIdentifier = Identifier.create("test_db", "branched_table");
            Identifier mainIdentifier = Identifier.create("test_db", "main_table");
            catalog.createTable(branchedIdentifier, schema, false);
            catalog.createTable(mainIdentifier, schema, false);

            FileStoreTable branchedNativeTable = (FileStoreTable) catalog.getTable(branchedIdentifier);
            FileStoreTable mainNativeTable = (FileStoreTable) catalog.getTable(mainIdentifier);
            writeRows(branchedNativeTable, GenericRow.of(1));
            writeRows(mainNativeTable, GenericRow.of(2), GenericRow.of(3));
            branchedNativeTable.createBranch("dev");
            catalog.alterTable(new Identifier("test_db", "branched_table", "dev"),
                    SchemaChange.addColumn("dev_only", DataTypes.INT()), false);
            FileStoreTable devTable = (FileStoreTable) catalog.getTable(
                    new Identifier("test_db", "branched_table", "dev"));
            writeRows(devTable, GenericRow.of(10, 100), GenericRow.of(11, 110), GenericRow.of(12, 120));
            assertEquals(branchedNativeTable.latestSnapshot().orElseThrow().id(), devTable.latestSnapshot().orElseThrow().id());

            PaimonMetadata branchMetadata = new PaimonMetadata(
                    "paimon", new HdfsEnvironment(), catalog,
                    new ConnectorProperties(ConnectorType.PAIMON));
            ConnectorTableVersion branchVersion = new ConnectorTableVersion(
                    PointerType.VERSION, new ConstantOperator("branch:dev", VARCHAR));
            PaimonTable branchedTable = (PaimonTable) branchMetadata.getTable(
                    context, "test_db", "branched_table");
            PaimonTable mainTable = (PaimonTable) branchMetadata.getTable(
                    context, "test_db", "main_table");
            TvrVersionRange devVersion = branchMetadata.getTableVersionRange("test_db", branchedTable,
                    Optional.empty(), Optional.of(branchVersion));
            // The same catalog table object is used by two aliases. Numeric main and branch
            // snapshots deliberately have identical IDs, but different data and cache entries.
            TvrVersionRange mainVersion = branchMetadata.getTableVersionRange("test_db", branchedTable,
                    Optional.empty(), Optional.of(new ConnectorTableVersion(PointerType.VERSION,
                            ConstantOperator.createBigint(devVersion.end().orElseThrow()))));
            assertNotEquals(devVersion, mainVersion);
            assertNotEquals(mainVersion, devVersion);
            assertTrue(MvUtils.containsTimeTravelScan(OptExpression.create(new LogicalPaimonScanOperator(
                    branchedTable, Map.of(), Map.of(), -1, null, devVersion))));
            assertTrue(MvUtils.containsTimeTravelScan(OptExpression.create(new LogicalPaimonScanOperator(
                    branchedTable, Map.of(), Map.of(), -1, null, mainVersion))));
            org.junit.jupiter.api.Assertions.assertFalse(MvUtils.containsTimeTravelScan(OptExpression.create(
                    new LogicalPaimonScanOperator(branchedTable, Map.of(), Map.of(), -1, null,
                            TvrTableSnapshot.of(devVersion.end().orElseThrow())))));
            assertEquals(devVersion, devVersion.copy(devVersion.from(), devVersion.to()));
            assertThrows(StarRocksConnectorException.class, () -> branchMetadata.getTableVersionRange(
                    "test_db", branchedTable, Optional.of(branchVersion), Optional.of(new ConnectorTableVersion(
                            PointerType.VERSION, ConstantOperator.createBigint(devVersion.end().orElseThrow())))));
            GetRemoteFilesParams mainParams = GetRemoteFilesParams.newBuilder()
                    .setFieldNames(List.of("id"))
                    .setLimit(-1)
                    .setTableVersionRange(TvrTableSnapshot.of(mainNativeTable.latestSnapshot().orElseThrow().id()))
                    .build();
            new MockUp<MetadataMgr>() {
                @Mock
                public List<RemoteFileInfo> getRemoteFiles(Table table, GetRemoteFilesParams params) {
                    return branchMetadata.getRemoteFiles(table, params);
                }
            };
            ColumnRefOperator id = new ColumnRefOperator(1, IntegerType.INT, "id", true);
            OptimizerContext optimizer = OptimizerFactory.mockContext(context, new ColumnRefFactory());
            for (boolean columnStatistics : List.of(false, true)) {
                context.getSessionVariable().setEnablePaimonColumnStatistics(columnStatistics);
                for (String mode : List.of("off", "local", "auto", "distributed")) {
                    context.getSessionVariable().setPaimonGlobalIndexMode(mode);
                    for (TvrVersionRange version : List.of(devVersion, mainVersion, devVersion)) {
                        long expected = version.equals(devVersion) ? 3 : 1;
                        assertEquals(expected, splitStatistics(branchMetadata, optimizer, branchedTable,
                                Map.of(id, new Column("id", IntegerType.INT)), null, version).getOutputRowCount());
                        GetRemoteFilesParams finalParams = new PaimonScanRangeParams(GetRemoteFilesParams.newBuilder()
                                .setFieldNames(List.of("id")).setLimit(-1).setTableVersionRange(version));
                        assertEquals(expected, plannedRowCount(branchMetadata.getRemoteFiles(branchedTable, finalParams)));
                    }
                    assertEquals(2, plannedRowCount(branchMetadata.getRemoteFiles(mainTable, mainParams)));
                    assertBranchScanDescriptors(context, branchedTable, devVersion, mainVersion);
                }
            }
            assertNotEquals("dev", CoreOptions.branch(mainTable.getNativeTable().options()));
            assertNotEquals("dev", CoreOptions.branch(branchedTable.getNativeTable().options()));
        } finally {
            ConnectContext.remove();
            FileUtils.deleteDirectory(tmpDir.toFile());
        }
    }

    private static void assertBranchScanDescriptors(ConnectContext context, PaimonTable catalogTable,
                                                     TvrVersionRange devVersion, TvrVersionRange mainVersion)
            throws Exception {
        // Both aliases start from one main catalog object. A null test catalog avoids
        // credential lookup; MetadataMgr above still dispatches the real split planner.
        PaimonTable sharedTable = new PaimonTable(null, catalogTable.getCatalogDBName(),
                catalogTable.getCatalogTableName(), catalogTable.getFullSchema(), catalogTable.getNativeTable());
        DescriptorTable descriptors = new DescriptorTable();
        Map<Long, List<Split>> splitsByTable = new HashMap<>();
        Map<Long, List<Integer>> expectedByTable = new HashMap<>();
        String readerMode = context.getSessionVariable().getPaimonReaderMode().name();
        context.getSessionVariable().setPaimonReaderMode("JNI");
        try {
            for (TvrVersionRange version : List.of(devVersion, mainVersion, devVersion)) {
                TupleDescriptor tuple = descriptors.createTupleDescriptor();
                tuple.setTable(sharedTable);
                SlotDescriptor slot = descriptors.addSlotDescriptor(tuple);
                slot.setColumn(new Column("id", IntegerType.INT));
                slot.setType(IntegerType.INT);
                slot.setIsMaterialized(true);
                PaimonScanNode scan = new PaimonScanNode(new PlanNodeId(tuple.getId().asInt()), tuple, "PAIMON_SCAN");
                scan.setTvrVersionRange(version);
                scan.setupScanRangeLocations(tuple, null, -1);
                assertNotEquals(sharedTable.getId(), tuple.getTable().getId());
                List<Split> splits = new ArrayList<>();
                for (var range : scan.getScanRangeLocations(0)) {
                    splits.add(InstantiationUtil.deserializeObject(Base64.getUrlDecoder().decode(
                            range.getScan_range().getHdfs_scan_range().getPaimon_split_info()),
                            PaimonMetadataTest.class.getClassLoader()));
                }
                splitsByTable.put(tuple.getTable().getId(), splits);
                expectedByTable.put(tuple.getTable().getId(), version.equals(devVersion) ? List.of(10, 11, 12) : List.of(1));
            }
            List<TTableDescriptor> tables = descriptors.toThrift().getTableDescriptors();
            assertEquals(3, tables.size(), "main/dev aliases must not deduplicate to one serialized native table");
            for (TTableDescriptor table : tables) {
                FileStoreTable nativeTable = InstantiationUtil.deserializeObject(Base64.getUrlDecoder().decode(
                        table.getPaimonTable().getPaimon_native_table()), PaimonMetadataTest.class.getClassLoader());
                boolean branch = expectedByTable.get(table.getId()).size() == 3;
                assertEquals(branch ? "dev" : "main", CoreOptions.branch(nativeTable.options()));
                assertEquals(branch ? 1 : 0, nativeTable.schema().id());
                TableSchema nativeSchema = JsonSerdeUtil.fromJson(
                        table.getPaimonTable().getPaimon_table_schema_json(), TableSchema.class);
                assertEquals(branch ? 1 : 0, nativeSchema.id());
                assertEquals(branch ? "dev" : "main", CoreOptions.branch(nativeSchema.options()));
                // This is the same deserialized native table + split path used by PaimonSplitScanner.initReader.
                List<Integer> ids = new ArrayList<>();
                try (RecordReaderIterator<InternalRow> rows = new RecordReaderIterator<>(nativeTable.newReadBuilder()
                        .withProjection(new int[] {0}).newRead().executeFilter()
                        .createReader(splitsByTable.get(table.getId())))) {
                    while (rows.hasNext()) {
                        ids.add(rows.next().getInt(0));
                    }
                }
                Collections.sort(ids);
                assertEquals(expectedByTable.get(table.getId()), ids);
            }
            assertEquals("main", CoreOptions.branch(sharedTable.getNativeTable().options()));
        } finally {
            context.getSessionVariable().setPaimonReaderMode(readerMode);
        }
    }

    // The Paimon file-level statistics as the runner collects them: the splits the accepted conjuncts keep.
    private static com.starrocks.sql.optimizer.statistics.Statistics splitStatistics(
            PaimonMetadata metadata, OptimizerContext optimizer, PaimonTable table,
            Map<ColumnRefOperator, Column> columns, ScalarOperator predicate, TvrVersionRange version) {
        ScanStatsPlan plan = metadata.planFileStatistics(new ScanStatsRequest(optimizer, table.getCatalogName(), table,
                columns, null, predicate, -1, version));
        return plan.requestView().apply(plan.collector().collect(ScanStatsDeadline.NONE, true));
    }

    // The native statistics are the ones of the snapshot read, not the latest snapshot's; an older snapshot without them
    // is counted by its splits, and an incremental read does not take the whole table's statistics.
    @Test
    public void testNativeStatisticsOfTheSnapshotRead() throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_native_stats_");
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.setQueryId(java.util.UUID.randomUUID());
        context.setThreadLocalInfo();
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())))) {
            catalog.createDatabase("test_db", true);
            Identifier identifier = Identifier.create("test_db", "analyzed");
            catalog.createTable(identifier, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .option(CoreOptions.BUCKET.key(), "-1")
                    .build(), false);
            FileStoreTable nativeTable = (FileStoreTable) catalog.getTable(identifier);
            writeRows(nativeTable, GenericRow.of(1));
            long unanalyzed = nativeTable.latestSnapshot().orElseThrow().id();
            long first = analyze(nativeTable, 1);
            writeRows(nativeTable, GenericRow.of(2), GenericRow.of(3));
            long second = analyze(nativeTable, 3);

            PaimonMetadata metadata = new PaimonMetadata("paimon", new HdfsEnvironment(), catalog,
                    new ConnectorProperties(ConnectorType.PAIMON));
            PaimonTable table = (PaimonTable) metadata.getTable(context, "test_db", "analyzed");
            context.getSessionVariable().setEnablePaimonColumnStatistics(true);
            OptimizerContext optimizer = OptimizerFactory.mockContext(context, new ColumnRefFactory());
            ColumnRefOperator id = new ColumnRefOperator(1, INT, "id", true);
            Map<ColumnRefOperator, Column> columns = Map.of(id, new Column("id", INT));

            for (long[] snapshotAndRows : List.of(new long[] {first, 1}, new long[] {second, 3})) {
                TvrVersionRange version = TvrTableSnapshot.of(snapshotAndRows[0]);
                com.starrocks.sql.optimizer.statistics.Statistics statistics = metadata.getTableStatistics(
                        optimizer, table, columns, List.of(), null, -1, version);
                assertEquals(snapshotAndRows[1], statistics.getOutputRowCount());
                assertEquals(com.starrocks.sql.optimizer.statistics.Statistics.StatsSource.TABLE_METADATA,
                        statistics.getStatsSource());
                // the native statistics answer: no split count
                assertNull(metadata.planFileStatistics(new ScanStatsRequest(optimizer, table.getCatalogName(), table,
                        columns, null, null, -1, version)));
            }
            // the snapshot before any analysis has no native statistics, though the latest one does
            TvrVersionRange old = TvrTableSnapshot.of(unanalyzed);
            assertNull(metadata.getTableStatistics(optimizer, table, columns, List.of(), null, -1, old));
            assertEquals(1, splitStatistics(metadata, optimizer, table, columns, null, old).getOutputRowCount());
            // an incremental read: not the whole table's native statistics
            assertNull(metadata.getTableStatistics(optimizer, table, columns, List.of(), null, -1,
                    TvrTableDelta.of(Optional.of(first), Optional.of(second))));
        } finally {
            ConnectContext.remove();
            FileUtils.deleteDirectory(tmpDir.toFile());
        }
    }

    // Commits native statistics of the given record count onto the latest snapshot; returns the snapshot they are in.
    private static long analyze(FileStoreTable table, long rowCount) throws Exception {
        long snapshot = table.latestSnapshot().orElseThrow().id();
        try (TableCommitImpl commit = (TableCommitImpl) table.newBatchWriteBuilder().newCommit()) {
            commit.updateStatistics(new Statistics(snapshot, table.schema().id(), rowCount, rowCount * 8));
        }
        return table.latestSnapshot().orElseThrow().id();
    }

    // The split count uses only the partition conjuncts it accepts, reports them, and is reused by another scan of
    // the version that accepts the same ones, its report on that scan's conjuncts.
    @Test
    public void testSplitStatisticsCountWithAcceptedConjunctsOnly() throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_split_stats_");
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.setQueryId(java.util.UUID.randomUUID());
        context.setThreadLocalInfo();
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())))) {
            catalog.createDatabase("test_db", true);
            Identifier identifier = Identifier.create("test_db", "parted");
            catalog.createTable(identifier, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("part", DataTypes.INT())
                    .partitionKeys("part")
                    .option(CoreOptions.BUCKET.key(), "-1")
                    .build(), false);
            FileStoreTable nativeTable = (FileStoreTable) catalog.getTable(identifier);
            writeRows(nativeTable, GenericRow.of(1, 1), GenericRow.of(2, 1), GenericRow.of(3, 2));
            PaimonMetadata metadata = new PaimonMetadata("paimon", new HdfsEnvironment(), catalog,
                    new ConnectorProperties(ConnectorType.PAIMON));
            PaimonTable table = (PaimonTable) metadata.getTable(context, "test_db", "parted");
            TvrVersionRange version = TvrTableSnapshot.of(nativeTable.latestSnapshot().orElseThrow().id());
            OptimizerContext optimizer = OptimizerFactory.mockContext(context, new ColumnRefFactory());

            ColumnRefOperator id = new ColumnRefOperator(1, INT, "id", true);
            ColumnRefOperator part = new ColumnRefOperator(2, INT, "part", true);
            Map<ColumnRefOperator, Column> columns = Map.of(id, new Column("id", INT), part, new Column("part", INT));
            ScalarOperator partEq = new BinaryPredicateOperator(BinaryType.EQ, part, ConstantOperator.createInt(1));
            // no row has id 100: a count skipping files by it would keep nothing
            ScalarOperator idEq = new BinaryPredicateOperator(BinaryType.EQ, id, ConstantOperator.createInt(100));
            com.starrocks.sql.optimizer.statistics.Statistics counted = splitStatistics(metadata, optimizer, table,
                    columns, Utils.compoundAnd(partEq, idEq), version);
            assertEquals(2, counted.getOutputRowCount());
            assertEquals(List.of(partEq), counted.getAppliedConjuncts());

            // another scan of the version, on its own references
            ColumnRefOperator otherId = new ColumnRefOperator(11, INT, "id", true);
            ColumnRefOperator otherPart = new ColumnRefOperator(12, INT, "part", true);
            ScalarOperator otherPartEq = new BinaryPredicateOperator(BinaryType.EQ, otherPart,
                    ConstantOperator.createInt(1));
            ScanStatsPlan first = metadata.planFileStatistics(new ScanStatsRequest(optimizer, table.getCatalogName(),
                    table, columns, null, partEq, -1, version));
            ScanStatsPlan second = metadata.planFileStatistics(new ScanStatsRequest(optimizer,
                    table.getCatalogName(), table,
                    Map.of(otherId, new Column("id", INT), otherPart, new Column("part", INT)), null, otherPartEq, -1,
                    version));
            assertEquals(first.cacheKey(), second.cacheKey());
            // an incremental read is not counted from the pinned end snapshot
            long latest = nativeTable.latestSnapshot().orElseThrow().id();
            assertNull(metadata.planFileStatistics(new ScanStatsRequest(optimizer, table.getCatalogName(), table,
                    columns, null, partEq, -1, TvrTableDelta.of(Optional.of(latest - 1), Optional.of(latest)))));
            com.starrocks.sql.optimizer.statistics.Statistics reused =
                    second.requestView().apply(first.collector().collect(ScanStatsDeadline.NONE, true));
            assertEquals(2, reused.getOutputRowCount());
            assertEquals(List.of(otherPartEq), reused.getAppliedConjuncts());
            // a report holding a conjunct the scan does not have is not reused
            assertNull(second.requestView().apply(com.starrocks.sql.optimizer.statistics.Statistics.buildFrom(counted)
                    .setAppliedConjuncts(List.of(idEq)).build()));
        } finally {
            ConnectContext.remove();
            FileUtils.deleteDirectory(tmpDir.toFile());
        }
    }

    private static long plannedRowCount(List<RemoteFileInfo> files) {
        return ((PaimonRemoteFileDesc) files.get(0).getFiles().get(0)).getPaimonSplitsInfo()
                .getPaimonSplits().stream().mapToLong(Split::rowCount).sum();
    }

    @Test
    public void testPinnedSnapshotPreservesReadSchemaAndPredicateTypes() throws Exception {
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_read_schema_");
        Identifier identifier = Identifier.create("test_db", "reader_schema");
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        context.setQueryId(java.util.UUID.randomUUID());
        context.setThreadLocalInfo();
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())))) {
            catalog.createDatabase(identifier.getDatabaseName(), true);
            catalog.createTable(identifier, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("v", DataTypes.INT())
                    .option(CoreOptions.BUCKET.key(), "-1")
                    .build(), false);
            FileStoreTable written = (FileStoreTable) catalog.getTable(identifier);
            writeRows(written, GenericRow.of(1, 10), GenericRow.of(2, 200), GenericRow.of(3, 30));
            long snapshotId = written.latestSnapshot().orElseThrow().id();
            long snapshotTime = written.latestSnapshot().orElseThrow().timeMillis();
            catalog.alterTable(identifier, SchemaChange.updateColumnType("v", DataTypes.STRING()), false);
            FileStoreTable current = (FileStoreTable) catalog.getTable(identifier);
            assertTrue(current.schema().id() > current.latestSnapshot().orElseThrow().schemaId());

            PaimonMetadata schemaMetadata = new PaimonMetadata("paimon", new HdfsEnvironment(), catalog,
                    new ConnectorProperties(ConnectorType.PAIMON));
            PaimonTable table = (PaimonTable) schemaMetadata.getTable(context, "test_db", "reader_schema");
            ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.GT,
                    new ColumnRefOperator(2, VARCHAR, "v", true), ConstantOperator.createVarchar("100"));
            GetRemoteFilesParams params = new PaimonScanRangeParams(GetRemoteFilesParams.newBuilder()
                    .setFieldNames(List.of("id", "v")).setPredicate(predicate).setLimit(-1)
                    .setTableVersionRange(TvrTableSnapshot.of(snapshotId)));
            for (String mode : List.of("off", "local", "auto", "distributed")) {
                context.getSessionVariable().setPaimonGlobalIndexMode(mode);
                PaimonSplitsInfo planned = ((PaimonRemoteFileDesc) schemaMetadata.getRemoteFiles(table, params)
                        .get(0).getFiles().get(0)).getPaimonSplitsInfo();
                FileStoreTable bound = (FileStoreTable) planned.getNativeTable();
                assertEquals(current.schema().id(), bound.schema().id());
                assertEquals(current.rowType(), bound.rowType());
                assertEquals(String.valueOf(snapshotId), bound.options().get(CoreOptions.SCAN_SNAPSHOT_ID.key()));
                assertEquals(1, planned.getPredicate().size());
                org.apache.paimon.predicate.LeafPredicate leaf =
                        (org.apache.paimon.predicate.LeafPredicate) planned.getPredicate().get(0);
                assertEquals(DataTypes.STRING(), leaf.type());
                assertEquals(List.of(BinaryString.fromString("100")), leaf.literals());
                PaimonReaderSelector selector = new PaimonReaderSelector(bound, List.of("id", "v"));
                for (Split split : planned.getPaimonSplits()) {
                    assertNotEquals(PaimonReaderSelector.Reader.STARROCKS,
                            selector.select(split, com.starrocks.qe.SessionVariable.PaimonReaderMode.AUTO).reader());
                }
                // STRING ordering must be used even though the data file stores INT values.
                assertEquals(List.of(2, 3), readIds(bound, planned));
                PaimonSplitsInfo repeated = ((PaimonRemoteFileDesc) schemaMetadata.getRemoteFiles(table, params)
                        .get(0).getFiles().get(0)).getPaimonSplitsInfo();
                if ("auto".equals(mode) || "distributed".equals(mode)) {
                    assertNotSame(planned, repeated);
                } else {
                    assertSame(planned.getPaimonSplits(), repeated.getPaimonSplits());
                    assertSame(planned.getNativeTable(), repeated.getNativeTable());
                }
                assertEquals(List.of(2, 3), readIds((FileStoreTable) repeated.getNativeTable(), repeated));
            }

            // Already-resolved historical schemas must also survive attaching scan options.
            for (Map<String, String> historicalOptions : List.of(
                    Map.of(CoreOptions.SCAN_SNAPSHOT_ID.key(), String.valueOf(snapshotId)),
                    Map.of(CoreOptions.SCAN_TIMESTAMP_MILLIS.key(), String.valueOf(snapshotTime)))) {
                FileStoreTable historical = current.copy(historicalOptions);
                assertEquals(written.schema().id(), historical.schema().id());
                new Expectations() {{
                        paimonNativeCatalog.getTable(identifier);
                        result = historical;
                    }};
                PaimonMetadata historicalMetadata = new PaimonMetadata("paimon", new HdfsEnvironment(),
                        paimonNativeCatalog, new ConnectorProperties(ConnectorType.PAIMON));
                PaimonTable historicalTable = (PaimonTable) historicalMetadata.getTable(
                        context, "test_db", "reader_schema");
                GetRemoteFilesParams historicalParams = GetRemoteFilesParams.newBuilder()
                        .setFieldNames(List.of("id", "v")).setLimit(-1)
                        .setTableVersionRange(TvrTableSnapshot.of(
                                historicalOptions.containsKey(CoreOptions.SCAN_TIMESTAMP_MILLIS.key()) ? -1L : snapshotId))
                        .build();
                PaimonSplitsInfo planned = ((PaimonRemoteFileDesc) historicalMetadata
                        .getRemoteFiles(historicalTable, historicalParams).get(0).getFiles().get(0)).getPaimonSplitsInfo();
                assertEquals(historical.rowType(), planned.getNativeTable().rowType());
                assertEquals(List.of(1, 2, 3), readIds((FileStoreTable) planned.getNativeTable(), planned));
            }
        } finally {
            ConnectContext.remove();
            FileUtils.deleteDirectory(tmpDir.toFile());
        }
    }

    private static void createEmptyTable(Catalog catalog, String tableName, boolean dataEvolution) throws Exception {
        Schema.Builder schema = Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("payload", DataTypes.STRING())
                .option(CoreOptions.BUCKET.key(), "-1");
        if (dataEvolution) {
            schema.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                    .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        }
        catalog.createTable(Identifier.create("test_db", tableName), schema.build(), false);
    }

    private static void createEmptyPrimaryKeyTable(Catalog catalog, String tableName) throws Exception {
        Schema schema = Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("payload", DataTypes.STRING())
                .primaryKey("id")
                .option(CoreOptions.BUCKET.key(), "1")
                .build();
        catalog.createTable(Identifier.create("test_db", tableName), schema, false);
    }

    private static PaimonSplitsInfo planEmptyTableSplits(
            PaimonMetadata metadata, ConnectContext context, String tableName, ScalarOperator predicate) {
        PaimonTable table = (PaimonTable) metadata.getTable(context, "test_db", tableName);
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder()
                .setFieldNames(List.of("id", "payload"))
                .setPredicate(predicate)
                .setLimit(-1)
                .setTableVersionRange(TvrTableSnapshot.of(-1L))
                .build();
        RemoteFileInfo remoteFile = metadata.getRemoteFiles(table, params).get(0);
        return ((PaimonRemoteFileDesc) remoteFile.getFiles().get(0)).getPaimonSplitsInfo();
    }

    private static void writeRows(FileStoreTable table, GenericRow... rows) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (GenericRow row : rows) {
                write.write(row);
            }
            commit.commit(write.prepareCommit());
        }
    }

    private static void buildBtreeIndex(FileStoreTable table, String fieldName, java.nio.file.Path tmpDir)
            throws Exception {
        SortedGlobalIndexBuilder builder = new SortedGlobalIndexBuilder(table, "btree").withIndexField(fieldName);
        List<DataSplit> dataSplits = builder.scan().orElseThrow().getRight();
        List<CommitMessage> commitMessages = new ArrayList<>();
        IOManager ioManager = new IOManagerImpl(tmpDir.toString());
        for (DataSplit dataSplit : dataSplits) {
            commitMessages.addAll(builder.build(dataSplit, ioManager));
        }
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(commitMessages);
        }
    }

    private static PaimonSplitsInfo planSplits(
            PaimonMetadata metadata, ConnectContext context, ScalarOperator predicate, long snapshotId) {
        PaimonTable table = (PaimonTable) metadata.getTable(context, "test_db", "indexed_table");
        GetRemoteFilesParams params = new PaimonScanRangeParams(GetRemoteFilesParams.newBuilder()
                .setFieldNames(List.of("id", "payload"))
                .setPredicate(predicate)
                .setLimit(-1)
                .setTableVersionRange(TvrTableSnapshot.of(snapshotId)));
        RemoteFileInfo remoteFile = metadata.getRemoteFiles(table, params).get(0);
        return ((PaimonRemoteFileDesc) remoteFile.getFiles().get(0)).getPaimonSplitsInfo();
    }

    private static List<Integer> readIds(FileStoreTable table, PaimonSplitsInfo splitsInfo) throws Exception {
        RecordReader<InternalRow> reader = table.newReadBuilder()
                .withFilter(splitsInfo.getPredicate())
                .newRead()
                .executeFilter()
                .createReader(splitsInfo.getPaimonSplits());
        List<Integer> ids = new ArrayList<>();
        try (RecordReaderIterator<InternalRow> iterator = new RecordReaderIterator<>(reader)) {
            while (iterator.hasNext()) {
                ids.add(iterator.next().getInt(0));
            }
        }
        Collections.sort(ids);
        return ids;
    }

    @Test
    public void testGetCloudConfiguration() {
        CloudConfiguration cc = metadata.getCloudConfiguration();
        assertEquals(cc.getCloudType(), CloudType.DEFAULT);
    }

    @Test
    public void testGetUpdateTime(@Mocked SnapshotsTable snapshotsTable,
                                  @Mocked RecordReader<InternalRow> recordReader) throws Exception {
        RowType rowType = new RowType(Arrays.asList(
                new DataField(0, "snapshot_id", new BigIntType(false)),
                new DataField(1, "schema_id", new BigIntType(false)),
                new DataField(2, "commit_user", SerializationUtils.newStringType(false)),
                new DataField(3, "commit_identifier", new BigIntType(false)),
                new DataField(4, "commit_kind", SerializationUtils.newStringType(false)),
                new DataField(5, "commit_time", new TimestampType(false, 3)),
                new DataField(6, "base_manifest_list", SerializationUtils.newStringType(false))));

        GenericRow row1 = new GenericRow(1);
        row1.setField(0, Timestamp.fromLocalDateTime(LocalDateTime.of(2023, 1, 1, 0, 0, 0, 0)));

        GenericRow row2 = new GenericRow(1);
        row2.setField(0, Timestamp.fromLocalDateTime(LocalDateTime.of(2023, 2, 1, 0, 0, 0, 0)));

        new MockUp<RecordReaderIterator>() {
            private int callCount;
            private final GenericRow[] elements = {row1, row2};
            private final boolean[] hasNextOutputs = {true, true, false};

            @Mock
            public boolean hasNext() {
                if (callCount < hasNextOutputs.length) {
                    return hasNextOutputs[callCount];
                }
                return false;
            }

            @Mock
            public InternalRow next() {
                if (callCount < elements.length) {
                    return elements[callCount++];
                }
                return null;
            }
        };
        new Expectations() {
            {
                paimonNativeCatalog.getTable((Identifier) any);
                result = snapshotsTable;
                snapshotsTable.rowType();
                result = rowType;
                snapshotsTable.newReadBuilder().withProjection((int[]) any).newRead().createReader((TableScan.Plan) any);
                result = recordReader;
            }
        };

        long updateTime = metadata.getTableUpdateTime("db1", "tbl1");
        assertEquals(1675180800000L, updateTime);
    }

    @Test
    public void testPrunePaimonPartition() {
        new MockUp<MetadataMgr>() {
            @Mock
            public List<RemoteFileInfo> getRemoteFiles(Table table, GetRemoteFilesParams params) {
                return Lists.newArrayList(RemoteFileInfo.builder()
                        .setFiles(Lists.newArrayList(PaimonRemoteFileDesc.createPaimonRemoteFileDesc(
                                new PaimonSplitsInfo(null, Lists.newArrayList((Split) splits.get(0))))))
                        .build());
            }
        };

        PaimonTable paimonTable = (PaimonTable) metadata.getTable(connectContext, "db1", "tbl1");

        ExternalScanPartitionPruneRule rule0 = new ExternalScanPartitionPruneRule();

        ColumnRefOperator colRef1 = new ColumnRefOperator(1, IntegerType.INT, "f2", true);
        Column col1 = new Column("f2", IntegerType.INT, true);
        ColumnRefOperator colRef2 = new ColumnRefOperator(2, StringType.STRING, "dt", true);
        Column col2 = new Column("dt", StringType.STRING, true);

        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<>();
        Map<Column, ColumnRefOperator> columnMetaToColRefMap = new HashMap<>();
        colRefToColumnMetaMap.put(colRef1, col1);
        colRefToColumnMetaMap.put(colRef1, col1);
        columnMetaToColRefMap.put(col2, colRef2);
        columnMetaToColRefMap.put(col2, colRef2);
        OptExpression scan =
                new OptExpression(new LogicalPaimonScanOperator(paimonTable, colRefToColumnMetaMap, columnMetaToColRefMap,
                        -1, null));
        rule0.transform(scan, OptimizerFactory.mockContext(new ColumnRefFactory()));
        assertEquals(1, ((LogicalPaimonScanOperator) scan.getOp()).getScanOperatorPredicates()
                .getSelectedPartitionIds().size());
    }

    @Test
    public void testGetTableStatistics() {
        String stats = "{\n" +
                "  \"snapshotId\" : 2,\n" +
                "  \"schemaId\" : 0,\n" +
                "  \"mergedRecordCount\" : 7,\n" +
                "  \"mergedRecordSize\" : 12807,\n" +
                "  \"colStats\" : {\n" +
                "    \"dt\" : {\n" +
                "      \"colId\" : 4,\n" +
                "      \"distinctCount\" : 3,\n" +
                "      \"nullCount\" : 0,\n" +
                "      \"avgLen\" : 8,\n" +
                "      \"maxLen\" : 8\n" +
                "    },\n" +
                "    \"acount\" : {\n" +
                "      \"colId\" : 2,\n" +
                "      \"distinctCount\" : 4,\n" +
                "      \"min\" : \"0.0\",\n" +
                "      \"max\" : \"5.3\",\n" +
                "      \"nullCount\" : 1,\n" +
                "      \"avgLen\" : 8,\n" +
                "      \"maxLen\" : 8\n" +
                "    },\n" +
                "    \"flag\" : {\n" +
                "      \"colId\" : 3,\n" +
                "      \"distinctCount\" : 2,\n" +
                "      \"min\" : \"false\",\n" +
                "      \"max\" : \"true\",\n" +
                "      \"nullCount\" : 1,\n" +
                "      \"avgLen\" : 1,\n" +
                "      \"maxLen\" : 1\n" +
                "    },\n" +
                "    \"create_time\" : {\n" +
                "      \"colId\" : 5,\n" +
                "      \"distinctCount\" : 2,\n" +
                "      \"min\" : \"2024-08-07 17:06:00\",\n" +
                "      \"max\" : \"2024-08-08 17:06:00\",\n" +
                "      \"nullCount\" : 1,\n" +
                "      \"avgLen\" : 8,\n" +
                "      \"maxLen\" : 8\n" +
                "    },\n" +
                "    \"user_id\" : {\n" +
                "      \"colId\" : 0,\n" +
                "      \"distinctCount\" : 3,\n" +
                "      \"min\" : \"1\",\n" +
                "      \"max\" : \"3\",\n" +
                "      \"nullCount\" : 1,\n" +
                "      \"avgLen\" : 4,\n" +
                "      \"maxLen\" : 4\n" +
                "    },\n" +
                "    \"behavior\" : {\n" +
                "      \"colId\" : 1,\n" +
                "      \"distinctCount\" : 4,\n" +
                "      \"nullCount\" : 1,\n" +
                "      \"avgLen\" : 2,\n" +
                "      \"maxLen\" : 2\n" +
                "    }\n" +
                "  }\n" +
                "}";
        Statistics statistics = JsonSerdeUtil.fromJson(stats, Statistics.class);
        Map<String, ColStats<?>> colStatsMap = statistics.colStats();
        for (String col : colStatsMap.keySet()) {
            DataType dataType = null;
            if (col.equals("user_id")) {
                dataType = new IntType(true);
            }
            if (col.equals("behavior") || col.equals("dt")) {
                dataType = new CharType(20);
            }
            if (col.equals("acount")) {
                dataType = new DoubleType(true);
            }
            if (col.equals("create_time")) {
                dataType = new LocalZonedTimestampType(6);
            }
            if (col.equals("flag")) {
                dataType = new BooleanType(true);
            }
            colStatsMap.get(col).deserializeFieldsFromString(dataType);

        }
        new Expectations() {
            {
                nativeTable.statistics();
                result = Optional.of(statistics);
            }
        };
        PaimonTable paimonTable =
                new PaimonTable("paimon", "db1", "tbl1", Lists.newArrayList(), nativeTable);
        optimizerContext.getSessionVariable().setEnablePaimonColumnStatistics(true);

        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<ColumnRefOperator, Column>();
        ColumnRefOperator columnRefOperator1 = new ColumnRefOperator(3, IntegerType.INT, "user_id", true);
        ColumnRefOperator columnRefOperator2 = new ColumnRefOperator(4, StringType.STRING, "behavior", true);
        ColumnRefOperator columnRefOperator3 = new ColumnRefOperator(5, FloatType.DOUBLE, "acount", true);
        ColumnRefOperator columnRefOperator4 = new ColumnRefOperator(6, com.starrocks.type.BooleanType.BOOLEAN, "flag", true);
        ColumnRefOperator columnRefOperator5 = new ColumnRefOperator(7, StringType.STRING, "dt", true);
        ColumnRefOperator columnRefOperator6 = new ColumnRefOperator(8, DateType.DATETIME, "create_time", true);
        ColumnRefOperator columnRefOperator7 = new ColumnRefOperator(9, ArrayType.ARRAY_BIGINT, "list", true);

        colRefToColumnMetaMap.put(columnRefOperator1, new Column("user_id", IntegerType.INT));
        colRefToColumnMetaMap.put(columnRefOperator2, new Column("behavior", StringType.STRING));
        colRefToColumnMetaMap.put(columnRefOperator3, new Column("acount", FloatType.DOUBLE));
        colRefToColumnMetaMap.put(columnRefOperator4, new Column("flag", com.starrocks.type.BooleanType.BOOLEAN));
        colRefToColumnMetaMap.put(columnRefOperator5, new Column("dt", StringType.STRING));
        colRefToColumnMetaMap.put(columnRefOperator6, new Column("create_time", DateType.DATETIME));
        colRefToColumnMetaMap.put(columnRefOperator7, new Column("list", ArrayType.ARRAY_BIGINT));

        com.starrocks.sql.optimizer.statistics.Statistics tableStatistics =
                metadata.getTableStatistics(optimizerContext, paimonTable, colRefToColumnMetaMap,
                        null, null, -1, null);
        assertEquals(tableStatistics.getColumnStatistics().size(), colRefToColumnMetaMap.size());
        // the whole table's record count: none of the scan predicate is in it
        assertEquals(List.of(), tableStatistics.getAppliedConjuncts());
    }

    @Test
    public void testBuildColumnStatisticAverageRowSize() {
        // Case 1: avgLen is present — averageRowSize should use avgLen (4), not nullCount (1000)
        String statsWithAvgLen = "{\n" +
                "  \"snapshotId\" : 1,\n" +
                "  \"schemaId\" : 0,\n" +
                "  \"mergedRecordCount\" : 5000,\n" +
                "  \"mergedRecordSize\" : 40000,\n" +
                "  \"colStats\" : {\n" +
                "    \"id\" : {\n" +
                "      \"colId\" : 0,\n" +
                "      \"distinctCount\" : 5000,\n" +
                "      \"min\" : \"1\",\n" +
                "      \"max\" : \"5000\",\n" +
                "      \"nullCount\" : 1000,\n" +
                "      \"avgLen\" : 4,\n" +
                "      \"maxLen\" : 4\n" +
                "    }\n" +
                "  }\n" +
                "}";
        Statistics statistics1 = JsonSerdeUtil.fromJson(statsWithAvgLen, Statistics.class);
        statistics1.colStats().get("id").deserializeFieldsFromString(new IntType(true));

        new Expectations() {
            {
                nativeTable.statistics();
                result = Optional.of(statistics1);
            }
        };
        PaimonTable paimonTable1 =
                new PaimonTable("paimon", "db1", "tbl1", Lists.newArrayList(), nativeTable);
        optimizerContext.getSessionVariable().setEnablePaimonColumnStatistics(true);

        Map<ColumnRefOperator, Column> colRefMap1 = new HashMap<>();
        ColumnRefOperator idRef = new ColumnRefOperator(10, IntegerType.INT, "id", true);
        colRefMap1.put(idRef, new Column("id", IntegerType.INT));

        com.starrocks.sql.optimizer.statistics.Statistics result1 =
                metadata.getTableStatistics(optimizerContext, paimonTable1, colRefMap1,
                        null, null, -1, null);

        ColumnStatistic idStat = result1.getColumnStatistic(idRef);
        // averageRowSize should be avgLen (4), NOT nullCount (1000)
        assertEquals(4.0, idStat.getAverageRowSize(), 0.001);

        // Case 2: avgLen is absent — averageRowSize should fall back to type size
        String statsWithoutAvgLen = "{\n" +
                "  \"snapshotId\" : 1,\n" +
                "  \"schemaId\" : 0,\n" +
                "  \"mergedRecordCount\" : 100,\n" +
                "  \"mergedRecordSize\" : 800,\n" +
                "  \"colStats\" : {\n" +
                "    \"score\" : {\n" +
                "      \"colId\" : 1,\n" +
                "      \"distinctCount\" : 50,\n" +
                "      \"min\" : \"0.0\",\n" +
                "      \"max\" : \"99.9\",\n" +
                "      \"nullCount\" : 500\n" +
                "    }\n" +
                "  }\n" +
                "}";
        Statistics statistics2 = JsonSerdeUtil.fromJson(statsWithoutAvgLen, Statistics.class);
        statistics2.colStats().get("score").deserializeFieldsFromString(new DoubleType(true));

        new Expectations() {
            {
                nativeTable.statistics();
                result = Optional.of(statistics2);
            }
        };
        PaimonTable paimonTable2 =
                new PaimonTable("paimon", "db1", "tbl2", Lists.newArrayList(), nativeTable);

        Map<ColumnRefOperator, Column> colRefMap2 = new HashMap<>();
        ColumnRefOperator scoreRef = new ColumnRefOperator(11, FloatType.DOUBLE, "score", true);
        colRefMap2.put(scoreRef, new Column("score", FloatType.DOUBLE));

        com.starrocks.sql.optimizer.statistics.Statistics result2 =
                metadata.getTableStatistics(optimizerContext, paimonTable2, colRefMap2,
                        null, null, -1, null);

        ColumnStatistic scoreStat = result2.getColumnStatistic(scoreRef);
        // Without avgLen, averageRowSize should fall back to type size (DOUBLE = 8 bytes)
        assertEquals(FloatType.DOUBLE.getTypeSize(), scoreStat.getAverageRowSize(), 0.001);
        // Verify it's NOT using nullCount (500) as averageRowSize
        assertTrue(scoreStat.getAverageRowSize() < 100,
                "averageRowSize should not be nullCount (500), should be type size");
    }

    @Test
    public void testGetSnapshotIdFromVersion() throws Exception {

        //1.initialize env、db、table、load data
        java.nio.file.Path tmpDir = Files.createTempDirectory("tmp_");

        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())));

        catalog.createDatabase("test_db", true);

        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("order_id", DataTypes.STRING());
        schemaBuilder.column("order_date", DataTypes.STRING());

        Options options = new Options();
        options.set(CoreOptions.BUCKET, 2);
        options.set(CoreOptions.BUCKET_KEY, "order_id");
        schemaBuilder.options(options.toMap());

        Schema schema = schemaBuilder.build();

        Identifier identifier = Identifier.create("test_db", "test_table");
        catalog.createTable(identifier, schema, true);

        org.apache.paimon.table.Table table = catalog.getTable(identifier);
        StreamWriteBuilder writeBuilder = table.newStreamWriteBuilder();
        StreamTableWrite write = writeBuilder.newWrite();

        List<CommitMessage> messages;
        StreamTableCommit commit = writeBuilder.newCommit();

        //load first batch data, generate snapshot 1
        messages = write.prepareCommit(false, 0);
        GenericRow record1 = GenericRow.of(BinaryString.fromString("1001"), BinaryString.fromString("2025-09-01"));
        GenericRow record2 = GenericRow.of(BinaryString.fromString("1002"), BinaryString.fromString("2025-09-02"));
        write.write(record1);
        write.write(record2);
        commit.commit(0, messages);

        //load second batch data, generate snapshot 2
        messages = write.prepareCommit(false, 1);
        GenericRow record3 = GenericRow.of(BinaryString.fromString("1003"), BinaryString.fromString("2025-09-03"));
        GenericRow record4 = GenericRow.of(BinaryString.fromString("1004"), BinaryString.fromString("2025-09-04"));
        write.write(record3);
        write.write(record4);
        commit.commit(1, messages);

        HdfsEnvironment environment = new HdfsEnvironment();
        ConnectorProperties properties = new ConnectorProperties(ConnectorType.PAIMON);
        PaimonMetadata metadata = new PaimonMetadata("paimon", environment, catalog, properties);
        long snapshotId;
        ConstantOperator constantOperator;
        ConnectorTableVersion tableVersion;

        //2 check
        //2.1 check specify timestamp
        constantOperator = new ConstantOperator("9999-12-31", VARCHAR);
        tableVersion = new ConnectorTableVersion(PointerType.TEMPORAL, constantOperator);
        snapshotId = metadata.getSnapshotIdFromVersion(table, tableVersion);
        assertEquals(snapshotId, 2L);

        constantOperator = new ConstantOperator("9999-12-31 12:00:00", VARCHAR);
        tableVersion = new ConnectorTableVersion(PointerType.TEMPORAL, constantOperator);
        snapshotId = metadata.getSnapshotIdFromVersion(table, tableVersion);
        assertEquals(snapshotId, 2L);

        constantOperator = new ConstantOperator("9999-12-31 12:00:00.100", VARCHAR);
        tableVersion = new ConnectorTableVersion(PointerType.TEMPORAL, constantOperator);
        snapshotId = metadata.getSnapshotIdFromVersion(table, tableVersion);
        assertEquals(snapshotId, 2L);

        constantOperator = new ConstantOperator("9999-12-31aaa", VARCHAR);
        tableVersion = new ConnectorTableVersion(PointerType.TEMPORAL, constantOperator);
        ConnectorTableVersion finalTableVersion1 = tableVersion;
        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Invalid temporal version [9999-12-31aaa]",
                () -> metadata.getSnapshotIdFromVersion(table, finalTableVersion1));

        //2.2 check specify snapshot id
        constantOperator = new ConstantOperator(1, INT);
        tableVersion = new ConnectorTableVersion(PointerType.VERSION, constantOperator);
        snapshotId = metadata.getSnapshotIdFromVersion(table, tableVersion);
        assertEquals(snapshotId, 1L);

        constantOperator = new ConstantOperator("1234", INT);
        tableVersion = new ConnectorTableVersion(PointerType.VERSION, constantOperator);
        ConnectorTableVersion finalTableVersion2 = tableVersion;
        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "test_db.test_table does not include snapshot: 1234",
                () -> metadata.getSnapshotIdFromVersion(table, finalTableVersion2));

        //2.3 check specify tag
        ((FileStoreTable) table).createTag("t_1", 1L); //create tag base snapshot 1
        constantOperator = new ConstantOperator("tag:t_1", VARCHAR);
        tableVersion = new ConnectorTableVersion(PointerType.VERSION, constantOperator);
        snapshotId = metadata.getSnapshotIdFromVersion(table, tableVersion);
        assertEquals(snapshotId, 1L);

        ((FileStoreTable) table).createTag("t_2"); //create tag base latest snapshot
        constantOperator = new ConstantOperator("tag:t_2", VARCHAR);
        tableVersion = new ConnectorTableVersion(PointerType.VERSION, constantOperator);
        snapshotId = metadata.getSnapshotIdFromVersion(table, tableVersion);
        assertEquals(snapshotId, 2L);

        constantOperator = new ConstantOperator("tag:t_not_exist", VARCHAR);
        tableVersion = new ConnectorTableVersion(PointerType.VERSION, constantOperator);
        ConnectorTableVersion finalTableVersion3 = tableVersion;
        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "test_db.test_table does not include tag: t_not_exist",
                () -> metadata.getSnapshotIdFromVersion(table, finalTableVersion3));

        //2.4 check specify branch
        //2.4.1 check branch base exist tag
        ((FileStoreTable) table).createBranch("b_1", "t_1"); //create branch base tag t_1
        constantOperator = new ConstantOperator("branch:b_1", VARCHAR);
        tableVersion = new ConnectorTableVersion(PointerType.VERSION, constantOperator);
        snapshotId = metadata.getSnapshotIdFromVersion(table, tableVersion);
        assertEquals(snapshotId, 1L);

        //2.4.2 check empty branch
        ((FileStoreTable) table).createBranch("b_2"); //create empty  branch
        FileStoreTable tableBranch = ((FileStoreTable) table).switchToBranch("b_2");
        //load first batch data to b_2 branch, generate snapshot 1
        GenericRow record5 = GenericRow.of(BinaryString.fromString("3001"), BinaryString.fromString("2025-09-05"));
        GenericRow record6 = GenericRow.of(BinaryString.fromString("3002"), BinaryString.fromString("2025-09-06"));
        write = tableBranch.newWrite("root");
        commit = tableBranch.newCommit("root");
        write.write(record5);
        write.write(record6);
        messages = write.prepareCommit(false, 0);
        commit.commit(0, messages);
        //load second batch data to b_2 branch, generate snapshot 2
        GenericRow record7 = GenericRow.of(BinaryString.fromString("4001"), BinaryString.fromString("2025-09-07"));
        GenericRow record8 = GenericRow.of(BinaryString.fromString("4002"), BinaryString.fromString("2025-09-08"));
        write = tableBranch.newWrite("root");
        commit = tableBranch.newCommit("root");
        write.write(record7);
        write.write(record8);
        messages = write.prepareCommit(false, 1);
        commit.commit(1, messages);

        constantOperator = new ConstantOperator("branch:b_2", VARCHAR);
        tableVersion = new ConnectorTableVersion(PointerType.VERSION, constantOperator);
        snapshotId = metadata.getSnapshotIdFromVersion(table, tableVersion);
        assertEquals(snapshotId, 2L);

        //2.4.3 check not exist branch
        constantOperator = new ConstantOperator("branch:b_not_exist", VARCHAR);
        tableVersion = new ConnectorTableVersion(PointerType.VERSION, constantOperator);
        ConnectorTableVersion finalTableVersion4 = tableVersion;
        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "test_db.test_table does not include branch: b_not_exist",
                () -> metadata.getSnapshotIdFromVersion(table, finalTableVersion4));

        //2.5 check other error format specify
        constantOperator = new ConstantOperator("branchabcd:b_1", VARCHAR);
        tableVersion = new ConnectorTableVersion(PointerType.VERSION, constantOperator);
        ConnectorTableVersion finalTableVersion5 = tableVersion;
        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Please input correct format like branch:branch_name or tag:tag_name",
                () -> metadata.getSnapshotIdFromVersion(table, finalTableVersion5));

        //3 clean env
        catalog.dropTable(identifier, true);
        catalog.dropDatabase("test_db", true, true);
        Files.delete(tmpDir);
    }

    @Test
    public void testGetTableVersionRange() throws Exception {
        //1.initialize env、db、table、load data
        java.nio.file.Path tmpDir = Files.createTempDirectory("tmp_");

        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())));

        catalog.createDatabase("test_db", true);

        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("order_id", DataTypes.STRING());
        schemaBuilder.column("order_date", DataTypes.STRING());

        Options options = new Options();
        options.set(CoreOptions.BUCKET, 2);
        options.set(CoreOptions.BUCKET_KEY, "order_id");
        schemaBuilder.options(options.toMap());

        Schema schema = schemaBuilder.build();

        Identifier identifier = Identifier.create("test_db", "test_table");
        catalog.createTable(identifier, schema, true);

        com.starrocks.catalog.Table table = metadata.getTable(connectContext, "test_db", "test_table");
        PaimonTable paimonTable = (PaimonTable) table;
        org.apache.paimon.table.Table nativeTable = catalog.getTable(identifier);
        StreamWriteBuilder writeBuilder = nativeTable.newStreamWriteBuilder();
        StreamTableWrite write = writeBuilder.newWrite();

        List<CommitMessage> messages;
        StreamTableCommit commit = writeBuilder.newCommit();

        //load first batch data, generate snapshot 1
        messages = write.prepareCommit(false, 0);
        GenericRow record1 = GenericRow.of(BinaryString.fromString("1001"), BinaryString.fromString("2025-09-01"));
        GenericRow record2 = GenericRow.of(BinaryString.fromString("1002"), BinaryString.fromString("2025-09-02"));
        write.write(record1);
        write.write(record2);
        commit.commit(0, messages);

        //load second batch data, generate snapshot 2
        messages = write.prepareCommit(false, 1);
        GenericRow record3 = GenericRow.of(BinaryString.fromString("1003"), BinaryString.fromString("2025-09-03"));
        GenericRow record4 = GenericRow.of(BinaryString.fromString("1004"), BinaryString.fromString("2025-09-04"));
        write.write(record3);
        write.write(record4);
        commit.commit(1, messages);
        paimonTable.setPaimonNativeTable(nativeTable);

        HdfsEnvironment environment = new HdfsEnvironment();
        ConnectorProperties properties = new ConnectorProperties(ConnectorType.PAIMON);
        PaimonMetadata metadata = new PaimonMetadata("paimon", environment, catalog, properties);
        ConstantOperator constantOperator;

        //2 check
        //2.1 check startVersion and endVersion are empty
        Optional<ConnectorTableVersion> startVersion = Optional.empty();
        Optional<ConnectorTableVersion> endVersion = Optional.empty();
        TvrVersionRange tvrVersionRange = metadata.getTableVersionRange("test_db", table, startVersion, endVersion);
        assertEquals(tvrVersionRange.toString(), "Snapshot@(2)");

        //2.2 check startVersion is empty, endVersion is not empty
        startVersion = Optional.empty();
        constantOperator = new ConstantOperator(1, INT);
        endVersion = Optional.of(new ConnectorTableVersion(PointerType.VERSION, constantOperator));
        tvrVersionRange = metadata.getTableVersionRange("test_db", table, startVersion, endVersion);
        assertEquals(tvrVersionRange.toString(), "Delta@[MIN,1]");

        //3 clean env
        catalog.dropTable(identifier, true);
        catalog.dropDatabase("test_db", true, true);
        Files.delete(tmpDir);
    }

    @Test
    public void testTruncateTable() throws Exception {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        NodeMgr nodeMgr = new NodeMgr();
        Frontend frontend = new Frontend(0, FrontendNodeType.LEADER, "", "localhost", 0);
        frontend.setAlive(true);

        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                minTimes = 0;
                result = globalStateMgr;
            }
        };

        new Expectations(globalStateMgr) {
            {
                globalStateMgr.getNodeMgr();
                minTimes = 0;
                result = nodeMgr;
            }
        };

        new Expectations(nodeMgr) {
            {
                nodeMgr.getMySelf();
                minTimes = 0;
                result = frontend;
            }
        };

        new Expectations(frontend) {
            {
                frontend.getFeVersion();
                minTimes = 0;
                result = "test-version";
            }
        };

        // 1 create catalog and table
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_truncate_test");
        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())));

        catalog.createDatabase("test_db", true);
        Schema schema = Schema.newBuilder()
                .column("id", org.apache.paimon.types.DataTypes.STRING())
                .column("name", org.apache.paimon.types.DataTypes.STRING())
                .build();

        Identifier identifier = Identifier.create("test_db", "test_table");
        catalog.createTable(identifier, schema, true);

        // insert data
        org.apache.paimon.table.Table nativeTable = catalog.getTable(identifier);
        BatchWriteBuilder writeBuilder = nativeTable.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        BatchTableCommit commit = writeBuilder.newCommit();

        GenericRow record1 = GenericRow.of(BinaryString.fromString("1"), BinaryString.fromString("test1"));
        GenericRow record2 = GenericRow.of(BinaryString.fromString("2"), BinaryString.fromString("test2"));
        write.write(record1);
        write.write(record2);
        List<CommitMessage> messages = write.prepareCommit();
        commit.commit(messages);

        // verify data exists before truncate
        long rowCountBefore = getRowCountFromTable(nativeTable);
        assertTrue(rowCountBefore > 0);

        // create PaimonMetadata and truncate the table
        HdfsEnvironment environment = new HdfsEnvironment();
        ConnectorProperties properties = new ConnectorProperties(ConnectorType.PAIMON);
        PaimonMetadata metadata = new PaimonMetadata("paimon", environment, catalog, properties);

        TruncateTableStmt truncateTableStmt = new TruncateTableStmt(
                new TableRef(QualifiedName.of(List.of("paimon", "test_db", "test_table")), null, NodePosition.ZERO));
        metadata.truncateTable(truncateTableStmt, new ConnectContext());

        // verify data is deleted after truncate
        nativeTable = catalog.getTable(identifier);
        long rowCountAfter = getRowCountFromTable(nativeTable);
        assertEquals(0, rowCountAfter);

        // clean env
        catalog.dropTable(identifier, true);
        catalog.dropDatabase("test_db", true, true);
        Files.delete(tmpDir);
    }

    @Test
    public void testTruncatePartitionedTable() throws Exception {
        // Create catalog and partitioned table
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_truncate_partition_test");
        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())));

        catalog.createDatabase("test_db", true);
        Schema schema = Schema.newBuilder()
                .column("id", org.apache.paimon.types.DataTypes.STRING())
                .column("dt", org.apache.paimon.types.DataTypes.STRING())
                .column("name", org.apache.paimon.types.DataTypes.STRING())
                .partitionKeys("dt")
                .build();

        Identifier identifier = Identifier.create("test_db", "test_partitioned_table");
        catalog.createTable(identifier, schema, true);

        // Insert data into different partitions
        org.apache.paimon.table.Table nativeTable = catalog.getTable(identifier);
        BatchWriteBuilder writeBuilder = nativeTable.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        BatchTableCommit commit = writeBuilder.newCommit();

        // Insert data for partition dt='2023-11-20'
        GenericRow record1 = GenericRow.of(
                BinaryString.fromString("1"),
                BinaryString.fromString("2023-11-20"),
                BinaryString.fromString("test1"));
        // Insert data for partition dt='2023-11-21'
        GenericRow record2 = GenericRow.of(
                BinaryString.fromString("2"),
                BinaryString.fromString("2023-11-21"),
                BinaryString.fromString("test2"));
        // Insert data for partition dt='2023-11-20' again
        GenericRow record3 = GenericRow.of(
                BinaryString.fromString("3"),
                BinaryString.fromString("2023-11-20"),
                BinaryString.fromString("test3"));

        write.write(record1);
        write.write(record2);
        write.write(record3);
        List<CommitMessage> messages = write.prepareCommit();
        commit.commit(messages);

        // Verify data exists before truncate
        long rowCountBefore = getRowCountFromTable(nativeTable);
        assertEquals(3, rowCountBefore);

        // Create PaimonMetadata and truncate partition dt='2023-11-20'
        HdfsEnvironment environment = new HdfsEnvironment();
        ConnectorProperties properties = new ConnectorProperties(ConnectorType.PAIMON);
        PaimonMetadata metadata = new PaimonMetadata("paimon", environment, catalog, properties);

        // TRUNCATE TABLE paimon.test_db.test_partitioned_table PARTITION (dt='2023-11-20')
        KeyPartitionRef keyPartitionRef = new KeyPartitionRef(
                Lists.newArrayList("dt"),
                Lists.newArrayList(new StringLiteral("2023-11-20")),
                NodePosition.ZERO);
        TableRef tableRef = new TableRef(
                QualifiedName.of(List.of("paimon", "test_db", "test_partitioned_table")),
                null,
                NodePosition.ZERO);
        TruncateTablePartitionStmt truncateTableStmt = new TruncateTablePartitionStmt(tableRef, keyPartitionRef);
        metadata.truncateTable(truncateTableStmt, new ConnectContext());

        // Verify only partition dt='2023-11-20' is truncated, dt='2023-11-21' remains
        nativeTable = catalog.getTable(identifier);
        long rowCountAfter = getRowCountFromTable(nativeTable);
        assertEquals(1, rowCountAfter); // Only record2 (dt='2023-11-21') remains

        // Clean env
        catalog.dropTable(identifier, true);
        catalog.dropDatabase("test_db", true, true);
        Files.delete(tmpDir);
    }

    @Test
    public void testTruncatePartitionedTableWithMultiplePartitionColumns() throws Exception {
        // Create catalog and table with multiple partition columns
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_truncate_multi_partition_test");
        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())));

        catalog.createDatabase("test_db", true);
        Schema schema = Schema.newBuilder()
                .column("id", org.apache.paimon.types.DataTypes.STRING())
                .column("dt", org.apache.paimon.types.DataTypes.STRING())
                .column("region", org.apache.paimon.types.DataTypes.STRING())
                .column("name", org.apache.paimon.types.DataTypes.STRING())
                .partitionKeys("dt", "region")
                .build();

        Identifier identifier = Identifier.create("test_db", "test_multi_partition_table");
        catalog.createTable(identifier, schema, true);

        // Insert data
        org.apache.paimon.table.Table nativeTable = catalog.getTable(identifier);
        BatchWriteBuilder writeBuilder = nativeTable.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        BatchTableCommit commit = writeBuilder.newCommit();

        // Insert data for (dt='2023-11-20', region='us')
        GenericRow record1 = GenericRow.of(
                BinaryString.fromString("1"),
                BinaryString.fromString("2023-11-20"),
                BinaryString.fromString("us"),
                BinaryString.fromString("test1"));
        // Insert data for (dt='2023-11-20', region='cn')
        GenericRow record2 = GenericRow.of(
                BinaryString.fromString("2"),
                BinaryString.fromString("2023-11-20"),
                BinaryString.fromString("cn"),
                BinaryString.fromString("test2"));
        // Insert data for (dt='2023-11-21', region='us')
        GenericRow record3 = GenericRow.of(
                BinaryString.fromString("3"),
                BinaryString.fromString("2023-11-21"),
                BinaryString.fromString("us"),
                BinaryString.fromString("test3"));

        write.write(record1);
        write.write(record2);
        write.write(record3);
        List<CommitMessage> messages = write.prepareCommit();
        commit.commit(messages);

        // Verify data exists
        long rowCountBefore = getRowCountFromTable(nativeTable);
        assertEquals(3, rowCountBefore);

        // Create PaimonMetadata and truncate partition (dt='2023-11-20', region='us')
        HdfsEnvironment environment = new HdfsEnvironment();
        ConnectorProperties properties = new ConnectorProperties(ConnectorType.PAIMON);
        PaimonMetadata metadata = new PaimonMetadata("paimon", environment, catalog, properties);

        // TRUNCATE TABLE paimon.test_db.test_multi_partition_table PARTITION (dt='2023-11-20', region='us')
        KeyPartitionRef keyPartitionRef = new KeyPartitionRef(
                Lists.newArrayList("dt", "region"),
                Lists.newArrayList(
                        new StringLiteral("2023-11-20"),
                        new StringLiteral("us")),
                NodePosition.ZERO);
        TableRef tableRef = new TableRef(
                QualifiedName.of(List.of("paimon", "test_db", "test_multi_partition_table")),
                null,
                NodePosition.ZERO);
        TruncateTablePartitionStmt truncateTableStmt = new TruncateTablePartitionStmt(tableRef, keyPartitionRef);
        metadata.truncateTable(truncateTableStmt, new ConnectContext());

        // Verify only (dt='2023-11-20', region='us') is truncated
        nativeTable = catalog.getTable(identifier);
        long rowCountAfter = getRowCountFromTable(nativeTable);
        assertEquals(2, rowCountAfter); // record2 and record3 remain

        // Clean env
        catalog.dropTable(identifier, true);
        catalog.dropDatabase("test_db", true, true);
        Files.delete(tmpDir);
    }

    @Test
    public void testTruncatePartitionedTableWithPartialPartitionSpec() throws Exception {
        // Test truncating with only one partition column when table has multiple partition columns
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_truncate_partial_partition_test");
        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())));

        catalog.createDatabase("test_db", true);
        Schema schema = Schema.newBuilder()
                .column("id", org.apache.paimon.types.DataTypes.STRING())
                .column("dt", org.apache.paimon.types.DataTypes.STRING())
                .column("region", org.apache.paimon.types.DataTypes.STRING())
                .column("name", org.apache.paimon.types.DataTypes.STRING())
                .partitionKeys("dt", "region")
                .build();

        Identifier identifier = Identifier.create("test_db", "test_partial_partition_table");
        catalog.createTable(identifier, schema, true);

        // Insert data
        org.apache.paimon.table.Table nativeTable = catalog.getTable(identifier);
        BatchWriteBuilder writeBuilder = nativeTable.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        BatchTableCommit commit = writeBuilder.newCommit();

        // Insert data for (dt='2023-11-20', region='us')
        GenericRow record1 = GenericRow.of(
                BinaryString.fromString("1"),
                BinaryString.fromString("2023-11-20"),
                BinaryString.fromString("us"),
                BinaryString.fromString("test1"));
        // Insert data for (dt='2023-11-20', region='cn')
        GenericRow record2 = GenericRow.of(
                BinaryString.fromString("2"),
                BinaryString.fromString("2023-11-20"),
                BinaryString.fromString("cn"),
                BinaryString.fromString("test2"));
        // Insert data for (dt='2023-11-21', region='us')
        GenericRow record3 = GenericRow.of(
                BinaryString.fromString("3"),
                BinaryString.fromString("2023-11-21"),
                BinaryString.fromString("us"),
                BinaryString.fromString("test3"));

        write.write(record1);
        write.write(record2);
        write.write(record3);
        List<CommitMessage> messages = write.prepareCommit();
        commit.commit(messages);

        // Verify data exists
        long rowCountBefore = getRowCountFromTable(nativeTable);
        assertEquals(3, rowCountBefore);

        // Create PaimonMetadata and truncate with partial partition spec (only dt='2023-11-20')
        // This should truncate all partitions where dt='2023-11-20' (both region='us' and region='cn')
        HdfsEnvironment environment = new HdfsEnvironment();
        ConnectorProperties properties = new ConnectorProperties(ConnectorType.PAIMON);
        PaimonMetadata metadata = new PaimonMetadata("paimon", environment, catalog, properties);

        // TRUNCATE TABLE paimon.test_db.test_partial_partition_table PARTITION (dt='2023-11-20')
        KeyPartitionRef keyPartitionRef = new KeyPartitionRef(
                Lists.newArrayList("dt"),
                Lists.newArrayList(new StringLiteral("2023-11-20")),
                NodePosition.ZERO);
        TableRef tableRef = new TableRef(
                QualifiedName.of(List.of("paimon", "test_db", "test_partial_partition_table")),
                null,
                NodePosition.ZERO);
        TruncateTablePartitionStmt truncateTableStmt = new TruncateTablePartitionStmt(tableRef, keyPartitionRef);
        metadata.truncateTable(truncateTableStmt, new ConnectContext());

        // Verify all partitions with dt='2023-11-20' are truncated
        nativeTable = catalog.getTable(identifier);
        long rowCountAfter = getRowCountFromTable(nativeTable);
        assertEquals(1, rowCountAfter); // Only record3 (dt='2023-11-21', region='us') remains

        // Clean env
        catalog.dropTable(identifier, true);
        catalog.dropDatabase("test_db", true, true);
        Files.delete(tmpDir);
    }

    @Test
    public void testTruncateTableNotExist() {
        // Test truncate on non-existent table
        java.nio.file.Path tmpDir = null;
        try {
            tmpDir = Files.createTempDirectory("paimon_truncate_not_exist_test");
            Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())));

            catalog.createDatabase("test_db", true);

            HdfsEnvironment environment = new HdfsEnvironment();
            ConnectorProperties properties = new ConnectorProperties(ConnectorType.PAIMON);
            PaimonMetadata metadata = new PaimonMetadata("paimon", environment, catalog, properties);

            TableRef tableRef = new TableRef(
                    QualifiedName.of(List.of("paimon", "test_db", "non_existent_table")),
                    null,
                    NodePosition.ZERO);
            TruncateTableStmt truncateTableStmt = new TruncateTableStmt(tableRef);

            ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                    "Failed to truncate paimon table: test_db.non_existent_table, table does not exist",
                    () -> metadata.truncateTable(truncateTableStmt, new ConnectContext()));

            catalog.dropDatabase("test_db", true, true);
            Files.delete(tmpDir);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    public void testTruncateTableWithException(@Mocked org.apache.paimon.table.Table mockTable,
                                               @Mocked BatchWriteBuilder mockWriteBuilder,
                                               @Mocked BatchTableCommit mockCommit) throws Exception {
        // Test exception handling in truncateTable
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_truncate_exception_test");
        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())));

        catalog.createDatabase("test_db", true);
        Schema schema = Schema.newBuilder()
                .column("id", org.apache.paimon.types.DataTypes.STRING())
                .column("name", org.apache.paimon.types.DataTypes.STRING())
                .build();

        Identifier identifier = Identifier.create("test_db", "test_table");
        catalog.createTable(identifier, schema, true);

        HdfsEnvironment environment = new HdfsEnvironment();
        ConnectorProperties properties = new ConnectorProperties(ConnectorType.PAIMON);
        PaimonMetadata metadata = new PaimonMetadata("paimon", environment, catalog, properties);

        // Mock Catalog.getTable() to return mockTable
        new Expectations(catalog) {
            {
                catalog.getTable(identifier);
                result = mockTable;
            }
        };

        // Mock Table.newBatchWriteBuilder() to return mockWriteBuilder
        // Note: For interfaces, use Expectations() without parameter
        new Expectations() {
            {
                mockTable.newBatchWriteBuilder();
                result = mockWriteBuilder;
            }
        };

        // Mock BatchWriteBuilder.newCommit() to return mockCommit
        // Note: For interfaces, use Expectations() without parameter
        new Expectations() {
            {
                mockWriteBuilder.newCommit();
                result = mockCommit;
            }
        };

        // Mock BatchTableCommit.truncateTable() to throw exception
        // Note: For interfaces, use Expectations() without parameter
        new Expectations() {
            {
                mockCommit.truncateTable();
                result = new RuntimeException("Mock exception for testing");
            }
        };

        TruncateTableStmt truncateTableStmt = new TruncateTableStmt(
                new TableRef(QualifiedName.of(List.of("paimon", "test_db", "test_table")), null, NodePosition.ZERO));

        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Failed to truncate paimon table: test_db.test_table, error: Mock exception for testing",
                () -> metadata.truncateTable(truncateTableStmt, new ConnectContext()));

        catalog.dropTable(identifier, true);
        catalog.dropDatabase("test_db", true, true);
        Files.delete(tmpDir);
    }

    @Test
    public void testTruncatePartitionWithNonLiteralExpr() throws Exception {
        // Test buildPartitionMap with non-LiteralExpr
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_truncate_non_literal_test");
        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())));

        catalog.createDatabase("test_db", true);
        Schema schema = Schema.newBuilder()
                .column("id", org.apache.paimon.types.DataTypes.STRING())
                .column("dt", org.apache.paimon.types.DataTypes.STRING())
                .partitionKeys("dt")
                .build();

        Identifier identifier = Identifier.create("test_db", "test_table");
        catalog.createTable(identifier, schema, true);

        HdfsEnvironment environment = new HdfsEnvironment();
        ConnectorProperties properties = new ConnectorProperties(ConnectorType.PAIMON);
        PaimonMetadata metadata = new PaimonMetadata("paimon", environment, catalog, properties);

        // Create KeyPartitionRef with non-LiteralExpr (use SlotRef as an example)
        SlotRef slotRef = new SlotRef(null, "dt");
        KeyPartitionRef keyPartitionRef = new KeyPartitionRef(
                Lists.newArrayList("dt"),
                Lists.newArrayList(slotRef),
                NodePosition.ZERO);
        TableRef tableRef = new TableRef(
                QualifiedName.of(List.of("paimon", "test_db", "test_table")),
                null,
                NodePosition.ZERO);
        TruncateTablePartitionStmt truncateTableStmt = new TruncateTablePartitionStmt(tableRef, keyPartitionRef);

        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Partition value must be a literal expression, got: SlotRef",
                () -> metadata.truncateTable(truncateTableStmt, new ConnectContext()));

        catalog.dropTable(identifier, true);
        catalog.dropDatabase("test_db", true, true);
        Files.delete(tmpDir);
    }

    @Test
    public void testTruncatePartitionOnUnpartitionedTable() throws Exception {
        // Test truncate partition on unpartitioned table should throw error
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_truncate_unpartitioned_test");
        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())));

        catalog.createDatabase("test_db", true);
        Schema schema = Schema.newBuilder()
                .column("id", org.apache.paimon.types.DataTypes.STRING())
                .column("name", org.apache.paimon.types.DataTypes.STRING())
                .build();

        Identifier identifier = Identifier.create("test_db", "test_table");
        catalog.createTable(identifier, schema, true);

        HdfsEnvironment environment = new HdfsEnvironment();
        ConnectorProperties properties = new ConnectorProperties(ConnectorType.PAIMON);
        PaimonMetadata metadata = new PaimonMetadata("paimon", environment, catalog, properties);

        // Try to truncate partition on unpartitioned table
        KeyPartitionRef keyPartitionRef = new KeyPartitionRef(
                Lists.newArrayList("dt"),
                Lists.newArrayList(new StringLiteral("2023-11-20")),
                NodePosition.ZERO);
        TableRef tableRef = new TableRef(
                QualifiedName.of(List.of("paimon", "test_db", "test_table")),
                null,
                NodePosition.ZERO);
        TruncateTablePartitionStmt truncateTableStmt = new TruncateTablePartitionStmt(tableRef, keyPartitionRef);

        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Table [test_db.test_table] is not partitioned, cannot truncate partitions",
                () -> metadata.truncateTable(truncateTableStmt, new ConnectContext()));

        catalog.dropTable(identifier, true);
        catalog.dropDatabase("test_db", true, true);
        Files.delete(tmpDir);
    }

    @Test
    public void testTruncatePartitionWithInvalidColumnName() throws Exception {
        // Test truncate partition with invalid partition column name
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_truncate_invalid_column_test");
        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())));

        catalog.createDatabase("test_db", true);
        Schema schema = Schema.newBuilder()
                .column("id", org.apache.paimon.types.DataTypes.STRING())
                .column("dt", org.apache.paimon.types.DataTypes.STRING())
                .column("name", org.apache.paimon.types.DataTypes.STRING())
                .partitionKeys("dt")
                .build();

        Identifier identifier = Identifier.create("test_db", "test_table");
        catalog.createTable(identifier, schema, true);

        HdfsEnvironment environment = new HdfsEnvironment();
        ConnectorProperties properties = new ConnectorProperties(ConnectorType.PAIMON);
        PaimonMetadata metadata = new PaimonMetadata("paimon", environment, catalog, properties);

        // Try to truncate partition with invalid column name (invalid_col instead of dt)
        KeyPartitionRef keyPartitionRef = new KeyPartitionRef(
                Lists.newArrayList("invalid_col"),
                Lists.newArrayList(new StringLiteral("2023-11-20")),
                NodePosition.ZERO);
        TableRef tableRef = new TableRef(
                QualifiedName.of(List.of("paimon", "test_db", "test_table")),
                null,
                NodePosition.ZERO);
        TruncateTablePartitionStmt truncateTableStmt = new TruncateTablePartitionStmt(tableRef, keyPartitionRef);

        ExceptionChecker.expectThrowsWithMsg(StarRocksConnectorException.class,
                "Partition names in partition spec do not match table partition columns for table [test_db.test_table]",
                () -> metadata.truncateTable(truncateTableStmt, new ConnectContext()));

        catalog.dropTable(identifier, true);
        catalog.dropDatabase("test_db", true, true);
        Files.delete(tmpDir);
    }

    @Test
    public void testPaimonTruncatePartitionsDirectBehavior() throws Exception {
        // Test Paimon's truncatePartitions API behavior directly when partition doesn't exist
        // This test bypasses StarRocks validation to see what Paimon API does
        java.nio.file.Path tmpDir = Files.createTempDirectory("paimon_direct_truncate_test");
        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tmpDir.toString())));

        catalog.createDatabase("test_db", true);
        Schema schema = Schema.newBuilder()
                .column("id", org.apache.paimon.types.DataTypes.STRING())
                .column("dt", org.apache.paimon.types.DataTypes.STRING())
                .column("name", org.apache.paimon.types.DataTypes.STRING())
                .partitionKeys("dt")
                .build();

        Identifier identifier = Identifier.create("test_db", "test_table");
        catalog.createTable(identifier, schema, true);

        // Insert data only for partition dt='2023-11-20'
        org.apache.paimon.table.Table nativeTable = catalog.getTable(identifier);
        BatchWriteBuilder writeBuilder = nativeTable.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        BatchTableCommit commit = writeBuilder.newCommit();

        GenericRow record1 = GenericRow.of(
                BinaryString.fromString("1"),
                BinaryString.fromString("2023-11-20"),
                BinaryString.fromString("test1"));
        write.write(record1);
        List<CommitMessage> messages = write.prepareCommit();
        commit.commit(messages);
        commit.close();

        // Verify data exists
        long rowCountBefore = getRowCountFromTable(nativeTable);
        assertEquals(1, rowCountBefore);

        // Directly call Paimon's truncatePartitions API with non-existent partition
        // This bypasses StarRocks validation to see Paimon's actual behavior
        BatchTableCommit truncateCommit = nativeTable.newBatchWriteBuilder().newCommit();
        Map<String, String> nonExistentPartition = new HashMap<>();
        nonExistentPartition.put("dt", "2023-12-31"); // This partition doesn't exist

        try {
            // Call Paimon API directly - this will show us what Paimon does
            truncateCommit.truncatePartitions(Collections.singletonList(nonExistentPartition));
            truncateCommit.close();

            // Check if Paimon silently did nothing (no-op) or threw an exception
            // If we reach here, Paimon did not throw an exception
            long rowCountAfter = getRowCountFromTable(nativeTable);
            assertEquals(1, rowCountAfter); // Data should still exist if Paimon did nothing

            // Log the behavior for documentation
            System.out.println("Paimon truncatePartitions with non-existent partition: " +
                    "No exception thrown, operation appears to be a no-op");
        } catch (Exception e) {
            // If Paimon throws an exception, log it
            System.out.println("Paimon truncatePartitions with non-existent partition threw exception: " +
                    e.getClass().getSimpleName() + ": " + e.getMessage());
            truncateCommit.close();
            throw e; // Re-throw to see what exception Paimon throws
        }

        catalog.dropTable(identifier, true);
        catalog.dropDatabase("test_db", true, true);
        Files.delete(tmpDir);
    }

    private long getRowCountFromTable(org.apache.paimon.table.Table table) throws Exception {
        List<org.apache.paimon.table.source.Split> splits = table.newReadBuilder().newScan().plan().splits();
        return PaimonMetadata.getRowCount(splits);
    }

    public void testListPartitionNamesIsolationAcrossTables(@Mocked FileStoreTable mockPaimonTable1,
                                                            @Mocked FileStoreTable mockPaimonTable2)
            throws Catalog.TableNotExistException {

        Options options = new Options();
        options.set(CatalogOptions.CACHE_ENABLED, true);
        Catalog cachingCatalog = CachingCatalog.tryToCreate(paimonNativeCatalog, options);
        PaimonMetadata newMetadata = new PaimonMetadata("test_catalog", new HdfsEnvironment(), cachingCatalog,
                new ConnectorProperties(ConnectorType.PAIMON));

        Identifier tblIdentifier1 = new Identifier("db1", "tbl1");
        List<String> partitionKeys1 = Lists.newArrayList("year", "month");
        Identifier tblIdentifier2 = new Identifier("db2", "tbl2");
        List<String> partitionKeys2 = Lists.newArrayList("year", "month");

        RowType tblRowType1 = RowType.of(new DataType[] {new IntType(true), new IntType(true)}, new String[] {"year", "month"});
        RowType tblRowType2 = RowType.of(new DataType[] {new IntType(true), new IntType(true)}, new String[] {"year", "month"});

        Map<String, String> spec1 = new LinkedHashMap<>();
        spec1.put("year", "2020");
        spec1.put("month", "1");
        org.apache.paimon.partition.Partition db1PaimonPartition1 =
                new org.apache.paimon.partition.Partition(spec1, 100L, 2048L, 2L, System.currentTimeMillis(), 1, false);

        Map<String, String> spec2 = new LinkedHashMap<>();
        spec2.put("year", "2020");
        spec2.put("month", "1");
        org.apache.paimon.partition.Partition db2PaimonPartition1 =
                new org.apache.paimon.partition.Partition(spec2, 100L, 2048L, 2L, System.currentTimeMillis(), 1, false);

        Map<String, String> spec3 = new LinkedHashMap<>();
        spec3.put("year", "2022");
        spec3.put("month", "1");
        org.apache.paimon.partition.Partition db2PaimonPartition2 =
                new org.apache.paimon.partition.Partition(spec3, 100L, 2048L, 2L, System.currentTimeMillis(), 1, false);

        new Expectations() {
            {
                // Table 1
                paimonNativeCatalog.getTable(tblIdentifier1);
                result = mockPaimonTable1;
                paimonNativeCatalog.listPartitions(tblIdentifier1);
                result = Lists.newArrayList(db1PaimonPartition1);
                mockPaimonTable1.partitionKeys();
                result = partitionKeys1;
                mockPaimonTable1.rowType();
                result = tblRowType1;

                // Table 2
                paimonNativeCatalog.getTable(tblIdentifier2);
                result = mockPaimonTable2;
                paimonNativeCatalog.listPartitions(tblIdentifier2);
                result = Lists.newArrayList(db2PaimonPartition1, db2PaimonPartition2);
                mockPaimonTable2.partitionKeys();
                result = partitionKeys2;
                mockPaimonTable2.rowType();
                result = tblRowType2;

            }
        };

        List<String> result1 = newMetadata.listPartitionNames("db1", "tbl1", null);
        List<String> result2 = newMetadata.listPartitionNames("db2", "tbl2", null);

        // Before fix, if the key does not contain "db" and "table", it will return 2. After fix, it will return 3.
        assertEquals(3, result1.size() + result2.size());

    }

    @Test
    public void testView(@Mocked org.apache.paimon.view.View paimonView) throws Exception {
        Identifier viewIdentifier = new Identifier("db", "test_view");
        //test createview
        new Expectations() {
            {
                paimonNativeCatalog.getView((org.apache.paimon.catalog.Identifier) any);
                result = new Catalog.ViewNotExistException(new Identifier("test", "ViewNotExist"));
            }
        };
        CreateViewStmt stmt = new CreateViewStmt(false, false,
                new TableRef(QualifiedName.of(
                        Lists.newArrayList("paimon_catalog", "db", "test_view")), null, NodePosition.ZERO),
                Lists.newArrayList(new ColWithComment("k1", "", NodePosition.ZERO)),
                "", false, null, NodePosition.ZERO);
        stmt.setColumns(Lists.newArrayList(new Column("k1", INT)));
        metadata.createView(connectContext, stmt);

        //test getview
        new Expectations() {
            {
                paimonNativeCatalog.getTable(viewIdentifier);
                result = new Catalog.TableNotExistException(viewIdentifier);
                minTimes = 0;
                paimonNativeCatalog.getView((Identifier) any);
                result = paimonView;
                paimonView.query();
                result = "select * from table";
            }
        };
        PaimonView view = (PaimonView) metadata.getView("db", "test_view");
        assertEquals(PAIMON_VIEW, view.getType());
        assertEquals("test_view", view.getName());
        assertEquals("select * from table", view.getInlineViewDef());
        assertThrows(StarRocksPlannerException.class, view::getQueryStatement);

        //test drop normal
        DropTableStmt dropStmt = new DropTableStmt(true, new TableRef(QualifiedName.of(
                Lists.newArrayList("paimon_catalog", "db", "test_view")), null, NodePosition.ZERO),
                true, false);
        new Expectations() {
            {
                paimonNativeCatalog.dropView(viewIdentifier, true);
                times = 1;
            }
        };
        metadata.dropTable(connectContext, dropStmt);

        // A successful drop evicts the view. IF EXISTS then tolerates a missing native object.
        new Expectations() {
            {
                paimonNativeCatalog.getView(viewIdentifier);
                result = new Catalog.ViewNotExistException(viewIdentifier);
            }
        };
        assertNull(metadata.getTable(connectContext, "db", "test_view"));
        metadata.dropTable(connectContext, dropStmt);
        DropTableStmt missing = new DropTableStmt(false, dropStmt.getTableRef(), true, false);
        assertThrows(StarRocksConnectorException.class, () -> metadata.dropTable(connectContext, missing));
    }

    private static Snapshot snapshot(long id, Snapshot.CommitKind kind, long timeMillis, long deltaRecords) {
        Snapshot snapshot = Mockito.mock(Snapshot.class);
        Mockito.when(snapshot.id()).thenReturn(id);
        Mockito.when(snapshot.commitKind()).thenReturn(kind);
        Mockito.when(snapshot.timeMillis()).thenReturn(timeMillis);
        Mockito.when(snapshot.deltaRecordCount()).thenReturn(deltaRecords);
        return snapshot;
    }

    private static FileStoreTable nativeTableWithSnapshots(List<String> primaryKeys, Map<String, String> options,
                                                           Snapshot... snapshots) {
        FileStoreTable table = Mockito.mock(FileStoreTable.class);
        SnapshotManager snapshotManager = Mockito.mock(SnapshotManager.class);
        Mockito.when(table.partitionKeys()).thenReturn(List.of("Dt"));
        Mockito.when(table.rowType()).thenReturn(RowType.of());
        Mockito.when(table.primaryKeys()).thenReturn(primaryKeys);
        Mockito.when(table.options()).thenReturn(options);
        Mockito.when(table.snapshotManager()).thenReturn(snapshotManager);
        try {
            for (Snapshot snapshot : snapshots) {
                Mockito.when(snapshotManager.tryGetSnapshot(snapshot.id())).thenReturn(snapshot);
            }
        } catch (java.io.FileNotFoundException e) {
            throw new IllegalStateException(e);
        }
        return table;
    }

    // An append-only table tells the rows its APPEND commits added after ANALYZE apart from compactions; anything it
    // cannot tell (a primary-key or deletion-vector table, an OVERWRITE, a snapshot no longer kept, an incremental
    // read) is unknown.
    @Test
    public void testGetChangesSinceAnalyze() {
        Snapshot[] history = {
                snapshot(1, Snapshot.CommitKind.APPEND, 100, 10),
                snapshot(2, Snapshot.CommitKind.APPEND, 200, 20),
                snapshot(3, Snapshot.CommitKind.COMPACT, 300, 0),
                snapshot(4, Snapshot.CommitKind.APPEND, 400, 40)};
        PaimonTable table = new PaimonTable("paimon", "db1", "tbl1", Lists.newArrayList(),
                nativeTableWithSnapshots(List.of(), Map.of(), history));
        assertEquals(Map.of("dt", 0.0), table.getPartitionColumnGranules());

        assertEquals(60, metadata.getChangesSinceAnalyze(table, TvrTableSnapshot.of(Optional.of(4L)), 150)
                .appendedRows());
        assertTrue(metadata.getChangesSinceAnalyze(table, TvrTableSnapshot.of(Optional.of(4L)), 400)
                .isUnchanged());
        assertTrue(metadata.getChangesSinceAnalyze(table, TvrTableSnapshot.of(Optional.of(3L)), 250)
                .isUnchanged());
        // the history before snapshot 1 is gone
        assertTrue(metadata.getChangesSinceAnalyze(table, TvrTableSnapshot.of(Optional.of(4L)), 50)
                .isUnknown());
        assertTrue(metadata.getChangesSinceAnalyze(table, TvrTableSnapshot.of(Optional.of(-1L)), 50)
                .isUnknown());
        assertTrue(metadata.getChangesSinceAnalyze(table,
                TvrTableDelta.of(Optional.of(1L), Optional.of(4L)), 150).isUnknown());

        PaimonTable overwritten = new PaimonTable("paimon", "db1", "tbl1", Lists.newArrayList(),
                nativeTableWithSnapshots(List.of(), Map.of(), history[0],
                        snapshot(2, Snapshot.CommitKind.OVERWRITE, 200, 20)));
        assertTrue(metadata.getChangesSinceAnalyze(overwritten, TvrTableSnapshot.of(Optional.of(2L)), 150)
                .isUnknown());

        PaimonTable primaryKey = new PaimonTable("paimon", "db1", "tbl1", Lists.newArrayList(),
                nativeTableWithSnapshots(List.of("id"), Map.of(), history));
        assertTrue(metadata.getChangesSinceAnalyze(primaryKey, TvrTableSnapshot.of(Optional.of(4L)), 150)
                .isUnknown());
        // a compaction of a primary-key table may drop expired records
        assertTrue(metadata.getChangesSinceAnalyze(primaryKey, TvrTableSnapshot.of(Optional.of(3L)), 250)
                .isUnknown());
        // a read of another snapshot or branch is not the data ANALYZE read
        assertTrue(metadata.getChangesSinceAnalyze(table, TvrTableDelta.of(Optional.empty(), Optional.of(4L)), 150)
                .isUnknown());
        assertTrue(metadata.getChangesSinceAnalyze(table,
                new PaimonVersionRange(TvrTableSnapshot.of(Optional.of(4L)), "b1"), 150).isUnknown());

        // a history longer than the planning thread reads is not told
        int count = PaimonMetadata.MAX_SNAPSHOTS_SINCE_ANALYZE + 1;
        Snapshot[] longHistory = new Snapshot[count];
        for (int i = 0; i < count; i++) {
            longHistory[i] = snapshot(i + 1, Snapshot.CommitKind.APPEND, 100 + i, 1);
        }
        PaimonTable busy = new PaimonTable("paimon", "db1", "tbl1", Lists.newArrayList(),
                nativeTableWithSnapshots(List.of(), Map.of(), longHistory));
        assertTrue(metadata.getChangesSinceAnalyze(busy, TvrTableSnapshot.of(Optional.of((long) count)), 99)
                .isUnknown());
        assertEquals(count - 2, metadata.getChangesSinceAnalyze(busy,
                TvrTableSnapshot.of(Optional.of((long) count)), 101).appendedRows());

        PaimonTable deletionVectors = new PaimonTable("paimon", "db1", "tbl1", Lists.newArrayList(),
                nativeTableWithSnapshots(List.of(), Map.of("deletion-vectors.enabled", "true"), history));
        assertTrue(metadata.getChangesSinceAnalyze(deletionVectors,
                TvrTableSnapshot.of(Optional.of(4L)), 150).isUnknown());
        // a compaction applies deletion vectors
        assertTrue(metadata.getChangesSinceAnalyze(deletionVectors,
                TvrTableSnapshot.of(Optional.of(3L)), 250).isUnknown());
    }
}
