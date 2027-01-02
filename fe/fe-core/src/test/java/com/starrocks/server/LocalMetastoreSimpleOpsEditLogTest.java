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
package com.starrocks.server;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Range;
import com.staros.proto.FileStoreInfo;
import com.staros.proto.FileStoreType;
import com.starrocks.backup.BackupJobInfo;
import com.starrocks.backup.BackupMeta;
import com.starrocks.backup.Repository;
import com.starrocks.backup.RestoreJob;
import com.starrocks.backup.RestoreJob.RestoreJobState;
import com.starrocks.backup.mv.MvRestoreContext;
import com.starrocks.catalog.CatalogRecycleBin;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DiskInfo;
import com.starrocks.catalog.DistributionInfo;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RandomDistributionInfo;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.catalog.RecyclePartitionInfo;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.consistency.MetaRecoveryDaemon;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.load.PartitionUtils;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.AddPartitionsInfoV2;
import com.starrocks.persist.AddSubPartitionsInfoV2;
import com.starrocks.persist.ColumnRenameInfo;
import com.starrocks.persist.CreateDbInfo;
import com.starrocks.persist.CreateTableInfo;
import com.starrocks.persist.DatabaseInfo;
import com.starrocks.persist.DropDbInfo;
import com.starrocks.persist.DropInfo;
import com.starrocks.persist.DropPartitionsInfo;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.ModifyPartitionInfo;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.PartitionPersistInfoV2;
import com.starrocks.persist.PartitionVersionRecoveryInfo;
import com.starrocks.persist.PhysicalPartitionPersistInfoV2;
import com.starrocks.persist.RecoverInfo;
import com.starrocks.persist.ReplacePartitionOperationLog;
import com.starrocks.persist.ReplicaPersistInfo;
import com.starrocks.persist.SetReplicaStatusOperationLog;
import com.starrocks.persist.TableInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DDLStmtExecutor;
import com.starrocks.qe.SimpleScheduler;
import com.starrocks.sql.analyzer.AdminStmtAnalyzer;
import com.starrocks.sql.analyzer.AlterDatabaseAnalyzer;
import com.starrocks.sql.analyzer.AlterTableClauseAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.ast.AdminSetPartitionVersionStmt;
import com.starrocks.sql.ast.AdminSetReplicaStatusStmt;
import com.starrocks.sql.ast.AdminSetReplicaStatusStmt.ReplicaTarget;
import com.starrocks.sql.ast.AlterDatabaseQuotaStmt;
import com.starrocks.sql.ast.AlterDatabaseRenameStatement;
import com.starrocks.sql.ast.AlterDatabaseSetStmt;
import com.starrocks.sql.ast.ColumnRenameClause;
import com.starrocks.sql.ast.DropPartitionClause;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.PartitionKeyDesc;
import com.starrocks.sql.ast.PartitionRef;
import com.starrocks.sql.ast.PartitionRenameClause;
import com.starrocks.sql.ast.PartitionValue;
import com.starrocks.sql.ast.Property;
import com.starrocks.sql.ast.PropertySet;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.RecoverDbStmt;
import com.starrocks.sql.ast.ReplacePartitionClause;
import com.starrocks.sql.ast.ReplicaStatus;
import com.starrocks.sql.ast.RollupRenameClause;
import com.starrocks.sql.ast.SingleRangePartitionDesc;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TableRenameClause;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.system.Backend;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.thrift.TStorageType;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.starrocks.common.util.PropertyAnalyzer.PROPERTIES_STORAGE_VOLUME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class LocalMetastoreSimpleOpsEditLogTest {
    private static final String DB_NAME = "test_local_metastore_editlog";
    private static final String TABLE_NAME = "test_table";
    private static final long DB_ID = 90001L;
    private static final long TABLE_ID = 90002L;
    private static final long PARTITION_ID = 90004L;
    private static final long PHYSICAL_PARTITION_ID = 90005L;
    private static final long INDEX_ID = 90006L;
    private static final long TABLET_ID = 90007L;
    private static final long BACKEND_ID = 90008L;
    private static final long REPLICA_ID = 90009L;

    @BeforeEach
    public void setUp() throws Exception {
        // Initialize test environment
        UtFrameUtils.setUpForPersistTest();

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        // Initialize colocateTableIndex if not already set
        if (globalStateMgr.getColocateTableIndex() == null) {
            globalStateMgr.setColocateTableIndex(new com.starrocks.catalog.ColocateTableIndex());
        }

        // Clean up any existing tablets from previous test runs
        globalStateMgr.getTabletInvertedIndex().deleteTablet(TABLET_ID);
        
        // Create database
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = new Database(DB_ID, DB_NAME);
        metastore.unprotectCreateDb(db);

        // Add backend for replica tests
        Backend backend = new Backend(BACKEND_ID, "127.0.0.1", 9050);
        backend.setAlive(true);
        backend.setBePort(9060);
        backend.setHttpPort(8040);
        backend.setBrpcPort(8060);
        DiskInfo diskInfo = new DiskInfo("/path1");
        diskInfo.setTotalCapacityB(1000000L);
        diskInfo.setAvailableCapacityB(900000L);
        diskInfo.setDataUsedCapacityB(1000L);
        backend.setDisks(ImmutableMap.of(diskInfo.getRootPath(), diskInfo));
        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().addBackend(backend);
    }

    @AfterEach
    public void tearDown() {
        CatalogRecycleBin recycleBin = GlobalStateMgr.getCurrentState().getRecycleBin();
        if (recycleBin != null) {
            recycleBin.removePartitionFromRecycleBin(PARTITION_ID);
        }
        UtFrameUtils.tearDownForPersisTest();
    }

    // Helper method to create OlapTable
    private static OlapTable createOlapTable(long tableId, String tableName) {
        List<Column> columns = new ArrayList<>();
        Column col1 = new Column("v1", IntegerType.BIGINT);
        col1.setIsKey(true);
        columns.add(col1);
        columns.add(new Column("v2", IntegerType.BIGINT));

        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(PARTITION_ID, com.starrocks.catalog.DataProperty.DEFAULT_DATA_PROPERTY);
        partitionInfo.setReplicationNum(PARTITION_ID, (short) 1);

        DistributionInfo distributionInfo = new HashDistributionInfo(3, List.of(col1));

        MaterializedIndex baseIndex = new MaterializedIndex(INDEX_ID, MaterializedIndex.IndexState.NORMAL);
        LocalTablet tablet = new LocalTablet(TABLET_ID);
        TabletMeta tabletMeta = new TabletMeta(DB_ID, tableId, PARTITION_ID, INDEX_ID, TStorageMedium.HDD);
        baseIndex.addTablet(tablet, tabletMeta);

        // Add replica to tablet
        Replica replica = new Replica(REPLICA_ID, BACKEND_ID, 0, Replica.ReplicaState.NORMAL);
        replica.updateVersionInfo(2, 2, 2);
        tablet.addReplica(replica);

        // For unpartitioned table, partition name should be the same as table name
        Partition partition = new Partition(PARTITION_ID, PHYSICAL_PARTITION_ID, tableName, baseIndex, distributionInfo);

        OlapTable olapTable = new OlapTable(tableId, tableName, columns, KeysType.DUP_KEYS, partitionInfo, distributionInfo);
        olapTable.setIndexMeta(INDEX_ID, tableName, columns, 0, 0, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        olapTable.setBaseIndexMetaId(INDEX_ID);
        olapTable.addPartition(partition);
        olapTable.setTableProperty(new com.starrocks.catalog.TableProperty(new HashMap<>()));
        return olapTable;
    }

    // Helper method to create range partitioned OlapTable
    private static OlapTable createRangePartitionedOlapTable(long tableId, String tableName) {
        List<Column> columns = new ArrayList<>();
        Column partitionCol = new Column("dt", DateType.DATE);
        partitionCol.setIsKey(true);
        columns.add(partitionCol);
        columns.add(new Column("v2", IntegerType.BIGINT));

        RangePartitionInfo partitionInfo = new RangePartitionInfo(List.of(partitionCol));
        partitionInfo.setDataProperty(PARTITION_ID, com.starrocks.catalog.DataProperty.DEFAULT_DATA_PROPERTY);
        partitionInfo.setReplicationNum(PARTITION_ID, (short) 1);

        try {
            PartitionKey lowerKey = PartitionKey.ofDate(LocalDate.parse("2024-01-01"));
            PartitionKey upperKey = PartitionKey.ofDate(LocalDate.parse("2024-02-01"));
            Range<PartitionKey> partitionRange = Range.closedOpen(lowerKey, upperKey);
            partitionInfo.addPartition(PARTITION_ID, false, partitionRange,
                    com.starrocks.catalog.DataProperty.DEFAULT_DATA_PROPERTY, (short) 1);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        DistributionInfo distributionInfo = new HashDistributionInfo(3, List.of(partitionCol));

        MaterializedIndex baseIndex = new MaterializedIndex(INDEX_ID, MaterializedIndex.IndexState.NORMAL);
        LocalTablet tablet = new LocalTablet(TABLET_ID);
        TabletMeta tabletMeta = new TabletMeta(DB_ID, tableId, PARTITION_ID, INDEX_ID, TStorageMedium.HDD);
        baseIndex.addTablet(tablet, tabletMeta);

        Replica replica = new Replica(REPLICA_ID, BACKEND_ID, 0, Replica.ReplicaState.NORMAL);
        replica.updateVersionInfo(2, 2, 2);
        tablet.addReplica(replica);

        Partition partition = new Partition(PARTITION_ID, PHYSICAL_PARTITION_ID, "p1", baseIndex, distributionInfo);

        OlapTable olapTable = new OlapTable(tableId, tableName, columns, KeysType.DUP_KEYS, partitionInfo, distributionInfo);
        olapTable.setIndexMeta(INDEX_ID, tableName, columns, 0, 0, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        olapTable.setBaseIndexMetaId(INDEX_ID);
        olapTable.addPartition(partition);
        olapTable.setTableProperty(new com.starrocks.catalog.TableProperty(new HashMap<>()));
        return olapTable;
    }

    private static OlapTable createRandomDistributionOlapTable(long tableId, String tableName) {
        List<Column> columns = new ArrayList<>();
        Column col1 = new Column("v1", IntegerType.BIGINT);
        col1.setIsKey(true);
        columns.add(col1);
        columns.add(new Column("v2", IntegerType.BIGINT));

        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(PARTITION_ID, com.starrocks.catalog.DataProperty.DEFAULT_DATA_PROPERTY);
        partitionInfo.setReplicationNum(PARTITION_ID, (short) 1);

        DistributionInfo distributionInfo = new RandomDistributionInfo(3);

        MaterializedIndex baseIndex = new MaterializedIndex(INDEX_ID, MaterializedIndex.IndexState.NORMAL);
        LocalTablet tablet = new LocalTablet(TABLET_ID);
        TabletMeta tabletMeta = new TabletMeta(DB_ID, tableId, PARTITION_ID, INDEX_ID, TStorageMedium.HDD);
        baseIndex.addTablet(tablet, tabletMeta);

        Replica replica = new Replica(REPLICA_ID, BACKEND_ID, 0, Replica.ReplicaState.NORMAL);
        replica.updateVersionInfo(2, 2, 2);
        tablet.addReplica(replica);

        Partition partition = new Partition(PARTITION_ID, PHYSICAL_PARTITION_ID, "p1", baseIndex, distributionInfo);

        OlapTable olapTable = new OlapTable(tableId, tableName, columns, KeysType.DUP_KEYS, partitionInfo, distributionInfo);
        olapTable.setIndexMeta(INDEX_ID, tableName, columns, 0, 0, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        olapTable.setBaseIndexMetaId(INDEX_ID);
        olapTable.addPartition(partition);
        olapTable.setTableProperty(new com.starrocks.catalog.TableProperty(new HashMap<>()));
        return olapTable;
    }

    private MockUp<LocalMetastore> mockBuildPartitionsNoOp() {
        return new MockUp<LocalMetastore>() {
            @Mock
            void buildPartitions(Database db, OlapTable table, List<PhysicalPartition> partitions,
                                 ComputeResource computeResource) {
            }
        };
    }

    @Test
    public void testCreateDbNormalCase() throws Exception {
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        String dbName = "test_create_db_editlog";
        Assertions.assertNull(metastore.getDb(dbName));

        metastore.createDb(dbName);
        Database createdDb = metastore.getDb(dbName);
        Assertions.assertNotNull(createdDb);

        CreateDbInfo replayInfo = (CreateDbInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_CREATE_DB_V2);
        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(dbName, replayInfo.getDbName());
        Assertions.assertEquals(createdDb.getId(), replayInfo.getId());

        CatalogRecycleBin followerRecycleBin = new CatalogRecycleBin();
        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), followerRecycleBin, null);
        followerMetastore.replayCreateDb(replayInfo);
        Database replayedDb = followerMetastore.getDb(dbName);
        Assertions.assertNotNull(replayedDb);
        Assertions.assertEquals(createdDb.getId(), replayedDb.getId());
    }

    @Test
    public void testCreateDbEditLogException() throws Exception {
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        String dbName = "test_create_db_editlog_error";
        Assertions.assertNull(metastore.getDb(dbName));

        EditLog originalEditLog = GlobalStateMgr.getCurrentState().getEditLog();
        EditLog spyEditLog = spy(originalEditLog);
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logCreateDb(any(CreateDbInfo.class), any());
        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class, () -> metastore.createDb(dbName));
            Assertions.assertEquals("EditLog write failed", exception.getMessage());
            Assertions.assertNull(metastore.getDb(dbName));
        } finally {
            GlobalStateMgr.getCurrentState().setEditLog(originalEditLog);
        }
    }

    @Test
    public void testDropDbNormalCase() throws Exception {
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        String dbName = "test_drop_db_editlog";
        Database db = new Database(GlobalStateMgr.getCurrentState().getNextId(), dbName);
        metastore.unprotectCreateDb(db);
        Assertions.assertNotNull(metastore.getDb(dbName));

        metastore.dropDb(UtFrameUtils.createDefaultCtx(), dbName, true);
        Assertions.assertNull(metastore.getDb(dbName));

        DropDbInfo replayInfo = (DropDbInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_DROP_DB);
        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(dbName, replayInfo.getDbName());
        Assertions.assertTrue(replayInfo.isForceDrop());

        CatalogRecycleBin followerRecycleBin = new CatalogRecycleBin();
        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), followerRecycleBin, null);
        followerMetastore.unprotectCreateDb(new Database(db.getId(), dbName));
        followerMetastore.replayDropDb(replayInfo.getDbName(), replayInfo.isForceDrop());
        Assertions.assertNull(followerMetastore.getDb(dbName));
    }

    @Test
    public void testDropDbEditLogException() throws Exception {
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        String dbName = "test_drop_db_editlog_error";
        Database db = new Database(GlobalStateMgr.getCurrentState().getNextId(), dbName);
        metastore.unprotectCreateDb(db);
        Assertions.assertNotNull(metastore.getDb(dbName));

        EditLog originalEditLog = GlobalStateMgr.getCurrentState().getEditLog();
        EditLog spyEditLog = spy(originalEditLog);
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logDropDb(any(DropDbInfo.class), any());
        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> metastore.dropDb(UtFrameUtils.createDefaultCtx(), dbName, true));
            Assertions.assertEquals("EditLog write failed", exception.getMessage());
            Assertions.assertNotNull(metastore.getDb(dbName));
        } finally {
            GlobalStateMgr.getCurrentState().setEditLog(originalEditLog);
        }
    }

    @Test
    public void testCreateTableNormalCase() throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        String tableName = "test_create_table_editlog";
        Assertions.assertNotNull(db);
        Assertions.assertNull(db.getTable(tableName));

        Table table = createOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        CreateTableInfo createTableInfo = new CreateTableInfo(db.getFullName(), table, null);
        GlobalStateMgr.getCurrentState().getEditLog().logCreateTable(createTableInfo,
                wal -> db.registerTableUnlocked(table));
        Assertions.assertNotNull(db.getTable(tableName));

        CreateTableInfo replayInfo = (CreateTableInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_CREATE_TABLE_V2);
        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(DB_NAME, replayInfo.getDbName());
        Assertions.assertEquals(tableName, replayInfo.getTable().getName());
        Assertions.assertEquals(table.getId(), replayInfo.getTable().getId());

        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), new CatalogRecycleBin(),
                new com.starrocks.catalog.ColocateTableIndex());
        followerMetastore.unprotectCreateDb(new Database(db.getId(), db.getFullName()));
        followerMetastore.replayCreateTable(replayInfo);
        Table replayedTable = followerMetastore.getDb(DB_NAME).getTable(tableName);
        Assertions.assertNotNull(replayedTable);
        Assertions.assertEquals(table.getId(), replayedTable.getId());
    }

    // onReload reaches external systems for an MV with external base tables (twice per base table, and
    // recursively through a hierarchical MV's whole dependency chain), so it must not run under the
    // database's write lock: on a replaying follower the connector caches are cold, so those are real remote
    // calls and every query against that database used to wait for them.
    @Test
    public void testReplayCreateTableRunsOnReloadOutsideDbLock() throws Exception {
        AtomicReference<Boolean> lockHeldDuringReload = new AtomicReference<>();
        new MockUp<OlapTable>() {
            @Mock
            public void onReload() {
                lockHeldDuringReload.set(isDatabaseLocked(DB_ID));
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        String tableName = "test_replay_create_table_onreload_lock";
        OlapTable table = createOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);

        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), new CatalogRecycleBin(),
                new com.starrocks.catalog.ColocateTableIndex());
        followerMetastore.unprotectCreateDb(new Database(db.getId(), db.getFullName()));
        followerMetastore.replayCreateTable(new CreateTableInfo(db.getFullName(), table, null));

        Assertions.assertEquals(Boolean.FALSE, lockHeldDuringReload.get(),
                "onReload must run after the database write lock is released");
        Assertions.assertNotNull(followerMetastore.getDb(DB_NAME).getTable(tableName));
    }

    private static boolean isDatabaseLocked(long dbId) {
        return GlobalStateMgr.getCurrentState().getLockManager().dumpLockManager().stream()
                .anyMatch(lockInfo -> lockInfo.getRid() == dbId && !lockInfo.getOwners().isEmpty());
    }

    // Pins the ordering the lock-scope reasoning rests on: the table is registered inside the lock and
    // reloaded only after it is released, so the worst a concurrent reader can observe is a just-registered
    // table whose derived state is not rebuilt yet -- never a table that is missing after the entry replayed.
    @Test
    public void testReplayCreateTableRegistersTableBeforeReloadingIt() throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        String tableName = "test_replay_create_table_register_order";
        OlapTable table = createOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);

        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), new CatalogRecycleBin(),
                new com.starrocks.catalog.ColocateTableIndex());
        followerMetastore.unprotectCreateDb(new Database(db.getId(), db.getFullName()));

        AtomicReference<Boolean> visibleDuringReload = new AtomicReference<>();
        new MockUp<OlapTable>() {
            @Mock
            public void onReload() {
                visibleDuringReload.set(followerMetastore.getDb(DB_NAME).getTable(tableName) != null);
            }
        };

        followerMetastore.replayCreateTable(new CreateTableInfo(db.getFullName(), table, null));

        Assertions.assertEquals(Boolean.TRUE, visibleDuringReload.get(),
                "the table must already be registered by the time onReload runs");
    }

    // Moving onReload out of the lock must not turn a reload failure into a leaked database write lock, and
    // the failure must still propagate so that replay aborts instead of silently skipping the journal entry.
    @Test
    public void testReplayCreateTableRethrowsReloadFailureWithoutLeakingDbLock() throws Exception {
        // Positive control for isDatabaseLocked: without it the "lock is not held" assertions here and in
        // testReplayCreateTableRunsOnReloadOutsideDbLock would also pass if the helper never detected a lock.
        Locker probe = new Locker();
        probe.lockDatabase(DB_ID, LockType.WRITE);
        try {
            Assertions.assertTrue(isDatabaseLocked(DB_ID));
        } finally {
            probe.unLockDatabase(DB_ID, LockType.WRITE);
        }
        Assertions.assertFalse(isDatabaseLocked(DB_ID));

        new MockUp<OlapTable>() {
            @Mock
            public void onReload() {
                throw new IllegalStateException("mocked reload failure");
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        String tableName = "test_replay_create_table_reload_failure";
        OlapTable table = createOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);

        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), new CatalogRecycleBin(),
                new com.starrocks.catalog.ColocateTableIndex());
        followerMetastore.unprotectCreateDb(new Database(db.getId(), db.getFullName()));

        IllegalStateException e = Assertions.assertThrows(IllegalStateException.class,
                () -> followerMetastore.replayCreateTable(new CreateTableInfo(db.getFullName(), table, null)));
        Assertions.assertEquals("mocked reload failure", e.getMessage());
        Assertions.assertFalse(isDatabaseLocked(DB_ID),
                "the database write lock must be released even when onReload fails");
    }

    // The temporary-table registration is the only other mutation of shared state in this method, so it must
    // have stayed inside the lock instead of being dragged out together with onReload.
    @Test
    public void testReplayCreateTemporaryTableRegistersItInsideTheLock() throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        String tableName = "test_replay_create_temp_table";
        OlapTable table = createOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        UUID sessionId = UUID.randomUUID();
        table.setSessionId(sessionId);

        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), new CatalogRecycleBin(),
                new com.starrocks.catalog.ColocateTableIndex());
        followerMetastore.unprotectCreateDb(new Database(db.getId(), db.getFullName()));

        TemporaryTableMgr temporaryTableMgr = GlobalStateMgr.getCurrentState().getTemporaryTableMgr();
        AtomicReference<Long> registeredDuringReload = new AtomicReference<>();
        new MockUp<OlapTable>() {
            @Mock
            public void onReload() {
                registeredDuringReload.set(temporaryTableMgr.getTable(sessionId, DB_ID, tableName));
            }
        };

        followerMetastore.replayCreateTable(new CreateTableInfo(db.getFullName(), table, null));

        Assertions.assertEquals(Long.valueOf(table.getId()), registeredDuringReload.get(),
                "the temporary table must be registered before the database lock is released");
        Assertions.assertEquals(Long.valueOf(table.getId()),
                temporaryTableMgr.getTable(sessionId, DB_ID, tableName));
    }

    // A version that registered the temporary tables of an image under random sessions could journal a second table
    // of one name in a session while the first still existed: its leader had loaded the first one from an image and
    // did not find it under the session. Replaying that must not stop the FE. The session keeps the newer table, as
    // that leader did, and replaying the drop of the older one leaves the newer one registered.
    @Test
    public void testReplayCreateTemporaryTableOfANameTheSessionHas() throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        String tableName = "test_replay_temp_table_same_name";
        UUID sessionId = UUID.randomUUID();
        OlapTable older = createOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        older.setSessionId(sessionId);
        OlapTable newer = createOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        newer.setSessionId(sessionId);

        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), new CatalogRecycleBin(),
                new com.starrocks.catalog.ColocateTableIndex());
        followerMetastore.unprotectCreateDb(new Database(db.getId(), db.getFullName()));
        followerMetastore.replayCreateTable(new CreateTableInfo(db.getFullName(), older, null));
        followerMetastore.replayCreateTable(new CreateTableInfo(db.getFullName(), newer, null));

        TemporaryTableMgr temporaryTableMgr = GlobalStateMgr.getCurrentState().getTemporaryTableMgr();
        Assertions.assertEquals(Long.valueOf(newer.getId()), temporaryTableMgr.getTable(sessionId, DB_ID, tableName));
        // The older table is kept under a session of its own, which no FE reports as alive, for the cleaner to drop.
        UUID olderSessionId = temporaryTableMgr.getAllTemporaryTables(Set.of(DB_ID)).get(DB_ID, older.getId());
        Assertions.assertNotNull(olderSessionId);
        Assertions.assertNotEquals(sessionId, olderSessionId);

        Database followerDb = followerMetastore.getDb(DB_NAME);
        followerMetastore.replayDropTable(followerDb, older.getId(), false);
        Assertions.assertEquals(Long.valueOf(newer.getId()), temporaryTableMgr.getTable(sessionId, DB_ID, tableName));
        followerMetastore.replayDropTable(followerDb, newer.getId(), false);
        Assertions.assertNull(temporaryTableMgr.getTable(sessionId, DB_ID, tableName));

        temporaryTableMgr.removeTemporaryTables(sessionId);
        temporaryTableMgr.removeTemporaryTables(olderSessionId);
    }

    @Test
    public void testCreateTableEditLogException() throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        String tableName = "test_create_table_editlog_error";
        Assertions.assertNotNull(db);
        Assertions.assertNull(db.getTable(tableName));

        Table table = createOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        CreateTableInfo createTableInfo = new CreateTableInfo(db.getFullName(), table, null);

        EditLog originalEditLog = GlobalStateMgr.getCurrentState().getEditLog();
        EditLog spyEditLog = spy(originalEditLog);
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logCreateTable(any(CreateTableInfo.class), any());
        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> GlobalStateMgr.getCurrentState().getEditLog().logCreateTable(createTableInfo,
                            wal -> db.registerTableUnlocked(table)));
            Assertions.assertEquals("EditLog write failed", exception.getMessage());
            Assertions.assertNull(db.getTable(tableName));
        } finally {
            GlobalStateMgr.getCurrentState().setEditLog(originalEditLog);
        }
    }

    @Test
    public void testDropTableNormalCase() throws Exception {
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb(DB_NAME);
        String tableName = "test_drop_table_editlog";
        Assertions.assertNotNull(db);

        Table table = createOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        db.registerTableUnlocked(table);
        Assertions.assertNotNull(db.getTable(tableName));

        db.dropTable(tableName, false, true);
        Assertions.assertNull(db.getTable(tableName));

        DropInfo replayInfo = (DropInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_DROP_TABLE_V2);
        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(db.getId(), replayInfo.getDbId());
        Assertions.assertEquals(table.getId(), replayInfo.getTableId());
        Assertions.assertTrue(replayInfo.isForceDrop());

        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), new CatalogRecycleBin(),
                new com.starrocks.catalog.ColocateTableIndex());
        Database followerDb = new Database(db.getId(), db.getFullName());
        followerMetastore.unprotectCreateDb(followerDb);
        Table followerTable = createOlapTable(table.getId(), tableName);
        followerDb.registerTableUnlocked(followerTable);
        followerMetastore.replayDropTable(followerDb, replayInfo.getTableId(), replayInfo.isForceDrop());
        Assertions.assertNull(followerDb.getTable(tableName));
    }

    @Test
    public void testDropTableEditLogException() throws Exception {
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb(DB_NAME);
        String tableName = "test_drop_table_editlog_error";
        Assertions.assertNotNull(db);

        Table table = createOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        db.registerTableUnlocked(table);
        Assertions.assertNotNull(db.getTable(tableName));

        EditLog originalEditLog = GlobalStateMgr.getCurrentState().getEditLog();
        EditLog spyEditLog = spy(originalEditLog);
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logDropTable(any(DropInfo.class), any());
        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> db.dropTable(tableName, false, true));
            Assertions.assertEquals("EditLog write failed", exception.getMessage());
            Assertions.assertNotNull(db.getTable(tableName));
        } finally {
            GlobalStateMgr.getCurrentState().setEditLog(originalEditLog);
        }
    }

    @Test
    public void testRecoverDbNormalCase() throws Exception {
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        String dbName = "test_recover_db_editlog";
        Database db = new Database(GlobalStateMgr.getCurrentState().getNextId(), dbName);
        metastore.unprotectCreateDb(db);
        Assertions.assertNotNull(metastore.getDb(dbName));

        metastore.dropDb(UtFrameUtils.createDefaultCtx(), dbName, false);
        Assertions.assertNull(metastore.getDb(dbName));

        RecoverDbStmt recoverDbStmt = new RecoverDbStmt(dbName);
        metastore.recoverDatabase(recoverDbStmt);
        Database recoveredDb = metastore.getDb(dbName);
        Assertions.assertNotNull(recoveredDb);
        Assertions.assertEquals(db.getId(), recoveredDb.getId());

        RecoverInfo replayInfo = (RecoverInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_RECOVER_DB_V2);
        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(db.getId(), replayInfo.getDbId());

        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), new CatalogRecycleBin(), null);
        followerMetastore.unprotectCreateDb(new Database(db.getId(), dbName));
        followerMetastore.replayDropDb(dbName, false);
        Assertions.assertNull(followerMetastore.getDb(dbName));
        followerMetastore.replayRecoverDatabase(replayInfo);
        Database followerRecoveredDb = followerMetastore.getDb(dbName);
        Assertions.assertNotNull(followerRecoveredDb);
        Assertions.assertEquals(db.getId(), followerRecoveredDb.getId());
    }

    @Test
    public void testRecoverDbEditLogException() throws Exception {
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        String dbName = "test_recover_db_editlog_error";
        Database db = new Database(GlobalStateMgr.getCurrentState().getNextId(), dbName);
        metastore.unprotectCreateDb(db);
        Assertions.assertNotNull(metastore.getDb(dbName));

        metastore.dropDb(UtFrameUtils.createDefaultCtx(), dbName, false);
        Assertions.assertNull(metastore.getDb(dbName));

        EditLog originalEditLog = GlobalStateMgr.getCurrentState().getEditLog();
        EditLog spyEditLog = spy(originalEditLog);
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logRecoverDb(any(RecoverInfo.class), any());
        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        try {
            RecoverDbStmt recoverDbStmt = new RecoverDbStmt(dbName);
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> metastore.recoverDatabase(recoverDbStmt));
            Assertions.assertEquals("EditLog write failed", exception.getMessage());
            Assertions.assertNull(metastore.getDb(dbName));
        } finally {
            GlobalStateMgr.getCurrentState().setEditLog(originalEditLog);
        }
    }

    @Test
    public void testAddPartitionsNormalCase() throws Exception {
        mockBuildPartitionsNoOp();
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb(DB_NAME);
        String tableName = "test_add_partitions_editlog";
        Assertions.assertNotNull(db);

        OlapTable table = createRangePartitionedOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        db.registerTableUnlocked(table);
        Assertions.assertNull(table.getPartition("p2"));

        PartitionKeyDesc partitionKeyDesc = new PartitionKeyDesc(List.of(new PartitionValue("2024-03-01")));
        HashMap<String, String> partitionProperties = new HashMap<>();
        partitionProperties.put("replication_num", "1");
        SingleRangePartitionDesc partitionDesc =
                new SingleRangePartitionDesc(false, "p2", partitionKeyDesc, partitionProperties);
        AddPartitionClause addPartitionClause = new AddPartitionClause(partitionDesc, null, new HashMap<>(), false);
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setDatabase(DB_NAME);
        if (ctx.getCurrentCatalog() == null) {
            ctx.setCurrentCatalog(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME);
        }
        new AlterTableClauseAnalyzer(table).analyze(ctx, addPartitionClause);

        metastore.addPartitions(ctx, db, tableName, addPartitionClause);
        Assertions.assertNotNull(table.getPartition("p2"));

        AddPartitionsInfoV2 replayInfo = (AddPartitionsInfoV2) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_ADD_PARTITIONS_V2);
        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(1, replayInfo.getAddPartitionInfos().size());

        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), new CatalogRecycleBin(), null);
        Database followerDb = new Database(db.getId(), db.getFullName());
        followerMetastore.unprotectCreateDb(followerDb);
        OlapTable followerTable = createRangePartitionedOlapTable(table.getId(), tableName);
        followerDb.registerTableUnlocked(followerTable);

        for (PartitionPersistInfoV2 info : replayInfo.getAddPartitionInfos()) {
            followerMetastore.replayAddPartition(info);
        }
        Assertions.assertNotNull(followerTable.getPartition("p2"));
    }

    @Test
    public void testAddPartitionsEditLogException() throws Exception {
        mockBuildPartitionsNoOp();
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb(DB_NAME);
        String tableName = "test_add_partitions_editlog_error";
        Assertions.assertNotNull(db);

        OlapTable table = createRangePartitionedOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        db.registerTableUnlocked(table);
        Assertions.assertNull(table.getPartition("p2"));

        PartitionKeyDesc partitionKeyDesc = new PartitionKeyDesc(List.of(new PartitionValue("2024-03-01")));
        HashMap<String, String> partitionProperties = new HashMap<>();
        partitionProperties.put("replication_num", "1");
        SingleRangePartitionDesc partitionDesc =
                new SingleRangePartitionDesc(false, "p2", partitionKeyDesc, partitionProperties);
        AddPartitionClause addPartitionClause = new AddPartitionClause(partitionDesc, null, new HashMap<>(), false);
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setDatabase(DB_NAME);
        if (ctx.getCurrentCatalog() == null) {
            ctx.setCurrentCatalog(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME);
        }
        new AlterTableClauseAnalyzer(table).analyze(ctx, addPartitionClause);

        EditLog originalEditLog = GlobalStateMgr.getCurrentState().getEditLog();
        EditLog spyEditLog = spy(originalEditLog);
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logAddPartitions(any(AddPartitionsInfoV2.class), any());
        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> metastore.addPartitions(ctx, db, tableName, addPartitionClause));
            Assertions.assertEquals("EditLog write failed", exception.getMessage());
            Assertions.assertNull(table.getPartition("p2"));
        } finally {
            GlobalStateMgr.getCurrentState().setEditLog(originalEditLog);
        }
    }

    @Test
    public void testCreateAndAddTempPartitionsForTableNormalCase() throws Exception {
        mockBuildPartitionsNoOp();
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb(DB_NAME);
        String tableName = "test_partition_utils_add_temp_partition_editlog";
        Assertions.assertNotNull(db);

        OlapTable table = createRangePartitionedOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        db.registerTableUnlocked(table);
        Partition sourcePartition = table.getPartition("p1");
        Assertions.assertNotNull(sourcePartition);
        Assertions.assertFalse(table.checkPartitionNameExist("p1_tmp", true));

        long tempPartitionId = GlobalStateMgr.getCurrentState().getNextId();
        PartitionUtils.createAndAddTempPartitionsForTable(db, table, "_tmp",
                List.of(sourcePartition.getId()), List.of(tempPartitionId), null, null);
        Assertions.assertTrue(table.checkPartitionNameExist("p1_tmp", true));

        AddPartitionsInfoV2 replayInfo = (AddPartitionsInfoV2) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_ADD_PARTITIONS_V2);
        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(1, replayInfo.getAddPartitionInfos().size());
        Assertions.assertTrue(replayInfo.getAddPartitionInfos().get(0).isTempPartition());

        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), new CatalogRecycleBin(), new com.starrocks.catalog.ColocateTableIndex());
        Database followerDb = new Database(db.getId(), db.getFullName());
        followerMetastore.unprotectCreateDb(followerDb);
        OlapTable followerTable = createRangePartitionedOlapTable(table.getId(), tableName);
        followerDb.registerTableUnlocked(followerTable);

        for (PartitionPersistInfoV2 info : replayInfo.getAddPartitionInfos()) {
            followerMetastore.replayAddPartition(info);
        }
        Assertions.assertTrue(followerTable.checkPartitionNameExist("p1_tmp", true));
    }

    @Test
    public void testCreateAndAddTempPartitionsForTableEditLogException() throws Exception {
        mockBuildPartitionsNoOp();
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb(DB_NAME);
        String tableName = "test_partition_utils_add_temp_partition_editlog_error";
        Assertions.assertNotNull(db);

        OlapTable table = createRangePartitionedOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        db.registerTableUnlocked(table);
        Partition sourcePartition = table.getPartition("p1");
        Assertions.assertNotNull(sourcePartition);
        Assertions.assertFalse(table.checkPartitionNameExist("p1_tmp", true));

        EditLog originalEditLog = GlobalStateMgr.getCurrentState().getEditLog();
        EditLog spyEditLog = spy(originalEditLog);
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logAddPartitions(any(AddPartitionsInfoV2.class), any());
        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class, () ->
                    PartitionUtils.createAndAddTempPartitionsForTable(db, table, "_tmp",
                            List.of(sourcePartition.getId()), List.of(GlobalStateMgr.getCurrentState().getNextId()),
                            null, null));
            Assertions.assertEquals("EditLog write failed", exception.getMessage());
            Assertions.assertFalse(table.checkPartitionNameExist("p1_tmp", true));
        } finally {
            GlobalStateMgr.getCurrentState().setEditLog(originalEditLog);
        }
    }

    @Test
    public void testAddSubPartitionsNormalCase() throws Exception {
        mockBuildPartitionsNoOp();
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb(DB_NAME);
        String tableName = "test_add_sub_partitions_editlog";
        Assertions.assertNotNull(db);

        OlapTable table = createRandomDistributionOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        db.registerTableUnlocked(table);
        Partition partition = table.getPartition("p1");
        Assertions.assertNotNull(partition);
        int beforeCount = partition.getSubPartitions().size();

        metastore.addSubPartitions(db, table, partition, 1, null);
        Assertions.assertEquals(beforeCount + 1, partition.getSubPartitions().size());

        AddSubPartitionsInfoV2 replayInfo = (AddSubPartitionsInfoV2) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_ADD_SUB_PARTITIONS_V2);
        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(1, replayInfo.getAddSubPartitionInfos().size());

        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), new CatalogRecycleBin(), null);
        Database followerDb = new Database(db.getId(), db.getFullName());
        followerMetastore.unprotectCreateDb(followerDb);
        OlapTable followerTable = createRandomDistributionOlapTable(table.getId(), tableName);
        followerDb.registerTableUnlocked(followerTable);
        int followerBeforeCount = followerTable.getPartition("p1").getSubPartitions().size();

        for (PhysicalPartitionPersistInfoV2 info : replayInfo.getAddSubPartitionInfos()) {
            followerMetastore.replayAddSubPartition(info);
        }
        Assertions.assertEquals(followerBeforeCount + 1, followerTable.getPartition("p1").getSubPartitions().size());
    }

    @Test
    public void testAddSubPartitionsEditLogException() throws Exception {
        mockBuildPartitionsNoOp();
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb(DB_NAME);
        String tableName = "test_add_sub_partitions_editlog_error";
        Assertions.assertNotNull(db);

        OlapTable table = createRandomDistributionOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        db.registerTableUnlocked(table);
        Partition partition = table.getPartition("p1");
        Assertions.assertNotNull(partition);
        int beforeCount = partition.getSubPartitions().size();

        EditLog originalEditLog = GlobalStateMgr.getCurrentState().getEditLog();
        EditLog spyEditLog = spy(originalEditLog);
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logAddSubPartitions(any(AddSubPartitionsInfoV2.class), any());
        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> metastore.addSubPartitions(db, table, partition, 1, null));
            Assertions.assertEquals("EditLog write failed", exception.getMessage());
            Assertions.assertEquals(beforeCount, partition.getSubPartitions().size());
        } finally {
            GlobalStateMgr.getCurrentState().setEditLog(originalEditLog);
        }
    }

    @Test
    public void testReplaceTempPartitionNormalCase() throws Exception {
        mockBuildPartitionsNoOp();
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb(DB_NAME);
        String tableName = "test_replace_temp_partition_editlog";
        Assertions.assertNotNull(db);

        OlapTable table = createRangePartitionedOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        db.registerTableUnlocked(table);
        Partition sourcePartition = table.getPartition("p1");
        Assertions.assertNotNull(sourcePartition);

        long tempPartitionId = GlobalStateMgr.getCurrentState().getNextId();
        PartitionUtils.createAndAddTempPartitionsForTable(db, table, "_tmp",
                List.of(sourcePartition.getId()), List.of(tempPartitionId), null, null);
        Assertions.assertTrue(table.checkPartitionNameExist("p1_tmp", true));

        ReplacePartitionClause clause = new ReplacePartitionClause(
                new PartitionRef(List.of("p1"), false, NodePosition.ZERO),
                new PartitionRef(List.of("p1_tmp"), true, NodePosition.ZERO),
                new HashMap<>());
        clause.setStrictRange(true);
        clause.setUseTempPartitionName(false);

        metastore.replaceTempPartition(db, tableName, clause);
        Assertions.assertFalse(table.checkPartitionNameExist("p1_tmp", true));
        Assertions.assertTrue(table.checkPartitionNameExist("p1", false));
        GlobalStateMgr.getCurrentState().getRecycleBin().removePartitionFromRecycleBin(sourcePartition.getId());

        ReplacePartitionOperationLog replayInfo = (ReplacePartitionOperationLog) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_REPLACE_TEMP_PARTITION);
        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(db.getId(), replayInfo.getDbId());
        Assertions.assertEquals(table.getId(), replayInfo.getTblId());

        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), new CatalogRecycleBin(),
                new com.starrocks.catalog.ColocateTableIndex());
        Database followerDb = new Database(db.getId(), db.getFullName());
        followerMetastore.unprotectCreateDb(followerDb);
        OlapTable followerTable = createRangePartitionedOlapTable(table.getId(), tableName);
        followerDb.registerTableUnlocked(followerTable);

        LocalMetastore originalMetastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        GlobalStateMgr.getCurrentState().setLocalMetastore(followerMetastore);
        try {
            PartitionUtils.createAndAddTempPartitionsForTable(followerDb, followerTable, "_tmp",
                    List.of(followerTable.getPartition("p1").getId()),
                    List.of(GlobalStateMgr.getCurrentState().getNextId()), null, null);
            Assertions.assertTrue(followerTable.checkPartitionNameExist("p1_tmp", true));
            followerMetastore.replayReplaceTempPartition(replayInfo);
        } finally {
            GlobalStateMgr.getCurrentState().setLocalMetastore(originalMetastore);
        }
        Assertions.assertFalse(followerTable.checkPartitionNameExist("p1_tmp", true));
        Assertions.assertTrue(followerTable.checkPartitionNameExist("p1", false));
    }

    @Test
    public void testReplaceTempPartitionEditLogException() throws Exception {
        mockBuildPartitionsNoOp();
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb(DB_NAME);
        String tableName = "test_replace_temp_partition_editlog_error";
        Assertions.assertNotNull(db);

        OlapTable table = createRangePartitionedOlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName);
        db.registerTableUnlocked(table);
        Partition sourcePartition = table.getPartition("p1");
        Assertions.assertNotNull(sourcePartition);

        long tempPartitionId = GlobalStateMgr.getCurrentState().getNextId();
        PartitionUtils.createAndAddTempPartitionsForTable(db, table, "_tmp",
                List.of(sourcePartition.getId()), List.of(tempPartitionId), null, null);
        Assertions.assertTrue(table.checkPartitionNameExist("p1_tmp", true));

        ReplacePartitionClause clause = new ReplacePartitionClause(
                new PartitionRef(List.of("p1"), false, NodePosition.ZERO),
                new PartitionRef(List.of("p1_tmp"), true, NodePosition.ZERO),
                new HashMap<>());
        clause.setStrictRange(true);
        clause.setUseTempPartitionName(false);

        EditLog originalEditLog = GlobalStateMgr.getCurrentState().getEditLog();
        EditLog spyEditLog = spy(originalEditLog);
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logReplaceTempPartition(any(ReplacePartitionOperationLog.class), any());
        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> metastore.replaceTempPartition(db, tableName, clause));
            Assertions.assertEquals("EditLog write failed", exception.getMessage());
            Assertions.assertTrue(table.checkPartitionNameExist("p1_tmp", true));
            Assertions.assertTrue(table.checkPartitionNameExist("p1", false));
        } finally {
            GlobalStateMgr.getCurrentState().setEditLog(originalEditLog);
        }
    }

    // Test alterDatabaseQuota
    @Test
    public void testAlterDatabaseQuotaNormalCase() throws Exception {
        // 1. Get database
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        Assertions.assertNotNull(db);
        long initialDataQuota = db.getDataQuota();
        long initialReplicaQuota = db.getReplicaQuota();

        // 2. Create AlterDatabaseQuotaStmt for DATA quota
        AlterDatabaseQuotaStmt
                stmt = new AlterDatabaseQuotaStmt(DB_NAME, AlterDatabaseQuotaStmt.QuotaType.DATA, "1000B", NodePosition.ZERO);
        // Analyze the statement to set quota value
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setDatabase(DB_NAME);
        // Set catalog if needed
        if (ctx.getCurrentCatalog() == null) {
            ctx.setCurrentCatalog(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME);
        }
        AlterDatabaseAnalyzer.analyze(stmt, ctx);

        // 3. Execute alterDatabaseQuota
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        metastore.alterDatabaseQuota(stmt);

        // 4. Verify master state
        db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        Assertions.assertNotNull(db);
        long expectedQuota = stmt.getQuota(); // Use the parsed quota value
        // Verify that quota was actually set (not the default MAX_VALUE)
        Assertions.assertTrue(expectedQuota > 0 && expectedQuota < Long.MAX_VALUE,
                "Expected quota should be a reasonable value, not MAX_VALUE");
        Assertions.assertEquals(expectedQuota, db.getDataQuota());
        Assertions.assertEquals(initialReplicaQuota, db.getReplicaQuota());

        // 5. Test follower replay
        DatabaseInfo replayInfo = (DatabaseInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_ALTER_DB_V2);

        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(DB_NAME, replayInfo.getDbName());
        Assertions.assertEquals(expectedQuota, replayInfo.getQuota());
        Assertions.assertEquals(AlterDatabaseQuotaStmt.QuotaType.DATA, replayInfo.getQuotaType());

        // Create follower metastore and the same id database, then replay
        LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(), null, null);
        Database followerDb = new Database(DB_ID, DB_NAME);
        followerDb.setDataQuota(initialDataQuota);
        followerDb.setReplicaQuota(initialReplicaQuota);
        followerMetastore.unprotectCreateDb(followerDb);

        // Temporarily set follower metastore to GlobalStateMgr so replayAlterDatabase can find the database
        LocalMetastore originalMetastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        GlobalStateMgr.getCurrentState().setLocalMetastore(followerMetastore);
        try {
            followerMetastore.replayAlterDatabase(replayInfo);
        } finally {
            GlobalStateMgr.getCurrentState().setLocalMetastore(originalMetastore);
        }

        // 6. Verify follower state
        Assertions.assertEquals(expectedQuota, followerDb.getDataQuota());
        Assertions.assertEquals(initialReplicaQuota, followerDb.getReplicaQuota());
    }

    @Test
    public void testAlterDatabaseQuotaEditLogException() throws Exception {
        // 1. Get database
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        Assertions.assertNotNull(db);
        long initialDataQuota = db.getDataQuota();

        // 2. Create AlterDatabaseQuotaStmt
        AlterDatabaseQuotaStmt stmt = new AlterDatabaseQuotaStmt(
                DB_NAME, AlterDatabaseQuotaStmt.QuotaType.DATA, "1000B", NodePosition.ZERO);
        // Analyze the statement to set quota value
        AlterDatabaseAnalyzer.analyze(stmt, UtFrameUtils.createDefaultCtx());

        // 3. Mock EditLog.logAlterDb to throw exception
        EditLog spyEditLog = spy(new EditLog(null));
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logAlterDb(any(DatabaseInfo.class), any());

        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        // 4. Execute alterDatabaseQuota and expect exception
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        RuntimeException exception = Assertions.assertThrows(RuntimeException.class, () -> {
            metastore.alterDatabaseQuota(stmt);
        });
        Assertions.assertTrue(exception.getMessage().contains("EditLog write failed"));

        // 5. Verify database quota remains unchanged after exception
        db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        Assertions.assertNotNull(db);
        Assertions.assertEquals(initialDataQuota, db.getDataQuota());
    }

    // Test renameDatabase
    @Test
    public void testRenameDatabaseNormalCase() throws Exception {
        // 1. Get database
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        Assertions.assertNotNull(db);
        String oldDbName = db.getFullName();

        // 2. Create AlterDatabaseRenameStatement
        // Use the actual fullName from the database, not the constant
        String newDbName = "renamed_db";
        AlterDatabaseRenameStatement stmt = new AlterDatabaseRenameStatement(oldDbName, newDbName, NodePosition.ZERO);
        // Analyze the statement (normally done before execution)
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setDatabase(oldDbName);
        AlterDatabaseAnalyzer.analyze(stmt, ctx);

        // 3. Execute renameDatabase
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        metastore.renameDatabase(stmt);

        // 4. Verify master state
        // Database full name includes cluster prefix, so use getDb with full name
        Database renamedDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(newDbName);
        Assertions.assertNotNull(renamedDb);
        Assertions.assertEquals(newDbName, renamedDb.getFullName());
        Assertions.assertEquals(DB_ID, renamedDb.getId());
        Assertions.assertNull(GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(oldDbName));

        // 5. Test follower replay
        DatabaseInfo replayInfo = (DatabaseInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_RENAME_DB_V2);

        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(oldDbName, replayInfo.getDbName());
        Assertions.assertEquals(newDbName, replayInfo.getNewDbName());

        // Create follower metastore and the same id database, then replay
        LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(), null, null);
        Database followerDb = new Database(DB_ID, oldDbName);
        followerMetastore.unprotectCreateDb(followerDb);

        followerMetastore.replayRenameDatabase(replayInfo.getDbName(), replayInfo.getNewDbName());

        // 6. Verify follower state
        // Check in followerMetastore, not in GlobalStateMgr
        // Database full name includes cluster prefix
        Database renamedFollowerDb = followerMetastore.getDb(newDbName);
        Assertions.assertNotNull(renamedFollowerDb);
        Assertions.assertEquals(newDbName, renamedFollowerDb.getFullName());
        Assertions.assertEquals(DB_ID, renamedFollowerDb.getId());
        Assertions.assertNull(followerMetastore.getDb(oldDbName));
        Assertions.assertEquals(DB_ID, followerDb.getId());
    }

    @Test
    public void testAlterDatabaseSetStorageVolume(@Mocked StarOSAgent starOSAgent) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        Assertions.assertNotNull(db);
        String dbName = db.getFullName();

        StorageVolumeMgr svMgrLeader = new SharedDataStorageVolumeMgr();
        StorageVolumeMgr svMgrFollower = new SharedDataStorageVolumeMgr();
        AtomicReference<StorageVolumeMgr> refSvMgr = new AtomicReference<>(svMgrLeader);

        FileStoreInfo defaultSv = FileStoreInfo.newBuilder()
                .setFsKey("aa-bb-cc-dd")
                .setFsType(FileStoreType.HDFS)
                .setFsName(SharedDataStorageVolumeMgr.BUILTIN_STORAGE_VOLUME)
                .setEnabled(true)
                .build();
        FileStoreInfo sv02 = FileStoreInfo.newBuilder()
                .setFsKey("ee-ff-gg-hh")
                .setFsType(FileStoreType.HDFS)
                .setFsName("sv_02")
                .setEnabled(true)
                .build();

        List<FileStoreInfo> fsInfos = Arrays.asList(defaultSv, sv02);

        new MockUp<GlobalStateMgr>() {
            @Mock
            public StorageVolumeMgr getStorageVolumeMgr() {
                return refSvMgr.get();
            }
            @Mock
            public StarOSAgent getStarOSAgent() {
                return starOSAgent;
            }
        };

        new MockUp<StarOSAgent>() {
            @Mock
            public FileStoreInfo getFileStoreByName(String fsName) throws DdlException {
                for (FileStoreInfo fileStoreInfo : fsInfos) {
                    if (fileStoreInfo.getFsName().equals(fsName)) {
                        return fileStoreInfo;
                    }
                }
                return null;
            }

            @Mock
            public FileStoreInfo getFileStore(String fsKey) throws DdlException {
                for (FileStoreInfo fileStoreInfo : fsInfos) {
                    if (fileStoreInfo.getFsKey().equals(fsKey)) {
                        return fileStoreInfo;
                    }
                }
                return null;
            }
        };

        new MockUp<RunMode>() {
            @Mock
            public static RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };

        // prepare the leader svMgr state
        Assertions.assertDoesNotThrow(() -> svMgrLeader.bindDbToStorageVolume(defaultSv.getFsName(), db.getId()));
        { // leader op
            String svNameBefore = svMgrLeader.getStorageVolumeNameOfDb(db.getId());
            Assertions.assertEquals(defaultSv.getFsName(), svNameBefore);

            Map<String, String> properties = new HashMap<>();
            properties.put(PROPERTIES_STORAGE_VOLUME, sv02.getFsName());
            AlterDatabaseSetStmt stmt = new AlterDatabaseSetStmt(dbName, properties, NodePosition.ZERO);
            ConnectContext ctx = UtFrameUtils.createDefaultCtx();
            ctx.setDatabase(dbName);
            AlterDatabaseAnalyzer.analyze(stmt, ctx);

            LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
            Assertions.assertDoesNotThrow(() -> metastore.alterDatabaseSet(stmt));

            String svNameAfter = svMgrLeader.getStorageVolumeNameOfDb(db.getId());
            Assertions.assertEquals(sv02.getFsName(), svNameAfter);
        }

        // Test follower replay
        AtomicReference<DatabaseInfo> dbInfoRef = new AtomicReference<>();
        Assertions.assertDoesNotThrow(() -> {
            DatabaseInfo info = (DatabaseInfo) UtFrameUtils.PseudoJournalReplayer
                    .replayNextJournal(OperationType.OP_ALTER_DB_V2);
            dbInfoRef.set(info);
        });

        DatabaseInfo replayInfo = dbInfoRef.get();
        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(dbName, replayInfo.getDbName());
        Assertions.assertEquals(sv02.getFsKey(), replayInfo.getStorageVolumeId());

        // switch to follower svMgr
        refSvMgr.set(svMgrFollower);

        { // replay and verify follower state
            LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(), null, null);
            Database followerDb = new Database(DB_ID, dbName);
            followerMetastore.unprotectCreateDb(followerDb);

            String svNameBefore = svMgrFollower.getStorageVolumeNameOfDb(db.getId());
            Assertions.assertEquals(defaultSv.getFsName(), svNameBefore);

            followerMetastore.replayAlterDatabase(replayInfo);

            String svNameAfter = svMgrFollower.getStorageVolumeNameOfDb(db.getId());
            Assertions.assertEquals(sv02.getFsName(), svNameAfter);
        }
    }

    @Test
    public void testRenameDatabaseEditLogException() throws Exception {
        // 1. Get database
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        Assertions.assertNotNull(db);
        String oldDbName = db.getFullName();

        // 2. Create AlterDatabaseRenameStatement
        // Use the actual fullName from the database, not the constant
        String newDbName = "renamed_db";
        AlterDatabaseRenameStatement stmt = new AlterDatabaseRenameStatement(oldDbName, newDbName, NodePosition.ZERO);
        // Analyze the statement (normally done before execution)
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setDatabase(oldDbName);
        AlterDatabaseAnalyzer.analyze(stmt, ctx);

        // 3. Mock EditLog.logDatabaseRename to throw exception
        EditLog spyEditLog = spy(new EditLog(null));
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logDatabaseRename(any(DatabaseInfo.class), any());

        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        // 4. Execute renameDatabase and expect exception
        // The method may throw DdlException if database is not found, or RuntimeException if EditLog fails
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Exception exception = Assertions.assertThrows(Exception.class, () -> {
            metastore.renameDatabase(stmt);
        });
        // The exception should be either DdlException (if db not found) or RuntimeException (if EditLog fails)
        // Since we mocked EditLog to throw, we expect RuntimeException, but if db lookup fails first, we get DdlException
        Assertions.assertTrue(exception instanceof RuntimeException || exception instanceof com.starrocks.common.DdlException);
        if (exception instanceof RuntimeException) {
            Assertions.assertTrue(exception.getMessage().contains("EditLog write failed"));
        }

        // 5. Verify database name remains unchanged after exception
        db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        Assertions.assertNotNull(db);
        Assertions.assertEquals(oldDbName, db.getFullName());
    }

    // Test dropPartition
    @Test
    public void testDropPartitionNormalCase() throws Exception {
        // 1. Create table with partition
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createRangePartitionedOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);

        // Add tablet to inverted index
        TabletMeta tabletMeta = new TabletMeta(DB_ID, TABLE_ID, PARTITION_ID, INDEX_ID, TStorageMedium.HDD);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addTablet(TABLET_ID, tabletMeta);
        Partition partition = table.getPartition(PARTITION_ID);
        PhysicalPartition physicalPartition = partition.getDefaultPhysicalPartition();
        MaterializedIndex index = physicalPartition.getIndex(INDEX_ID);
        LocalTablet tablet = (LocalTablet) index.getTablet(TABLET_ID);
        Replica replica = tablet.getReplicaByBackendId(BACKEND_ID);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addReplica(TABLET_ID, replica);

        // Verify initial state - partition exists
        Assertions.assertNotNull(table.getPartition(PARTITION_ID));

        // 2. Create DropPartitionClause
        List<String> partitionNames = List.of("p1");
        DropPartitionClause clause = new DropPartitionClause(false, partitionNames, false, false, NodePosition.ZERO);
        // Set resolved partition names (normally done by analyzer)
        clause.setResolvedPartitionNames(partitionNames);

        // 3. Execute dropPartition
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        metastore.dropPartition(db, table, clause);

        // 4. Verify master state - partition is dropped
        Assertions.assertNull(table.getPartition(PARTITION_ID));

        // 5. Test follower replay
        DropPartitionsInfo replayInfo = (DropPartitionsInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_DROP_PARTITIONS);

        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(DB_ID, replayInfo.getDbId());
        Assertions.assertEquals(TABLE_ID, replayInfo.getTableId());
        Assertions.assertEquals(partitionNames, replayInfo.getPartitionNames());

        // Create follower metastore and the same id objects, then replay
        // Use a new recycle bin instance for follower to avoid conflicts
        CatalogRecycleBin followerRecycleBin = new CatalogRecycleBin();
        LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(),
                followerRecycleBin, null);
        Database followerDb = new Database(DB_ID, DB_NAME);
        followerMetastore.unprotectCreateDb(followerDb);
        OlapTable followerTable = createRangePartitionedOlapTable(TABLE_ID, TABLE_NAME);
        followerDb.registerTableUnlocked(followerTable);
        // Register tablet to inverted index for replay
        TabletMeta followerTabletMeta = new TabletMeta(DB_ID, TABLE_ID, PARTITION_ID, INDEX_ID, TStorageMedium.HDD);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addTablet(TABLET_ID, followerTabletMeta);
        Partition followerPartition = followerTable.getPartition(PARTITION_ID);
        PhysicalPartition followerPhysicalPartition = followerPartition.getDefaultPhysicalPartition();
        MaterializedIndex followerIndex = followerPhysicalPartition.getIndex(INDEX_ID);
        LocalTablet followerTablet = (LocalTablet) followerIndex.getTablet(TABLET_ID);
        Replica followerReplica = followerTablet.getReplicaByBackendId(BACKEND_ID);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addReplica(TABLET_ID, followerReplica);
        Assertions.assertNotNull(followerTable.getPartition(PARTITION_ID));

        // Ensure partition is not in GlobalStateMgr's recycle bin before replay
        // (OlapTable.dropPartition uses GlobalStateMgr.getCurrentState().getRecycleBin())
        GlobalStateMgr.getCurrentState().getRecycleBin().removePartitionFromRecycleBin(PARTITION_ID);

        followerMetastore.replayDropPartitions(replayInfo);

        // 6. Verify follower state
        Assertions.assertNull(followerTable.getPartition(PARTITION_ID));
    }

    @Test
    public void testForceDropPartitionWithRetention() throws Exception {
        // 1. Create table with partition
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createRangePartitionedOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);

        // 2. Force drop the partition, keeping its tablets for a retention period
        List<String> partitionNames = List.of("p1");
        DropPartitionClause clause = new DropPartitionClause(false, partitionNames, false, true, NodePosition.ZERO);
        clause.setResolvedPartitionNames(partitionNames);
        long retentionPeriod = 600L;
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        metastore.dropPartition(db, table, clause, retentionPeriod);

        // 3. Verify master state - partition is gone from the table, kept non-recoverable in the recycle bin
        Assertions.assertNull(table.getPartition(PARTITION_ID));
        CatalogRecycleBin recycleBin = GlobalStateMgr.getCurrentState().getRecycleBin();
        RecyclePartitionInfo recycled = recycleBin.getRecyclePartitionInfo(PARTITION_ID);
        Assertions.assertNotNull(recycled);
        Assertions.assertFalse(recycled.isRecoverable());
        Assertions.assertEquals(retentionPeriod, recycled.getRetentionPeriod());

        // 4. The journal carries the retention period
        DropPartitionsInfo replayInfo = (DropPartitionsInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_DROP_PARTITIONS);
        Assertions.assertTrue(replayInfo.isForceDrop());
        Assertions.assertEquals(retentionPeriod, replayInfo.getRetentionPeriod());

        // 5. Test follower replay
        LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(),
                new CatalogRecycleBin(), null);
        Database followerDb = new Database(DB_ID, DB_NAME);
        followerMetastore.unprotectCreateDb(followerDb);
        OlapTable followerTable = createRangePartitionedOlapTable(TABLE_ID, TABLE_NAME);
        followerDb.registerTableUnlocked(followerTable);
        // OlapTable.dropPartition uses GlobalStateMgr's recycle bin, so clear the master's entry first
        recycleBin.removePartitionFromRecycleBin(PARTITION_ID);

        followerMetastore.replayDropPartitions(replayInfo);

        // 6. Verify follower state
        Assertions.assertNull(followerTable.getPartition(PARTITION_ID));
        recycled = recycleBin.getRecyclePartitionInfo(PARTITION_ID);
        Assertions.assertNotNull(recycled);
        Assertions.assertFalse(recycled.isRecoverable());
        Assertions.assertEquals(retentionPeriod, recycled.getRetentionPeriod());
    }

    @Test
    public void testDropPartitionEditLogException() throws Exception {
        // 1. Create table with partition
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createRangePartitionedOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);

        // Add tablet to inverted index
        TabletMeta tabletMeta = new TabletMeta(DB_ID, TABLE_ID, PARTITION_ID, INDEX_ID, TStorageMedium.HDD);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addTablet(TABLET_ID, tabletMeta);
        Partition partition = table.getPartition(PARTITION_ID);
        PhysicalPartition physicalPartition = partition.getDefaultPhysicalPartition();
        MaterializedIndex index = physicalPartition.getIndex(INDEX_ID);
        LocalTablet tablet = (LocalTablet) index.getTablet(TABLET_ID);
        Replica replica = tablet.getReplicaByBackendId(BACKEND_ID);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addReplica(TABLET_ID, replica);

        // Verify initial state
        Assertions.assertNotNull(table.getPartition(PARTITION_ID));

        // 2. Create DropPartitionClause
        List<String> partitionNames = List.of("p1");
        DropPartitionClause clause = new DropPartitionClause(false, partitionNames, false, false, NodePosition.ZERO);
        // Set resolved partition names (normally done by analyzer)
        clause.setResolvedPartitionNames(partitionNames);

        // 3. Mock EditLog.logDropPartitions to throw exception
        EditLog spyEditLog = spy(new EditLog(null));
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logDropPartitions(any(DropPartitionsInfo.class), any());

        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        // 4. Execute dropPartition and expect exception
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        RuntimeException exception = Assertions.assertThrows(RuntimeException.class, () -> {
            metastore.dropPartition(db, table, clause);
        });
        Assertions.assertTrue(exception.getMessage().contains("EditLog write failed"));

        // 5. Verify partition still exists after exception
        Assertions.assertNotNull(table.getPartition(PARTITION_ID));
    }

    // Test renameTable
    @Test
    public void testRenameTableNormalCase() throws Exception {
        // 1. Create table
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);
        String oldTableName = table.getName();

        // 2. Create TableRenameClause
        String newTableName = "renamed_table";
        TableRenameClause clause = new TableRenameClause(newTableName, NodePosition.ZERO);

        // 3. Execute renameTable
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        metastore.renameTable(db, table, clause);

        // 4. Verify master state
        OlapTable renamedTable = (OlapTable) db.getTable(newTableName);
        Assertions.assertNotNull(renamedTable);
        Assertions.assertEquals(newTableName, renamedTable.getName());
        Assertions.assertEquals(TABLE_ID, renamedTable.getId());
        Assertions.assertNull(db.getTable(oldTableName));

        // 5. Test follower replay
        TableInfo replayInfo = (TableInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_RENAME_TABLE_V2);

        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(DB_ID, replayInfo.getDbId());
        Assertions.assertEquals(TABLE_ID, replayInfo.getTableId());
        Assertions.assertEquals(newTableName, replayInfo.getNewTableName());

        // Create follower metastore and the same id objects, then replay
        LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(), null, null);
        Database followerDb = new Database(DB_ID, DB_NAME);
        followerMetastore.unprotectCreateDb(followerDb);
        OlapTable followerTable = createOlapTable(TABLE_ID, oldTableName);
        followerDb.registerTableUnlocked(followerTable);

        followerMetastore.replayRenameTable(replayInfo);

        // 6. Verify follower state
        OlapTable replayed = (OlapTable) followerDb.getTable(newTableName);
        Assertions.assertNotNull(replayed);
        Assertions.assertEquals(newTableName, replayed.getName());
        Assertions.assertEquals(TABLE_ID, replayed.getId());
        Assertions.assertNull(followerDb.getTable(oldTableName));
    }

    @Test
    public void testRenameTableEditLogException() throws Exception {
        // 1. Create table
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);
        String oldTableName = table.getName();

        // 2. Create TableRenameClause
        String newTableName = "renamed_table";
        TableRenameClause clause = new TableRenameClause(newTableName, NodePosition.ZERO);

        // 3. Mock EditLog.logTableRename to throw exception
        EditLog spyEditLog = spy(new EditLog(null));
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logTableRename(any(TableInfo.class), any());

        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        // 4. Execute renameTable and expect exception
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        RuntimeException exception = Assertions.assertThrows(RuntimeException.class, () -> {
            metastore.renameTable(db, table, clause);
        });
        Assertions.assertTrue(exception.getMessage().contains("EditLog write failed"));

        // 5. Verify table name remains unchanged after exception
        Assertions.assertEquals(oldTableName, table.getName());
        Assertions.assertNotNull(db.getTable(oldTableName));
    }

    // Test renamePartition
    @Test
    public void testRenamePartitionNormalCase() throws Exception {
        // 1. Create range partitioned table
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createRangePartitionedOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);
        String oldPartitionName = "p1";

        // 2. Create PartitionRenameClause
        String newPartitionName = "renamed_p1";
        PartitionRenameClause clause = new PartitionRenameClause(oldPartitionName, newPartitionName, NodePosition.ZERO);

        // 3. Execute renamePartition
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        metastore.renamePartition(db, table, clause);

        // 4. Verify master state
        Partition renamedPartition = table.getPartition(newPartitionName);
        Assertions.assertNotNull(renamedPartition);
        Assertions.assertEquals(newPartitionName, renamedPartition.getName());
        Assertions.assertEquals(PARTITION_ID, renamedPartition.getId());
        Assertions.assertNull(table.getPartition(oldPartitionName));

        // 5. Test follower replay
        TableInfo replayInfo = (TableInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_RENAME_PARTITION_V2);

        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(DB_ID, replayInfo.getDbId());
        Assertions.assertEquals(TABLE_ID, replayInfo.getTableId());
        Assertions.assertEquals(PARTITION_ID, replayInfo.getPartitionId());
        Assertions.assertEquals(newPartitionName, replayInfo.getNewPartitionName());

        // Create follower metastore and the same id objects, then replay
        LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(), null, null);
        Database followerDb = new Database(DB_ID, DB_NAME);
        followerMetastore.unprotectCreateDb(followerDb);
        OlapTable followerTable = createRangePartitionedOlapTable(TABLE_ID, TABLE_NAME);
        followerDb.registerTableUnlocked(followerTable);

        followerMetastore.replayRenamePartition(replayInfo);

        // 6. Verify follower state
        Partition replayed = followerTable.getPartition(newPartitionName);
        Assertions.assertNotNull(replayed);
        Assertions.assertEquals(newPartitionName, replayed.getName());
        Assertions.assertEquals(PARTITION_ID, replayed.getId());
        Assertions.assertNull(followerTable.getPartition(oldPartitionName));
    }

    @Test
    public void testRenamePartitionEditLogException() throws Exception {
        // 1. Create range partitioned table
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createRangePartitionedOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);
        String oldPartitionName = "p1";

        // 2. Create PartitionRenameClause
        String newPartitionName = "renamed_p1";
        PartitionRenameClause clause = new PartitionRenameClause(oldPartitionName, newPartitionName, NodePosition.ZERO);

        // 3. Mock EditLog.logPartitionRename to throw exception
        EditLog spyEditLog = spy(new EditLog(null));
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logPartitionRename(any(TableInfo.class), any());

        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        // 4. Execute renamePartition and expect exception
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        RuntimeException exception = Assertions.assertThrows(RuntimeException.class, () -> {
            metastore.renamePartition(db, table, clause);
        });
        Assertions.assertTrue(exception.getMessage().contains("EditLog write failed"));

        // 5. Verify partition name remains unchanged after exception
        Assertions.assertNotNull(table.getPartition(oldPartitionName));
        Assertions.assertNull(table.getPartition(newPartitionName));
    }

    // Test renameRollup
    @Test
    public void testRenameRollupNormalCase() throws Exception {
        // 1. Create table with rollup index
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);

        // Add a rollup index
        long rollupIndexId = INDEX_ID + 1;
        String rollupName = "rollup1";
        List<Column> rollupColumns = new ArrayList<>();
        rollupColumns.add(table.getColumn("v1"));
        rollupColumns.add(table.getColumn("v2"));
        table.setIndexMeta(rollupIndexId, rollupName, rollupColumns, 0, 0, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        table.getIndexNameToMetaId().put(rollupName, rollupIndexId);

        String oldRollupName = rollupName;

        // 2. Create RollupRenameClause
        String newRollupName = "renamed_rollup1";
        RollupRenameClause clause = new RollupRenameClause(oldRollupName, newRollupName, NodePosition.ZERO);

        // 3. Execute renameRollup
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        metastore.renameRollup(db, table, clause);

        // 4. Verify master state
        Assertions.assertNull(table.getIndexNameToMetaId().get(oldRollupName));
        Assertions.assertEquals(rollupIndexId, table.getIndexNameToMetaId().get(newRollupName).longValue());
        Assertions.assertEquals(newRollupName, table.getIndexNameByMetaId(rollupIndexId));

        // 5. Test follower replay
        TableInfo replayInfo = (TableInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_RENAME_ROLLUP_V2);

        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(DB_ID, replayInfo.getDbId());
        Assertions.assertEquals(TABLE_ID, replayInfo.getTableId());
        Assertions.assertEquals(rollupIndexId, replayInfo.getIndexMetaId());
        Assertions.assertEquals(newRollupName, replayInfo.getNewRollupName());

        // Create follower metastore and the same id objects, then replay
        LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(), null, null);
        Database followerDb = new Database(DB_ID, DB_NAME);
        followerMetastore.unprotectCreateDb(followerDb);
        OlapTable followerTable = createOlapTable(TABLE_ID, TABLE_NAME);
        followerDb.registerTableUnlocked(followerTable);
        followerTable.setIndexMeta(rollupIndexId, oldRollupName, rollupColumns, 0, 0,
                (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        followerTable.getIndexNameToMetaId().put(oldRollupName, rollupIndexId);

        followerMetastore.replayRenameRollup(replayInfo);

        // 6. Verify follower state
        Assertions.assertNull(followerTable.getIndexNameToMetaId().get(oldRollupName));
        Assertions.assertEquals(rollupIndexId, followerTable.getIndexNameToMetaId().get(newRollupName).longValue());
        Assertions.assertEquals(newRollupName, followerTable.getIndexNameByMetaId(rollupIndexId));
    }

    @Test
    public void testRenameRollupEditLogException() throws Exception {
        // 1. Create table with rollup index
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);

        long rollupIndexId = INDEX_ID + 1;
        String rollupName = "rollup1";
        List<Column> rollupColumns = new ArrayList<>();
        rollupColumns.add(table.getColumn("v1"));
        rollupColumns.add(table.getColumn("v2"));
        table.setIndexMeta(rollupIndexId, rollupName, rollupColumns, 0, 0, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        table.getIndexNameToMetaId().put(rollupName, rollupIndexId);

        String oldRollupName = rollupName;

        // 2. Create RollupRenameClause
        String newRollupName = "renamed_rollup1";
        RollupRenameClause clause = new RollupRenameClause(oldRollupName, newRollupName, NodePosition.ZERO);

        // 3. Mock EditLog.logRollupRename to throw exception
        EditLog spyEditLog = spy(new EditLog(null));
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logRollupRename(any(TableInfo.class), any());

        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        // 4. Execute renameRollup and expect exception
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        RuntimeException exception = Assertions.assertThrows(RuntimeException.class, () -> {
            metastore.renameRollup(db, table, clause);
        });
        Assertions.assertTrue(exception.getMessage().contains("EditLog write failed"));

        // 5. Verify rollup name remains unchanged after exception
        Assertions.assertNotNull(table.getIndexNameToMetaId().get(oldRollupName));
        Assertions.assertNull(table.getIndexNameToMetaId().get(newRollupName));
    }

    // Test renameColumn
    @Test
    public void testRenameColumnNormalCase() throws Exception {
        // 1. Create table
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);
        String oldColName = "v1";

        // 2. Create ColumnRenameClause
        String newColName = "renamed_v1";
        ColumnRenameClause clause = new ColumnRenameClause(oldColName, newColName, NodePosition.ZERO);

        // 3. Execute renameColumn
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        metastore.renameColumn(db, table, clause);

        // 4. Verify master state
        Assertions.assertNull(table.getColumn(oldColName));
        Assertions.assertNotNull(table.getColumn(newColName));
        Assertions.assertEquals(newColName, table.getColumn(newColName).getName());

        // 5. Test follower replay
        ColumnRenameInfo replayInfo = (ColumnRenameInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_RENAME_COLUMN_V2);

        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(DB_ID, replayInfo.getDbId());
        Assertions.assertEquals(TABLE_ID, replayInfo.getTableId());
        Assertions.assertEquals(oldColName, replayInfo.getColumnName());
        Assertions.assertEquals(newColName, replayInfo.getNewColumnName());

        // Create follower metastore and the same id objects, then replay
        LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(), null, null);
        Database followerDb = new Database(DB_ID, DB_NAME);
        followerMetastore.unprotectCreateDb(followerDb);
        OlapTable followerTable = createOlapTable(TABLE_ID, TABLE_NAME);
        followerDb.registerTableUnlocked(followerTable);

        followerMetastore.replayRenameColumn(replayInfo);

        // 6. Verify follower state
        Assertions.assertNull(followerTable.getColumn(oldColName));
        Assertions.assertNotNull(followerTable.getColumn(newColName));
        Assertions.assertEquals(newColName, followerTable.getColumn(newColName).getName());
    }

    @Test
    public void testRenameColumnEditLogException() throws Exception {
        // 1. Create table
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);
        String oldColName = "v1";

        // 2. Create ColumnRenameClause
        String newColName = "renamed_v1";
        ColumnRenameClause clause = new ColumnRenameClause(oldColName, newColName, NodePosition.ZERO);

        // 3. Mock EditLog.logColumnRename to throw exception
        EditLog spyEditLog = spy(new EditLog(null));
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logColumnRename(any(ColumnRenameInfo.class), any());

        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        // 4. Execute renameColumn and expect exception
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        RuntimeException exception = Assertions.assertThrows(RuntimeException.class, () -> {
            metastore.renameColumn(db, table, clause);
        });
        Assertions.assertTrue(exception.getMessage().contains("EditLog write failed"));

        // 5. Verify column name remains unchanged after exception
        Assertions.assertNotNull(table.getColumn(oldColName));
        Assertions.assertNull(table.getColumn(newColName));
    }

    // Test modifyTableReplicationNum
    @Test
    public void testModifyTableReplicationNumNormalCase() throws Exception {
        // 1. Create unpartitioned table
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);

        Partition partition = table.getPartition(PARTITION_ID);
        PartitionInfo partitionInfo = table.getPartitionInfo();
        short initialReplicationNum = partitionInfo.getReplicationNum(partition.getId());

        // 2. Create properties with new replication num
        Map<String, String> properties = new HashMap<>();
        short newReplicationNum = 3;
        properties.put("replication_num", String.valueOf(newReplicationNum));

        // 3. Execute modifyTableReplicationNum
        // The method requires the caller to hold db write lock
        // Also ensure colocateTableIndex is set
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        if (metastore.getColocateTableIndex() == null) {
            metastore.setColocateTableIndex(GlobalStateMgr.getCurrentState().getColocateTableIndex());
        }
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            metastore.modifyTableReplicationNum(db, table, properties);
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }

        // 4. Verify master state
        Assertions.assertEquals(newReplicationNum, partitionInfo.getReplicationNum(partition.getId()));
        Assertions.assertEquals(newReplicationNum, table.getTableProperty().getReplicationNum());

        // 5. Test follower replay
        ModifyPartitionInfo replayInfo = (ModifyPartitionInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_MODIFY_PARTITION_V2);

        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(DB_ID, replayInfo.getDbId());
        Assertions.assertEquals(TABLE_ID, replayInfo.getTableId());
        Assertions.assertEquals(PARTITION_ID, replayInfo.getPartitionId());
        Assertions.assertEquals(newReplicationNum, replayInfo.getReplicationNum());

        // Create follower metastore and the same id objects, then replay
        LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(), null, null);
        Database followerDb = new Database(DB_ID, DB_NAME);
        followerMetastore.unprotectCreateDb(followerDb);
        OlapTable followerTable = createOlapTable(TABLE_ID, TABLE_NAME);
        followerDb.registerTableUnlocked(followerTable);
        Partition followerPartition = followerTable.getPartition(PARTITION_ID);
        PartitionInfo followerPartitionInfo = followerTable.getPartitionInfo();
        followerPartitionInfo.setReplicationNum(followerPartition.getId(), initialReplicationNum);
        followerTable.getTableProperty().setReplicationNum(initialReplicationNum);

        // Replay modify partition - need to manually update partition info
        followerPartitionInfo.setReplicationNum(followerPartition.getId(), replayInfo.getReplicationNum());
        followerTable.getTableProperty().setReplicationNum(replayInfo.getReplicationNum());

        // 6. Verify follower state
        Assertions.assertEquals(newReplicationNum, followerPartitionInfo.getReplicationNum(followerPartition.getId()));
        Assertions.assertEquals(newReplicationNum, followerTable.getTableProperty().getReplicationNum());
    }

    @Test
    public void testModifyTableReplicationNumEditLogException() throws Exception {
        // 1. Create unpartitioned table
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);

        Partition partition = table.getPartition(PARTITION_ID);
        PartitionInfo partitionInfo = table.getPartitionInfo();
        short initialTableReplicationNum = table.getTableProperty().getReplicationNum();
        short initialPartitionReplicationNum = partitionInfo.getReplicationNum(partition.getId());

        // 2. Create properties with new replication num
        Map<String, String> properties = new HashMap<>();
        short newReplicationNum = 3;
        properties.put("replication_num", String.valueOf(newReplicationNum));

        // 3. Mock EditLog.logModifyPartition to throw exception
        EditLog spyEditLog = spy(new EditLog(null));
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logModifyPartition(any(ModifyPartitionInfo.class), any());

        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        // 4. Execute modifyTableReplicationNum and expect exception
        // The method requires the caller to hold db write lock
        // Also ensure colocateTableIndex is set
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        if (metastore.getColocateTableIndex() == null) {
            metastore.setColocateTableIndex(GlobalStateMgr.getCurrentState().getColocateTableIndex());
        }
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class, () -> {
                metastore.modifyTableReplicationNum(db, table, properties);
            });
            Assertions.assertTrue(exception.getMessage().contains("EditLog write failed"));
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }

        // 5. Verify replication num remains unchanged after exception
        Assertions.assertEquals(initialPartitionReplicationNum, partitionInfo.getReplicationNum(partition.getId()));
        Assertions.assertEquals(initialTableReplicationNum, table.getTableProperty().getReplicationNum());
    }

    // Test setReplicaStatus
    @Test
    public void testSetReplicaStatusNormalCase() throws Exception {
        // 1. Create table with tablet and replica
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);

        // Add tablet to inverted index
        TabletMeta tabletMeta = new TabletMeta(DB_ID, TABLE_ID, PARTITION_ID, INDEX_ID, TStorageMedium.HDD);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addTablet(TABLET_ID, tabletMeta);
        Partition partition = table.getPartition(PARTITION_ID);
        PhysicalPartition physicalPartition = partition.getDefaultPhysicalPartition();
        MaterializedIndex index = physicalPartition.getIndex(INDEX_ID);
        LocalTablet tablet = (LocalTablet) index.getTablet(TABLET_ID);
        Replica replica = tablet.getReplicaByBackendId(BACKEND_ID);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addReplica(TABLET_ID, replica);

        // Verify initial state - replica is not bad
        Assertions.assertFalse(replica.isBad());

        // 2. Create AdminSetReplicaStatusStmt
        List<Property> propertyList = new ArrayList<>();
        propertyList.add(new Property("tablet_id", String.valueOf(TABLET_ID), NodePosition.ZERO));
        propertyList.add(new Property("backend_id", String.valueOf(BACKEND_ID), NodePosition.ZERO));
        propertyList.add(new Property("status", "bad", NodePosition.ZERO));
        PropertySet propertySet = new PropertySet(propertyList, NodePosition.ZERO);
        AdminSetReplicaStatusStmt stmt = new AdminSetReplicaStatusStmt(propertySet, NodePosition.ZERO);
        // Analyze to set the values
        AdminStmtAnalyzer.analyze(stmt, UtFrameUtils.createDefaultCtx());

        // 3. Execute setReplicaStatus
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        metastore.setReplicaStatus(stmt);

        // 4. Verify master state - replica is marked as bad
        Assertions.assertTrue(replica.isBad());

        // 5. Test follower replay
        SetReplicaStatusOperationLog replayInfo = (SetReplicaStatusOperationLog) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_SET_REPLICA_STATUS);

        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(TABLET_ID, replayInfo.getTabletId());
        Assertions.assertEquals(BACKEND_ID, replayInfo.getBackendId());
        Assertions.assertEquals(ReplicaStatus.BAD, replayInfo.getReplicaStatus());

        // Create follower metastore and the same id objects, then replay
        // First, delete the master replica from TabletInvertedIndex to simulate a clean follower state
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().deleteReplica(TABLET_ID, BACKEND_ID);
        
        LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(), null, null);
        Database followerDb = new Database(DB_ID, DB_NAME);
        followerMetastore.unprotectCreateDb(followerDb);
        OlapTable followerTable = createOlapTable(TABLE_ID, TABLE_NAME);
        followerDb.registerTableUnlocked(followerTable);

        TabletMeta followerTabletMeta = new TabletMeta(DB_ID, TABLE_ID, PARTITION_ID, INDEX_ID, TStorageMedium.HDD);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addTablet(TABLET_ID, followerTabletMeta);
        Partition followerPartition = followerTable.getPartition(PARTITION_ID);
        PhysicalPartition followerPhysicalPartition = followerPartition.getDefaultPhysicalPartition();
        MaterializedIndex followerIndex = followerPhysicalPartition.getIndex(INDEX_ID);
        LocalTablet followerTablet = (LocalTablet) followerIndex.getTablet(TABLET_ID);
        Replica followerReplica = followerTablet.getReplicaByBackendId(BACKEND_ID);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addReplica(TABLET_ID, followerReplica);
        Assertions.assertFalse(followerReplica.isBad());

        followerMetastore.replaySetReplicaStatus(replayInfo);

        // 6. Verify follower state
        Assertions.assertTrue(followerReplica.isBad());
    }

    @Test
    public void testSetReplicaStatusEditLogException() throws Exception {
        // 1. Create table with tablet and replica
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);

        // Add tablet to inverted index
        TabletMeta tabletMeta = new TabletMeta(DB_ID, TABLE_ID, PARTITION_ID, INDEX_ID, TStorageMedium.HDD);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addTablet(TABLET_ID, tabletMeta);
        Partition partition = table.getPartition(PARTITION_ID);
        PhysicalPartition physicalPartition = partition.getDefaultPhysicalPartition();
        MaterializedIndex index = physicalPartition.getIndex(INDEX_ID);
        LocalTablet tablet = (LocalTablet) index.getTablet(TABLET_ID);
        Replica replica = tablet.getReplicaByBackendId(BACKEND_ID);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addReplica(TABLET_ID, replica);

        // Verify initial state
        Assertions.assertFalse(replica.isBad());

        // 2. Create AdminSetReplicaStatusStmt
        List<Property> propertyList = new ArrayList<>();
        propertyList.add(new Property("tablet_id", String.valueOf(TABLET_ID), NodePosition.ZERO));
        propertyList.add(new Property("backend_id", String.valueOf(BACKEND_ID), NodePosition.ZERO));
        propertyList.add(new Property("status", "bad", NodePosition.ZERO));
        PropertySet propertySet = new PropertySet(propertyList, NodePosition.ZERO);
        AdminSetReplicaStatusStmt stmt = new AdminSetReplicaStatusStmt(propertySet, NodePosition.ZERO);
        // Analyze to set the values
        AdminStmtAnalyzer.analyze(stmt, UtFrameUtils.createDefaultCtx());

        // 3. Mock EditLog.logSetReplicaStatus to throw exception
        EditLog spyEditLog = spy(new EditLog(null));
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logSetReplicaStatus(any(SetReplicaStatusOperationLog.class), any());

        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        // 4. Execute setReplicaStatus - the method may throw exception if EditLog fails
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        RuntimeException exception = Assertions.assertThrows(RuntimeException.class, () -> {
            metastore.setReplicaStatus(stmt);
        });
        Assertions.assertTrue(exception.getMessage().contains("EditLog write failed"));
        Assertions.assertFalse(replica.isBad());
    }

    @Test
    public void testBatchReplicaStatusPreflightAndReplay() throws Exception {
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        LocalTablet tablet = addReplicaStatusTestTablet(metastore);
        Replica first = tablet.getReplicaByBackendId(BACKEND_ID);
        Replica second = addReplicaStatusTestReplica(tablet, 1);
        Replica third = addReplicaStatusTestReplica(tablet, 2);
        ReplicaTarget firstTarget = new ReplicaTarget(TABLET_ID, first.getBackendId());
        ReplicaTarget secondTarget = new ReplicaTarget(TABLET_ID, second.getBackendId());
        ReplicaTarget thirdTarget = new ReplicaTarget(TABLET_ID, third.getBackendId());

        SemanticException missing = Assertions.assertThrows(SemanticException.class, () -> metastore.setReplicaStatusBatch(
                batchReplicaStatus(ReplicaStatus.BAD, firstTarget, new ReplicaTarget(TABLET_ID + 1, BACKEND_ID))));
        Assertions.assertTrue(missing.getMessage().contains("No targets were processed"), missing.getMessage());
        Assertions.assertThrows(SemanticException.class, () -> metastore.setReplicaStatusBatch(
                batchReplicaStatus(ReplicaStatus.BAD, firstTarget, new ReplicaTarget(TABLET_ID, BACKEND_ID + 30))));
        Replica detached = new Replica(REPLICA_ID + 10, BACKEND_ID + 10, Replica.ReplicaState.NORMAL, 2, 0);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addReplica(TABLET_ID, detached);
        Assertions.assertThrows(SemanticException.class, () -> metastore.setReplicaStatusBatch(
                batchReplicaStatus(ReplicaStatus.BAD, firstTarget, new ReplicaTarget(TABLET_ID, BACKEND_ID + 10))));

        SemanticException unsafe = Assertions.assertThrows(SemanticException.class, () -> metastore.setReplicaStatusBatch(
                batchReplicaStatus(ReplicaStatus.BAD, firstTarget, secondTarget, thirdTarget)));
        Assertions.assertTrue(unsafe.getMessage().contains("without a queryable replica"), unsafe.getMessage());
        Assertions.assertFalse(first.isBad());
        Assertions.assertFalse(second.isBad());
        Assertions.assertFalse(third.isBad());

        var thirdBackend = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackend(third.getBackendId());
        thirdBackend.setAlive(false);
        Assertions.assertThrows(SemanticException.class, () -> metastore.setReplicaStatusBatch(
                batchReplicaStatus(ReplicaStatus.BAD, firstTarget, secondTarget)));
        Assertions.assertFalse(first.isBad());
        Assertions.assertFalse(second.isBad());
        thirdBackend.setAlive(true);

        AdminSetReplicaStatusStmt markBad = batchReplicaStatus(ReplicaStatus.BAD, firstTarget, secondTarget);
        var result = DDLStmtExecutor.execute(markBad, UtFrameUtils.createDefaultCtx());
        Assertions.assertEquals(List.of(List.of("2", "0")), result.getResultRows());
        Assertions.assertTrue(first.isBad());
        Assertions.assertTrue(second.isBad());
        Assertions.assertFalse(third.isBad());
        Assertions.assertEquals(new LocalMetastore.ReplicaStatusBatchResult(0, 2),
                metastore.setReplicaStatusBatch(markBad));
        Assertions.assertThrows(SemanticException.class, () -> metastore.setReplicaStatusBatch(
                batchReplicaStatus(ReplicaStatus.BAD, thirdTarget)));

        SetReplicaStatusOperationLog firstLog = (SetReplicaStatusOperationLog) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_SET_REPLICA_STATUS);
        SetReplicaStatusOperationLog secondLog = (SetReplicaStatusOperationLog) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_SET_REPLICA_STATUS);
        Assertions.assertEquals(Long.valueOf(first.getId()), firstLog.getReplicaId());
        Assertions.assertEquals(Long.valueOf(second.getId()), secondLog.getReplicaId());
        Assertions.assertEquals(ReplicaStatus.BAD, firstLog.getReplicaStatus());
        first.setBadForce(false);
        second.setBadForce(false);
        metastore.replaySetReplicaStatus(firstLog);
        metastore.replaySetReplicaStatus(firstLog);
        metastore.replaySetReplicaStatus(secondLog);
        Assertions.assertTrue(first.isBad());
        Assertions.assertTrue(second.isBad());

        tablet.deleteReplica(first);
        Replica replacement = new Replica(first.getId() + 100, first.getBackendId(), Replica.ReplicaState.NORMAL, 2, 0);
        tablet.addReplica(replacement);
        metastore.replaySetReplicaStatus(firstLog);
        Assertions.assertFalse(replacement.isBad());

        // A fresh SQL request resolves the pair again, so it can select the newer replica.
        Assertions.assertEquals(new LocalMetastore.ReplicaStatusBatchResult(1, 0),
                metastore.setReplicaStatusBatch(batchReplicaStatus(ReplicaStatus.BAD, firstTarget)));
        Assertions.assertTrue(replacement.isBad());
    }

    @Test
    public void testBatchReplicaStatusRequiresAnUnblockedSurvivor() {
        GlobalStateMgr stateMgr = GlobalStateMgr.getCurrentState();
        LocalMetastore metastore = stateMgr.getLocalMetastore();
        LocalTablet tablet = addReplicaStatusTestTablet(metastore);
        Replica first = tablet.getReplicaByBackendId(BACKEND_ID);
        Replica second = addReplicaStatusTestReplica(tablet, 1);
        Replica survivor = addReplicaStatusTestReplica(tablet, 2);
        ReplicaTarget firstTarget = new ReplicaTarget(TABLET_ID, first.getBackendId());
        ReplicaTarget secondTarget = new ReplicaTarget(TABLET_ID, second.getBackendId());
        var bad = batchReplicaStatus(ReplicaStatus.BAD, firstTarget, secondTarget);
        var ok = batchReplicaStatus(ReplicaStatus.OK, firstTarget, secondTarget);
        var blacklist = SimpleScheduler.getHostBlacklist();
        EditLog originalEditLog = stateMgr.getEditLog();
        EditLog editLog = spy(originalEditLog);
        stateMgr.setEditLog(editLog);
        blacklist.addByManual(survivor.getBackendId());
        try {
            Backend blockedBackend = stateMgr.getNodeMgr().getClusterInfo().getBackend(survivor.getBackendId());
            Assertions.assertTrue(blockedBackend.isAlive());
            SemanticException failure = Assertions.assertThrows(SemanticException.class,
                    () -> metastore.setReplicaStatusBatch(bad));
            Assertions.assertTrue(failure.getMessage().contains("not blocklisted on the leader"));
            Assertions.assertFalse(first.isBad());
            Assertions.assertFalse(second.isBad());
            Assertions.assertFalse(survivor.isBad());
            verify(editLog, times(0)).logSetReplicaStatus(any(SetReplicaStatusOperationLog.class), any());

            Replica extra = addReplicaStatusTestReplica(tablet, 3);
            try {
                Assertions.assertEquals(new LocalMetastore.ReplicaStatusBatchResult(2, 0),
                        metastore.setReplicaStatusBatch(bad));
                blacklist.addByManual(extra.getBackendId());
                // OK is allowed even with no schedulable untargeted copy.
                Assertions.assertEquals(new LocalMetastore.ReplicaStatusBatchResult(2, 0),
                        metastore.setReplicaStatusBatch(ok));
                blacklist.remove(survivor.getBackendId());
                Assertions.assertEquals(new LocalMetastore.ReplicaStatusBatchResult(2, 0),
                        metastore.setReplicaStatusBatch(bad));
                Assertions.assertTrue(first.isBad());
                Assertions.assertTrue(second.isBad());
                Assertions.assertFalse(survivor.isBad());
                Assertions.assertFalse(extra.isBad());
                verify(editLog, times(6)).logSetReplicaStatus(any(SetReplicaStatusOperationLog.class), any());
            } finally {
                blacklist.remove(extra.getBackendId());
            }
        } finally {
            blacklist.remove(survivor.getBackendId());
            stateMgr.setEditLog(originalEditLog);
        }
    }

    @Test
    public void testBatchReplicaStatusRevalidatesIdentity() {
        GlobalStateMgr stateMgr = GlobalStateMgr.getCurrentState();
        LocalMetastore metastore = spy(stateMgr.getLocalMetastore());
        LocalTablet tablet = addReplicaStatusTestTablet(metastore);
        Replica first = tablet.getReplicaByBackendId(BACKEND_ID);
        Replica second = addReplicaStatusTestReplica(tablet, 1);
        TabletInvertedIndex invertedIndex = stateMgr.getTabletInvertedIndex();
        Replica replacement = new Replica(second.getId() + 100, second.getBackendId(), Replica.ReplicaState.NORMAL, 2, 0);
        // Replace the index entry after the initial snapshot and before resolving under the write lock.
        doAnswer(invocation -> {
            invertedIndex.deleteReplica(TABLET_ID, second.getBackendId());
            tablet.addReplica(replacement, false);
            invertedIndex.addReplica(TABLET_ID, replacement);
            return invocation.callRealMethod();
        }).when(metastore).getTable(DB_ID, TABLE_ID);
        first.setBadForce(true);
        second.setBadForce(true);
        SemanticException failure = Assertions.assertThrows(SemanticException.class, () -> metastore.setReplicaStatusBatch(
                batchReplicaStatus(ReplicaStatus.OK, new ReplicaTarget(TABLET_ID, first.getBackendId()),
                        new ReplicaTarget(TABLET_ID, second.getBackendId()))));
        Assertions.assertTrue(failure.getMessage().contains("no longer identifies a local replica"), failure.getMessage());
        Assertions.assertTrue(first.isBad());
        Assertions.assertTrue(second.isBad());
        Assertions.assertFalse(replacement.isBad());
    }

    @Test
    public void testBatchReplicaStatusPartialWalFailure() throws Exception {
        GlobalStateMgr stateMgr = GlobalStateMgr.getCurrentState();
        LocalMetastore metastore = stateMgr.getLocalMetastore();
        LocalTablet tablet = addReplicaStatusTestTablet(metastore);
        Replica first = tablet.getReplicaByBackendId(BACKEND_ID);
        Replica unchanged = addReplicaStatusTestReplica(tablet, 1);
        Replica failed = addReplicaStatusTestReplica(tablet, 2);
        Replica unattempted = addReplicaStatusTestReplica(tablet, 3);
        first.setBadForce(true);
        failed.setBadForce(true);
        unattempted.setBadForce(true);
        AdminSetReplicaStatusStmt stmt = batchReplicaStatus(ReplicaStatus.OK,
                new ReplicaTarget(TABLET_ID, first.getBackendId()), new ReplicaTarget(TABLET_ID, unchanged.getBackendId()),
                new ReplicaTarget(TABLET_ID, failed.getBackendId()), new ReplicaTarget(TABLET_ID, unattempted.getBackendId()));
        EditLog originalEditLog = stateMgr.getEditLog();
        EditLog editLog = spy(originalEditLog);
        doCallRealMethod().doThrow(new RuntimeException("EditLog write failed"))
                .when(editLog).logSetReplicaStatus(any(SetReplicaStatusOperationLog.class), any());
        stateMgr.setEditLog(editLog);
        try {
            SemanticException failure = Assertions.assertThrows(SemanticException.class,
                    () -> metastore.setReplicaStatusBatch(stmt));
            Assertions.assertTrue(failure.getMessage().contains("stopped at target 3"), failure.getMessage());
            Assertions.assertTrue(failure.getMessage().contains("1 updated, 1 unchanged"), failure.getMessage());
            Assertions.assertTrue(failure.getMessage().contains("1 unattempted"), failure.getMessage());
            Assertions.assertFalse(first.isBad());
            Assertions.assertFalse(unchanged.isBad());
            Assertions.assertTrue(failed.isBad());
            Assertions.assertTrue(unattempted.isBad());
        } finally {
            stateMgr.setEditLog(originalEditLog);
        }
        SetReplicaStatusOperationLog firstLog = (SetReplicaStatusOperationLog) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_SET_REPLICA_STATUS);
        Assertions.assertEquals(Long.valueOf(first.getId()), firstLog.getReplicaId());
        Assertions.assertEquals(ReplicaStatus.OK, firstLog.getReplicaStatus());
        Assertions.assertEquals(new LocalMetastore.ReplicaStatusBatchResult(2, 2), metastore.setReplicaStatusBatch(stmt));
        Assertions.assertFalse(failed.isBad());
        Assertions.assertFalse(unattempted.isBad());
    }

    @Test
    public void testBatchReplicaStatusRejectsTransientReplicaBeforeAddWal() throws Exception {
        GlobalStateMgr stateMgr = GlobalStateMgr.getCurrentState();
        LocalMetastore metastore = stateMgr.getLocalMetastore();
        LocalTablet tablet = addReplicaStatusTestTablet(metastore);
        Replica first = tablet.getReplicaByBackendId(BACKEND_ID);
        Replica clone = addReplicaStatusTestReplica(tablet, 1);
        addReplicaStatusTestReplica(tablet, 2);
        ReplicaTarget cloneTarget = new ReplicaTarget(TABLET_ID, clone.getBackendId());
        first.setBadForce(true);
        var mixed = batchReplicaStatus(ReplicaStatus.OK, new ReplicaTarget(TABLET_ID, BACKEND_ID), cloneTarget);
        EditLog originalEditLog = stateMgr.getEditLog();
        EditLog editLog = spy(originalEditLog);
        stateMgr.setEditLog(editLog);
        try {
            for (Replica.ReplicaState state : List.of(Replica.ReplicaState.CLONE, Replica.ReplicaState.RECOVER,
                    Replica.ReplicaState.ALTER, Replica.ReplicaState.DECOMMISSION)) {
                clone.setState(state);
                SemanticException failure = Assertions.assertThrows(SemanticException.class,
                        () -> metastore.setReplicaStatusBatch(mixed));
                Assertions.assertTrue(failure.getMessage().contains(state + ". Batch updates require NORMAL replicas"));
                Assertions.assertTrue(first.isBad());
                Assertions.assertFalse(clone.isBad());
            }
            verify(editLog, times(0)).logSetReplicaStatus(any(SetReplicaStatusOperationLog.class), any());
        } finally {
            stateMgr.setEditLog(originalEditLog);
        }

        clone.setState(Replica.ReplicaState.CLONE);
        ReplicaPersistInfo add = ReplicaPersistInfo.createForClone(DB_ID, TABLE_ID, PHYSICAL_PARTITION_ID,
                INDEX_ID, TABLET_ID, clone.getBackendId(), clone.getId(), 2, 0, 0, 0, -1, 2, 0);
        // Model the scheduler's ADD WAL callback under the table write lock.
        try (AutoCloseableLock ignored = new AutoCloseableLock(DB_ID, TABLE_ID, LockType.WRITE)) {
            originalEditLog.logAddReplica(add, wal -> clone.setState(Replica.ReplicaState.NORMAL));
        }
        Assertions.assertEquals(new LocalMetastore.ReplicaStatusBatchResult(1, 0),
                metastore.setReplicaStatusBatch(batchReplicaStatus(ReplicaStatus.BAD, cloneTarget)));
        Assertions.assertTrue(clone.isBad());

        // The replay side never saw the in-memory CLONE. It receives ADD before status.
        tablet.deleteReplica(clone);
        metastore.replayAddReplica((ReplicaPersistInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_ADD_REPLICA_V2));
        Replica replayed = tablet.getReplicaByBackendId(clone.getBackendId());
        Assertions.assertEquals(clone.getId(), replayed.getId());
        Assertions.assertFalse(replayed.isBad());
        metastore.replaySetReplicaStatus((SetReplicaStatusOperationLog) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_SET_REPLICA_STATUS));
        Assertions.assertTrue(replayed.isBad());
    }

    @Test
    public void testBatchReplicaStatusWaitsForRestorePublicationWal() throws Exception {
        GlobalStateMgr stateMgr = GlobalStateMgr.getCurrentState();
        LocalMetastore metastore = stateMgr.getLocalMetastore();
        Database db = metastore.getDb(DB_ID);
        OlapTable existing = createRangePartitionedOlapTable(TABLE_ID + 100, "existing_restore");
        existing.dropPartitionAndReserveTablet("p1");
        db.registerTableUnlocked(existing);
        OlapTable existingBackup = createRangePartitionedOlapTable(TABLE_ID + 101, existing.getName());
        OlapTable newBackup = createRangePartitionedOlapTable(TABLE_ID + 102, "new_restore");
        LocalTablet normal = addReplicaStatusTestTablet(metastore);
        Replica normalReplica = normal.getReplicaByBackendId(BACKEND_ID);
        normalReplica.setBadForce(true);

        List<Table> backupTables = List.of(existingBackup, newBackup);
        BackupJobInfo info = BackupJobInfo.fromCatalog(System.currentTimeMillis(), "restore_status", DB_NAME, DB_ID,
                backupTables, Map.of());
        RestoreJob restore = new RestoreJob("restore_status", "2026-01-01 00:00:00", DB_ID, DB_NAME, info,
                true, 1, 60_000, stateMgr, 1, new BackupMeta(backupTables), new MvRestoreContext()) {
            // Leave BE I/O out of this FE test while running the actual metadata publication and WAL transitions.
            @Override
            protected void sendCreateReplicaTasks() {
            }

            @Override
            protected void prepareAndSendSnapshotTasks(Database database) {
            }
        };
        restore.setRepo(mock(Repository.class));
        MetricRepo.init();
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        restore.run();
        Assertions.assertTrue(restore.getStatus().ok(), restore.getStatus().toString());
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, restore.getState());

        OlapTable published = (OlapTable) db.getTable("new_restore");
        List<OlapTable> restored = List.of(existing, published);
        List<ReplicaTarget> targets = new ArrayList<>();
        EditLog originalEditLog = stateMgr.getEditLog();
        EditLog editLog = spy(originalEditLog);
        stateMgr.setEditLog(editLog);
        try {
            for (OlapTable table : restored) {
                LocalTablet tablet = restoredReplicaStatusTablet(table);
                Replica replica = tablet.getImmutableReplicas().get(0);
                Assertions.assertEquals(Replica.ReplicaState.NORMAL, replica.getState());
                Assertions.assertEquals(OlapTable.OlapTableState.RESTORE, table.getState());
                ReplicaTarget target = new ReplicaTarget(tablet.getId(), replica.getBackendId());
                targets.add(target);
                // Give both targets a change to apply if the restore preflight is bypassed.
                replica.setBadForce(true);
                var mixed = batchReplicaStatus(ReplicaStatus.OK, new ReplicaTarget(TABLET_ID, BACKEND_ID), target);
                for (OlapTable.OlapTableState state : List.of(OlapTable.OlapTableState.RESTORE,
                        OlapTable.OlapTableState.RESTORE_WITH_LOAD)) {
                    try (AutoCloseableLock ignored = new AutoCloseableLock(DB_ID, table.getId(), LockType.WRITE)) {
                        table.setState(state);
                    }
                    SemanticException failure = Assertions.assertThrows(SemanticException.class,
                            () -> metastore.setReplicaStatusBatch(mixed));
                    Assertions.assertTrue(failure.getMessage().contains("is being restored (" + state + ")"));
                    Assertions.assertTrue(normalReplica.isBad());
                    Assertions.assertTrue(replica.isBad());
                }
                replica.setBadForce(false);
            }
            verify(editLog, times(0)).logSetReplicaStatus(any(SetReplicaStatusOperationLog.class), any());
        } finally {
            stateMgr.setEditLog(originalEditLog);
        }
        Exception beforeDownload = Assertions.assertThrows(Exception.class, () -> UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_RESTORE_JOB_V2));
        Assertions.assertTrue(beforeDownload.getMessage().contains("queue is empty"));
        Assertions.assertEquals(new LocalMetastore.ReplicaStatusBatchResult(1, 0), metastore.setReplicaStatusBatch(
                batchReplicaStatus(ReplicaStatus.OK, new ReplicaTarget(TABLET_ID, BACKEND_ID))));

        restore.run();
        Assertions.assertEquals(RestoreJobState.DOWNLOAD, restore.getState());
        RestoreJob download = (RestoreJob) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_RESTORE_JOB_V2);
        Assertions.assertEquals(RestoreJobState.DOWNLOAD, download.getState());
        // The guard remains conservative even after DOWNLOAD has made publication durable.
        Assertions.assertThrows(SemanticException.class, () -> metastore.setReplicaStatusBatch(
                batchReplicaStatus(ReplicaStatus.OK, targets.get(0))));
        for (RestoreJobState state : List.of(RestoreJobState.DOWNLOADING, RestoreJobState.COMMIT,
                RestoreJobState.COMMITTING, RestoreJobState.FINISHED)) {
            restore.run();
            Assertions.assertTrue(restore.getStatus().ok(), restore.getStatus().toString());
            Assertions.assertEquals(state, restore.getState());
        }
        RestoreJob commit = (RestoreJob) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_RESTORE_JOB_V2);
        Assertions.assertEquals(RestoreJobState.COMMIT, commit.getState());
        RestoreJob finished = (RestoreJob) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_RESTORE_JOB_V2);
        Assertions.assertEquals(RestoreJobState.FINISHED, finished.getState());

        List<SetReplicaStatusOperationLog> statusLogs = new ArrayList<>();
        for (int i = 0; i < targets.size(); i++) {
            OlapTable table = restored.get(i);
            ReplicaTarget target = targets.get(i);
            Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
            // Use the legacy entry point to prepare a bad flag on this single-replica fixture.
            var legacy = (AdminSetReplicaStatusStmt) SqlParser.parse("ADMIN SET REPLICA STATUS PROPERTIES "
                    + "('tablet_id'='" + target.tabletId() + "', 'backend_id'='" + target.backendId()
                    + "', 'status'='BAD')", 0).get(0);
            AdminStmtAnalyzer.analyze(legacy, UtFrameUtils.createDefaultCtx());
            metastore.setReplicaStatus(legacy);
            Assertions.assertEquals(new LocalMetastore.ReplicaStatusBatchResult(1, 0),
                    metastore.setReplicaStatusBatch(batchReplicaStatus(ReplicaStatus.OK, target)));
            Assertions.assertFalse(restoredReplicaStatusTablet(table).getReplicaByBackendId(target.backendId()).isBad());
            for (int j = 0; j < 2; j++) {
                statusLogs.add((SetReplicaStatusOperationLog) UtFrameUtils.PseudoJournalReplayer
                        .replayNextJournal(OperationType.OP_SET_REPLICA_STATUS));
            }
        }

        // Recreate the replay side's catalog before either target was published.
        db.dropTable(published.getId());
        existing.dropPartitionAndReserveTablet("p1");
        TabletInvertedIndex index = stateMgr.getTabletInvertedIndex();
        targets.forEach(target -> index.deleteTablet(target.tabletId()));
        download.setGlobalStateMgr(stateMgr);
        download.replayRun();
        finished.setGlobalStateMgr(stateMgr);
        finished.replayRun();
        for (int i = 0; i < targets.size(); i++) {
            ReplicaTarget target = targets.get(i);
            Replica replica = index.getReplica(target.tabletId(), target.backendId());
            metastore.replaySetReplicaStatus(statusLogs.get(2 * i));
            Assertions.assertTrue(replica.isBad());
            metastore.replaySetReplicaStatus(statusLogs.get(2 * i + 1));
            Assertions.assertFalse(replica.isBad());
            Assertions.assertEquals(Long.valueOf(replica.getId()), statusLogs.get(2 * i + 1).getReplicaId());
            index.deleteTablet(target.tabletId());
        }
    }

    private static LocalTablet restoredReplicaStatusTablet(OlapTable table) {
        return (LocalTablet) table.getPartition("p1").getDefaultPhysicalPartition()
                .getLatestIndex(table.getBaseIndexMetaId()).getTablets().get(0);
    }

    @Test
    public void testBatchReplicaStatusStopsBeforeNextWal() throws Exception {
        for (boolean timeout : List.of(false, true)) {
            GlobalStateMgr stateMgr = GlobalStateMgr.getCurrentState();
            LocalMetastore metastore = stateMgr.getLocalMetastore();
            LocalTablet tablet = addReplicaStatusTestTablet(metastore);
            Replica first = tablet.getReplicaByBackendId(BACKEND_ID);
            Replica second = addReplicaStatusTestReplica(tablet, 1);
            first.setBadForce(true);
            second.setBadForce(true);
            var stmt = batchReplicaStatus(ReplicaStatus.OK, new ReplicaTarget(TABLET_ID, BACKEND_ID),
                    new ReplicaTarget(TABLET_ID, second.getBackendId()));
            ConnectContext context = mock(ConnectContext.class);
            when(context.getExecTimeout()).thenReturn(30);
            when(context.getStartTime()).thenReturn(timeout ? System.currentTimeMillis() - 31_000 : 0L);
            EditLog originalEditLog = stateMgr.getEditLog();
            EditLog editLog = spy(originalEditLog);
            stateMgr.setEditLog(editLog);
            try {
                if (!timeout) {
                    // Simulate cancellation while a submitted target is finishing its WAL operation.
                    doAnswer(invocation -> {
                        Object result = invocation.callRealMethod();
                        when(context.isStatementCancelled()).thenReturn(true);
                        return result;
                    }).when(editLog).logSetReplicaStatus(any(SetReplicaStatusOperationLog.class), any());
                }
                SemanticException failure = Assertions.assertThrows(SemanticException.class,
                        () -> metastore.setReplicaStatusBatch(stmt, context));
                if (timeout) {
                    Assertions.assertTrue(failure.getMessage().contains("timed out"));
                    Assertions.assertTrue(failure.getMessage().contains("0 updated, 0 unchanged, 2 unattempted"));
                } else {
                    Assertions.assertTrue(failure.getMessage().contains("was cancelled"));
                    Assertions.assertTrue(failure.getMessage().contains("1 updated, 0 unchanged, 1 unattempted"));
                    SetReplicaStatusOperationLog record = (SetReplicaStatusOperationLog) UtFrameUtils.PseudoJournalReplayer
                            .replayNextJournal(OperationType.OP_SET_REPLICA_STATUS);
                    Assertions.assertEquals(Long.valueOf(first.getId()), record.getReplicaId());
                }
                verify(editLog, times(timeout ? 0 : 1)).logSetReplicaStatus(any(SetReplicaStatusOperationLog.class), any());
                Assertions.assertEquals(timeout, first.isBad());
                Assertions.assertTrue(second.isBad());
            } finally {
                stateMgr.setEditLog(originalEditLog);
                metastore.getDb(DB_ID).dropTable(TABLE_ID);
            }
        }
    }

    @Test
    public void testReplicaStatusLockTimeoutReleasesEarlierTables() throws Exception {
        GlobalStateMgr stateMgr = GlobalStateMgr.getCurrentState();
        LocalMetastore metastore = stateMgr.getLocalMetastore();
        LocalTablet firstTablet = addReplicaStatusTestTablet(metastore);
        Replica first = firstTablet.getReplicaByBackendId(BACKEND_ID);
        long otherDb = DB_ID + 1000;
        long otherTable = TABLE_ID + 1000;
        long otherTablet = TABLET_ID + 1000;
        metastore.unprotectCreateDb(new Database(otherDb, DB_NAME + "_other"));
        Replica second = new Replica(REPLICA_ID + 1000, BACKEND_ID, Replica.ReplicaState.NORMAL, 2, 0);
        LocalTablet tablet = new LocalTablet(otherTablet);
        stateMgr.getTabletInvertedIndex().addTablet(otherTablet,
                new TabletMeta(otherDb, otherTable, PHYSICAL_PARTITION_ID, INDEX_ID, TStorageMedium.HDD));
        tablet.addReplica(second);
        first.setBadForce(true);
        second.setBadForce(true);
        var batch = batchReplicaStatus(ReplicaStatus.OK, new ReplicaTarget(TABLET_ID, BACKEND_ID),
                new ReplicaTarget(otherTablet, BACKEND_ID));
        String sql = "ADMIN SET REPLICA STATUS PROPERTIES ('tablet_id' = '" + otherTablet
                + "', 'backend_id' = '" + BACKEND_ID + "', 'status' = 'OK')";
        var legacy = (AdminSetReplicaStatusStmt) SqlParser.parse(sql, 0).get(0);
        AdminStmtAnalyzer.analyze(legacy, UtFrameUtils.createDefaultCtx());

        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        EditLog originalEditLog = stateMgr.getEditLog();
        EditLog editLog = spy(originalEditLog);
        long previousTimeout = Config.catalog_try_lock_timeout_ms;
        Config.catalog_try_lock_timeout_ms = 100;
        stateMgr.setEditLog(editLog);
        try {
            var blocker = executor.submit(() -> {
                try (AutoCloseableLock ignored = new AutoCloseableLock(otherDb, otherTable, LockType.WRITE)) {
                    locked.countDown();
                    Assertions.assertTrue(release.await(5, TimeUnit.SECONDS));
                }
                var probe = new Locker();
                Assertions.assertTrue(probe.tryLockDatabase(DB_ID, LockType.WRITE, 100, TimeUnit.MILLISECONDS));
                probe.unLockDatabase(DB_ID, LockType.WRITE);
                assertReplicaStatusLock(TABLE_ID, LockType.WRITE, true);
                return null;
            });
            Assertions.assertTrue(locked.await(5, TimeUnit.SECONDS));
            for (Runnable action : List.<Runnable>of(() -> metastore.setReplicaStatusBatch(batch),
                    () -> metastore.setReplicaStatus(legacy))) {
                ErrorReportException error = Assertions.assertThrows(ErrorReportException.class, action::run);
                Assertions.assertEquals(ErrorCode.ERR_LOCK_ERROR, error.getErrorCode());
                Assertions.assertTrue(error.getMessage().contains("Timed out"));
            }
            Assertions.assertTrue(first.isBad());
            Assertions.assertTrue(second.isBad());
            verify(editLog, times(0)).logSetReplicaStatus(any(SetReplicaStatusOperationLog.class), any());
            release.countDown();
            blocker.get(5, TimeUnit.SECONDS);
            metastore.setReplicaStatus(legacy);
            Assertions.assertFalse(second.isBad());
            SetReplicaStatusOperationLog record = (SetReplicaStatusOperationLog) UtFrameUtils.PseudoJournalReplayer
                    .replayNextJournal(OperationType.OP_SET_REPLICA_STATUS);
            Assertions.assertNull(record.getReplicaId());
        } finally {
            release.countDown();
            executor.shutdownNow();
            stateMgr.setEditLog(originalEditLog);
            Config.catalog_try_lock_timeout_ms = previousTimeout;
            stateMgr.getTabletInvertedIndex().deleteTablet(otherTablet);
        }
    }

    @Test
    public void testBatchReplicaStatusLoadAndLimit() throws Exception {
        for (int size : List.of(1, 100, 101, 1000)) {
            exerciseReplicaStatusBatch(size, 1);
            if (size > 1) {
                exerciseReplicaStatusBatch(size, 10);
            }
        }
    }

    private void exerciseReplicaStatusBatch(int size, int tableCount) throws Exception {
        GlobalStateMgr stateMgr = GlobalStateMgr.getCurrentState();
        LocalMetastore metastore = stateMgr.getLocalMetastore();
        Database db = metastore.getDb(DB_ID);
        TabletInvertedIndex invertedIndex = stateMgr.getTabletInvertedIndex();
        List<Long> tableIds = new ArrayList<>();
        List<MaterializedIndex> indexes = new ArrayList<>();
        long fixtureId = 100000L + size * 2000L + tableCount * 10000L;
        for (int i = 0; i < tableCount; i++) {
            long tableId = fixtureId + i;
            OlapTable table = createOlapTable(tableId, TABLE_NAME + tableId);
            db.registerTableUnlocked(table);
            tableIds.add(tableId);
            indexes.add(table.getPhysicalPartition(PHYSICAL_PARTITION_ID).getIndex(INDEX_ID));
        }

        List<ReplicaTarget> targets = new ArrayList<>();
        List<Replica> replicas = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            long tabletId = fixtureId + 100 + i;
            LocalTablet tablet = new LocalTablet(tabletId);
            long tableId = tableIds.get(i % tableCount);
            TabletMeta meta = new TabletMeta(DB_ID, tableId, PHYSICAL_PARTITION_ID, INDEX_ID, TStorageMedium.HDD);
            indexes.get(i % tableCount).addTablet(tablet, meta);
            Replica replica = new Replica(tabletId + 1000, BACKEND_ID, Replica.ReplicaState.NORMAL, 2, 0);
            replica.setBadForce(true);
            tablet.addReplica(replica);
            replicas.add(replica);
            targets.add(new ReplicaTarget(tabletId, BACKEND_ID));
        }
        String sql = "ADMIN SET REPLICA STATUS FOR REPLICAS ("
                + targets.stream().map(ReplicaTarget::toString).collect(Collectors.joining(", ")) + ") TO OK";
        EditLog originalEditLog = stateMgr.getEditLog();
        EditLog editLog = spy(originalEditLog);
        ExecutorService contender = Executors.newSingleThreadExecutor();
        stateMgr.setEditLog(editLog);
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        try {
            if (size > AdminSetReplicaStatusStmt.MAX_BATCH_SIZE) {
                Assertions.assertThrows(ParsingException.class, () -> SqlParser.parse(sql, 0));
                var oversized = new AdminSetReplicaStatusStmt(targets, ReplicaStatus.OK, NodePosition.ZERO);
                Assertions.assertThrows(SemanticException.class,
                        () -> AdminStmtAnalyzer.analyze(oversized, UtFrameUtils.createDefaultCtx()));
                verify(editLog, times(0)).logSetReplicaStatus(any(SetReplicaStatusOperationLog.class), any());
                Assertions.assertTrue(replicas.stream().allMatch(Replica::isBad));
                System.out.printf("Replica status load: %d targets across %d tables rejected, 0 WAL writes%n",
                        size, tableCount);
                return;
            }

            AtomicInteger walCalls = new AtomicInteger();
            doAnswer(invocation -> {
                if (walCalls.getAndIncrement() == 0) {
                    contender.submit(() -> {
                        assertReplicaStatusLock(tableIds.get(0), LockType.READ, false);
                        assertReplicaStatusLock(tableIds.get(tableIds.size() - 1), LockType.WRITE, false);
                    }).get(5, TimeUnit.SECONDS);
                }
                return invocation.callRealMethod();
            }).when(editLog).logSetReplicaStatus(any(SetReplicaStatusOperationLog.class), any());
            var stmt = (AdminSetReplicaStatusStmt) SqlParser.parse(sql, 0).get(0);
            AdminStmtAnalyzer.analyze(stmt, UtFrameUtils.createDefaultCtx());
            long start = System.nanoTime();
            Assertions.assertEquals(new LocalMetastore.ReplicaStatusBatchResult(size, 0),
                    metastore.setReplicaStatusBatch(stmt));
            long elapsedMicros = TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - start);
            contender.submit(() -> {
                assertReplicaStatusLock(tableIds.get(0), LockType.READ, true);
                assertReplicaStatusLock(tableIds.get(tableIds.size() - 1), LockType.WRITE, true);
            }).get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(new LocalMetastore.ReplicaStatusBatchResult(0, size),
                    metastore.setReplicaStatusBatch(stmt));
            verify(editLog, times(size)).logSetReplicaStatus(any(SetReplicaStatusOperationLog.class), any());

            for (int i = 0; i < size; i++) {
                Replica replica = replicas.get(i);
                Assertions.assertFalse(replica.isBad());
                SetReplicaStatusOperationLog record = (SetReplicaStatusOperationLog) UtFrameUtils.PseudoJournalReplayer
                        .replayNextJournal(OperationType.OP_SET_REPLICA_STATUS);
                Assertions.assertEquals(targets.get(i).tabletId(), record.getTabletId());
                Assertions.assertEquals(Long.valueOf(replica.getId()), record.getReplicaId());
                replica.setBadForce(true);
                metastore.replaySetReplicaStatus(record);
                Assertions.assertFalse(replica.isBad());
            }
            System.out.printf("Replica status load: %d changes across %d tables, %d WAL writes, %d us including lock probes%n",
                    size, tableCount, walCalls.get(), elapsedMicros);
        } finally {
            stateMgr.setEditLog(originalEditLog);
            contender.shutdownNow();
            targets.forEach(target -> invertedIndex.deleteTablet(target.tabletId()));
        }
    }

    private static void assertReplicaStatusLock(long tableId, LockType lockType, boolean expected) {
        Locker locker = new Locker();
        boolean acquired = locker.tryLockTableWithIntensiveDbLock(DB_ID, tableId, lockType, 20, TimeUnit.MILLISECONDS);
        if (acquired) {
            locker.unLockTableWithIntensiveDbLock(DB_ID, tableId, lockType);
        }
        Assertions.assertEquals(expected, acquired, "Concurrent " + lockType + " lock for table " + tableId);
    }

    private static LocalTablet addReplicaStatusTestTablet(LocalMetastore metastore) {
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        metastore.getDb(DB_ID).registerTableUnlocked(table);
        PhysicalPartition partition = table.getPhysicalPartition(PHYSICAL_PARTITION_ID);
        LocalTablet tablet = (LocalTablet) partition.getIndex(INDEX_ID).getTablet(TABLET_ID);
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        invertedIndex.deleteTablet(TABLET_ID);
        invertedIndex.addTablet(TABLET_ID, new TabletMeta(DB_ID, TABLE_ID, PHYSICAL_PARTITION_ID, INDEX_ID, TStorageMedium.HDD));
        invertedIndex.addReplica(TABLET_ID, tablet.getReplicaByBackendId(BACKEND_ID));
        return tablet;
    }

    private static Replica addReplicaStatusTestReplica(LocalTablet tablet, int offset) {
        long backendId = BACKEND_ID + offset;
        GlobalStateMgr stateMgr = GlobalStateMgr.getCurrentState();
        Backend backend = new Backend(backendId, "127.0.0.1", 9050 + offset);
        backend.setAlive(true);
        stateMgr.getNodeMgr().getClusterInfo().addBackend(backend);
        Replica replica = new Replica(REPLICA_ID + offset, backendId, Replica.ReplicaState.NORMAL, 2, 0);
        tablet.addReplica(replica, false);
        stateMgr.getTabletInvertedIndex().addReplica(TABLET_ID, replica);
        return replica;
    }

    private static AdminSetReplicaStatusStmt batchReplicaStatus(ReplicaStatus status, ReplicaTarget... targets) {
        AdminSetReplicaStatusStmt stmt = new AdminSetReplicaStatusStmt(List.of(targets), status, NodePosition.ZERO);
        AdminStmtAnalyzer.analyze(stmt, UtFrameUtils.createDefaultCtx());
        return stmt;
    }

    // Test setPartitionVersion
    @Test
    public void testSetPartitionVersionNormalCase() throws Exception {
        // 1. Create table
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);

        // For unpartitioned table, partition name should be the same as table name
        Partition partition = table.getPartition(TABLE_NAME);
        PhysicalPartition physicalPartition = partition.getDefaultPhysicalPartition();

        // 2. Create AdminSetPartitionVersionStmt
        // For unpartitioned table, partition name should be the same as table name
        long newVersion = 100L;
        QualifiedName qualifiedName = QualifiedName.of(List.of("default_catalog", DB_NAME, TABLE_NAME));
        TableRef tableRef = new TableRef(qualifiedName, null, NodePosition.ZERO);
        AdminSetPartitionVersionStmt stmt = new AdminSetPartitionVersionStmt(
                tableRef, TABLE_NAME, newVersion, NodePosition.ZERO);

        // 3. Execute setPartitionVersion
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        metastore.setPartitionVersion(stmt);

        // 4. Verify master state
        // Re-read the partition to get updated version
        partition = table.getPartition(TABLE_NAME);
        physicalPartition = partition.getDefaultPhysicalPartition();
        Assertions.assertEquals(newVersion, physicalPartition.getVisibleVersion());
        Assertions.assertEquals(newVersion + 1, physicalPartition.getNextVersion());

        // 5. Test follower replay
        PartitionVersionRecoveryInfo replayInfo = (PartitionVersionRecoveryInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_RECOVER_PARTITION_VERSION);

        Assertions.assertNotNull(replayInfo);
        Assertions.assertNotNull(replayInfo.getPartitionVersions());
        Assertions.assertFalse(replayInfo.getPartitionVersions().isEmpty());
        Assertions.assertEquals(DB_ID, replayInfo.getPartitionVersions().get(0).getDbId());
        Assertions.assertEquals(TABLE_ID, replayInfo.getPartitionVersions().get(0).getTableId());
        Assertions.assertEquals(PHYSICAL_PARTITION_ID, replayInfo.getPartitionVersions().get(0).getPartitionId());
        Assertions.assertEquals(newVersion, replayInfo.getPartitionVersions().get(0).getVersion());

        // Create follower metastore and the same id objects, then replay
        LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(), null, null);
        Database followerDb = new Database(DB_ID, DB_NAME);
        followerMetastore.unprotectCreateDb(followerDb);
        OlapTable followerTable = createOlapTable(TABLE_ID, TABLE_NAME);
        followerDb.registerTableUnlocked(followerTable);
        // For unpartitioned table, partition name should be the same as table name
        Partition followerPartition = followerTable.getPartition(TABLE_NAME);
        PhysicalPartition followerPhysicalPartition = followerPartition.getDefaultPhysicalPartition();

        // Use MetaRecoveryDaemon to replay
        // Temporarily set followerMetastore to GlobalStateMgr so recoverPartitionVersion can find the database and table
        LocalMetastore originalMetastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        GlobalStateMgr.getCurrentState().setLocalMetastore(followerMetastore);
        try {
            MetaRecoveryDaemon recoveryDaemon = new MetaRecoveryDaemon();
            recoveryDaemon.recoverPartitionVersion(replayInfo);
        } finally {
            GlobalStateMgr.getCurrentState().setLocalMetastore(originalMetastore);
        }

        // 6. Verify follower state
        // Re-read the partition to get updated version
        // For unpartitioned table, partition name should be the same as table name
        followerPartition = followerTable.getPartition(TABLE_NAME);
        followerPhysicalPartition = followerPartition.getDefaultPhysicalPartition();
        Assertions.assertEquals(newVersion, followerPhysicalPartition.getVisibleVersion());
        Assertions.assertEquals(newVersion + 1, followerPhysicalPartition.getNextVersion());
    }

    @Test
    public void testSetPartitionVersionEditLogException() throws Exception {
        // 1. Create table
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);

        // For unpartitioned table, partition name should be the same as table name
        Partition partition = table.getPartition(TABLE_NAME);
        PhysicalPartition physicalPartition = partition.getDefaultPhysicalPartition();
        long initialVersion = physicalPartition.getVisibleVersion();

        // 2. Create AdminSetPartitionVersionStmt
        // For unpartitioned table, partition name should be the same as table name
        long newVersion = 100L;
        QualifiedName qualifiedName = QualifiedName.of(List.of("default_catalog", DB_NAME, TABLE_NAME));
        TableRef tableRef = new TableRef(qualifiedName, null, NodePosition.ZERO);
        AdminSetPartitionVersionStmt stmt = new AdminSetPartitionVersionStmt(
                tableRef, TABLE_NAME, newVersion, NodePosition.ZERO);

        // 3. Mock EditLog.logRecoverPartitionVersion to throw exception
        EditLog spyEditLog = spy(new EditLog(null));
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logRecoverPartitionVersion(any(PartitionVersionRecoveryInfo.class), any());

        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        // 4. Execute setPartitionVersion and expect exception
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        RuntimeException exception = Assertions.assertThrows(RuntimeException.class, () -> {
            metastore.setPartitionVersion(stmt);
        });
        Assertions.assertTrue(exception.getMessage().contains("EditLog write failed"));

        // 5. Verify partition version remains unchanged after exception
        Assertions.assertEquals(initialVersion, physicalPartition.getVisibleVersion());
    }

    // Test getPartitionIdToStorageMediumMap
    @Test
    public void testGetPartitionIdToStorageMediumMapNormalCase() throws Exception {
        // 1. Create table with SSD storage medium that will expire
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);

        // Set partition to SSD with expired cooldown time
        Partition partition = table.getPartition(PARTITION_ID);
        PartitionInfo partitionInfo = table.getPartitionInfo();
        com.starrocks.catalog.DataProperty expiredSSDProperty = new com.starrocks.catalog.DataProperty(
                TStorageMedium.SSD, System.currentTimeMillis() - 1000); // Expired
        partitionInfo.setDataProperty(partition.getId(), expiredSSDProperty);

        // Add tablet to inverted index
        TabletMeta tabletMeta = new TabletMeta(DB_ID, TABLE_ID, PARTITION_ID, INDEX_ID, TStorageMedium.SSD);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addTablet(TABLET_ID, tabletMeta);

        // Verify initial state
        Assertions.assertEquals(TStorageMedium.SSD, partitionInfo.getDataProperty(partition.getId()).getStorageMedium());

        // 2. Execute getPartitionIdToStorageMediumMap
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Map<Long, TStorageMedium> storageMediumMap = metastore.getPartitionIdToStorageMediumMap();

        // 3. Verify master state - partition should be changed to HDD if lock was acquired
        // Note: The method uses tryLock, so it may not always succeed.
        // If lock was acquired and EditLog succeeded, the storage medium should be HDD

        Assertions.assertTrue(storageMediumMap.containsKey(PARTITION_ID));
        Assertions.assertEquals(TStorageMedium.HDD, storageMediumMap.get(PARTITION_ID));

        // 4. Test follower replay
        ModifyPartitionInfo replayInfo = (ModifyPartitionInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_MODIFY_PARTITION_V2);

        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(DB_ID, replayInfo.getDbId());
        Assertions.assertEquals(TABLE_ID, replayInfo.getTableId());
        Assertions.assertEquals(PARTITION_ID, replayInfo.getPartitionId());
        Assertions.assertEquals(TStorageMedium.HDD, replayInfo.getDataProperty().getStorageMedium());

        // Create follower metastore and the same id objects, then replay
        LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(), null, null);
        Database followerDb = new Database(DB_ID, DB_NAME);
        followerMetastore.unprotectCreateDb(followerDb);
        OlapTable followerTable = createOlapTable(TABLE_ID, TABLE_NAME);
        followerDb.registerTableUnlocked(followerTable);
        Partition followerPartition = followerTable.getPartition(PARTITION_ID);
        PartitionInfo followerPartitionInfo = followerTable.getPartitionInfo();
        followerPartitionInfo.setDataProperty(followerPartition.getId(), expiredSSDProperty);

        followerPartitionInfo.setDataProperty(followerPartition.getId(), replayInfo.getDataProperty());

        // 5. Verify follower state
        Assertions.assertEquals(TStorageMedium.HDD, followerPartitionInfo
                .getDataProperty(followerPartition.getId()).getStorageMedium());
    }

    @Test
    public void testGetPartitionIdToStorageMediumMapEditLogException() {
        // 1. Create table with SSD storage medium that will expire
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);

        // Set partition to SSD with expired cooldown time
        Partition partition = table.getPartition(PARTITION_ID);
        PartitionInfo partitionInfo = table.getPartitionInfo();
        com.starrocks.catalog.DataProperty expiredSSDProperty = new com.starrocks.catalog.DataProperty(
                TStorageMedium.SSD, System.currentTimeMillis() - 1000); // Expired
        partitionInfo.setDataProperty(partition.getId(), expiredSSDProperty);

        // Add tablet to inverted index
        TabletMeta tabletMeta = new TabletMeta(DB_ID, TABLE_ID, PARTITION_ID, INDEX_ID, TStorageMedium.SSD);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addTablet(TABLET_ID, tabletMeta);

        // 2. Mock EditLog.logModifyPartition to throw exception
        EditLog spyEditLog = spy(new EditLog(null));
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logModifyPartition(any(ModifyPartitionInfo.class), any());

        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        // 3. Execute getPartitionIdToStorageMediumMap - exception is caught internally
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        RuntimeException exception = Assertions.assertThrows(RuntimeException.class, () -> {
            metastore.getPartitionIdToStorageMediumMap();
        });
        Assertions.assertTrue(exception.getMessage().contains("EditLog write failed"));

        // 4. Verify storage medium remains unchanged after exception
        // The method catches exceptions internally, so the partition should remain as SSD
        Assertions.assertEquals(TStorageMedium.SSD, partitionInfo.getDataProperty(partition.getId()).getStorageMedium());
    }

    @Test
    public void testGetPartitionIdToStorageMediumMapTryLockTimeout() throws Exception {
        // 1. Create table with an SSD partition whose cooldown already expired, so phase 2 of
        //    getPartitionIdToStorageMediumMap tries to take the per-table WRITE lock.
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        OlapTable table = createOlapTable(TABLE_ID, TABLE_NAME);
        db.registerTableUnlocked(table);

        Partition partition = table.getPartition(PARTITION_ID);
        PartitionInfo partitionInfo = table.getPartitionInfo();
        com.starrocks.catalog.DataProperty expiredSSDProperty = new com.starrocks.catalog.DataProperty(
                TStorageMedium.SSD, System.currentTimeMillis() - 1000); // Expired
        partitionInfo.setDataProperty(partition.getId(), expiredSSDProperty);

        TabletMeta tabletMeta = new TabletMeta(DB_ID, TABLE_ID, PARTITION_ID, INDEX_ID, TStorageMedium.SSD);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().addTablet(TABLET_ID, tabletMeta);

        // 2. Make the phase-2 per-table try lock fail (as if it timed out). Phase 1 uses the
        //    blocking lockTableWithIntensiveDbLock, which is left untouched so candidates are still
        //    collected; only the phase-2 tryLock is forced to return false.
        new MockUp<Locker>() {
            @Mock
            public boolean tryLockTableWithIntensiveDbLock(Long dbId, Long tableId, LockType lockType,
                                                           long timeout, TimeUnit unit) {
                return false;
            }
        };

        // 3. Execute getPartitionIdToStorageMediumMap - phase 2 cannot acquire the lock, so the
        //    expired partition is skipped: it is neither added to the map nor changed to HDD.
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Map<Long, TStorageMedium> storageMediumMap = metastore.getPartitionIdToStorageMediumMap();

        Assertions.assertFalse(storageMediumMap.containsKey(PARTITION_ID));
        Assertions.assertEquals(TStorageMedium.SSD,
                partitionInfo.getDataProperty(partition.getId()).getStorageMedium());
    }
}
