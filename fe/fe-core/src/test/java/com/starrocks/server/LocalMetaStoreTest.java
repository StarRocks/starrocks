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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.staros.client.StarClientException;
import com.staros.proto.StatusCode;
import com.starrocks.catalog.ColocateGroupSchema;
import com.starrocks.catalog.ColocateTableIndex;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DataProperty;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DistributionInfo;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableProperty;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.catalog.VacuumState;
import com.starrocks.catalog.system.SystemId;
import com.starrocks.catalog.system.information.InfoSchemaDb;
import com.starrocks.catalog.system.sys.SysDb;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.LeaderDaemon;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.connector.hive.HiveStorageFormat;
import com.starrocks.lake.LakeTable;
import com.starrocks.lake.LakeTableHelper;
import com.starrocks.lake.LakeTablet;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.persist.DropInfo;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.PartitionVacuumStateInfo;
import com.starrocks.persist.PhysicalPartitionPersistInfoV2;
import com.starrocks.persist.TruncateTableInfo;
import com.starrocks.persist.WALApplier;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.TruncateTableAnalyzer;
import com.starrocks.sql.ast.ColumnRenameClause;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TruncateTableStmt;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.statistic.StatisticsMetaManager;
import com.starrocks.task.TabletTaskExecutor;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.starrocks.thrift.TStorageMedium.HDD;
import static com.starrocks.thrift.TStorageType.COLUMN;
import static com.starrocks.type.IntegerType.BIGINT;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

public class LocalMetaStoreTest {
    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    // Static field for tracking deleteAllReplicas calls in static mock methods
    // Static @Mock methods cannot access non-static local variables
    private static AtomicBoolean deleteAllReplicasCalledSecondTable;

    // Static field for tracking table ID in static mock methods (static mocks cannot access local variables)
    private static long secondTableIdForLakeExceptionTest;
    private static long secondTableIdForOlapExceptionTest;

    @BeforeAll
    public static void beforeClass() throws Exception {
        Config.alter_scheduler_interval_millisecond = 1000;
        FeConstants.runningUnitTest = true;

        UtFrameUtils.createMinStarRocksCluster(true, RunMode.SHARED_NOTHING);

        // StatisticsMetaManager waits Config.statistic_manager_sleep_time_sec (60s) after the cluster comes
        // up and then creates the _statistics_ database and its nine tables, each through
        // LocalMetastore.createTable -> onCreate. Cases here observe process-wide side effects of table
        // creation - testCreateTableIfNotExists counts onCreate through a JVM-wide MockUp,
        // testTruncateInTheMiddleOfDatabaseDropped compares global tablet counts - so whenever this class
        // outlives that delay, as it does on a loaded runner, the burst lands inside a case and breaks it
        // (the onCreate count reads 9 instead of 0). Quiesce the daemon once here.
        StatisticsMetaManager statisticsMetaManager = (StatisticsMetaManager) Deencapsulation.getField(
                GlobalStateMgr.getCurrentState(), "statisticsMetaManager");
        Assertions.assertTrue(statisticsMetaManager.isRunning(),
                "the statistics daemon must be up before it is stopped; otherwise a later start() would "
                        + "clear the stop request and resurrect the racing table creation");
        statisticsMetaManager.setStop();
        LeaderDaemon.awaitQuiesced(List.of(statisticsMetaManager), 30_000L);

        // create connect context
        connectContext = UtFrameUtils.createDefaultCtx();
        connectContext.setQueryId(UUIDUtil.genUUID());
        starRocksAssert = new StarRocksAssert(connectContext);

        starRocksAssert.withDatabase("test").useDatabase("test")
                    .withTable(
                                "CREATE TABLE test.t1(k1 int, k2 int, k3 int)" +
                                            " distributed by hash(k1) buckets 3 properties('replication_num' = '1');");

    }

    @BeforeEach
    public void setUp() {
        UtFrameUtils.setUpForPersistTest();
        // Reset static fields used by mock methods to avoid cross-test contamination
        secondTableIdForLakeExceptionTest = 0;
        secondTableIdForOlapExceptionTest = 0;
        deleteAllReplicasCalledSecondTable = new AtomicBoolean(false);
    }

    @AfterEach
    public void teardown() {
        UtFrameUtils.tearDownForPersisTest();
    }

    @Test
    public void testGetNewPartitionsFromPartitions() throws DdlException {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "t1");
        Assertions.assertTrue(table instanceof OlapTable);
        OlapTable olapTable = (OlapTable) table;
        Partition sourcePartition = olapTable.getPartition("t1");
        List<Long> sourcePartitionIds = Lists.newArrayList(sourcePartition.getId());
        List<Long> tmpPartitionIds = Lists.newArrayList(connectContext.getGlobalStateMgr().getNextId());
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        Map<Long, String> origPartitions = Maps.newHashMap();
        OlapTable copiedTable = localMetastore.getCopiedTable(db, olapTable, sourcePartitionIds, origPartitions);
        Assertions.assertEquals(olapTable.getName(), copiedTable.getName());
        Set<Long> tabletIdSet = Sets.newHashSet();
        List<Partition> newPartitions = localMetastore.getNewPartitionsFromPartitions(db,
                    olapTable, sourcePartitionIds, origPartitions, copiedTable, "_100", tabletIdSet, tmpPartitionIds,
                    null, WarehouseManager.DEFAULT_RESOURCE);
        Assertions.assertEquals(sourcePartitionIds.size(), newPartitions.size());
        Assertions.assertEquals(1, newPartitions.size());
        Partition newPartition = newPartitions.get(0);
        Assertions.assertEquals("t1_100", newPartition.getName());
        olapTable.addTempPartition(newPartition);

        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        partitionInfo.addPartition(newPartition.getId(), partitionInfo.getDataProperty(sourcePartition.getId()),
                    partitionInfo.getReplicationNum(sourcePartition.getId()));
        olapTable.replacePartition(db.getId(), "t1", "t1_100");

        Assertions.assertEquals(newPartition.getId(), olapTable.getPartition("t1").getId());
    }

    @Test
    public void testVersionEpochAssignedWhenCreatingPartitions() throws Exception {
        String tableName = "t_version_epoch_ut";
        starRocksAssert.useDatabase("test").withTable("CREATE TABLE test." + tableName + "(k1 int)"
                    + " DISTRIBUTED BY RANDOM BUCKETS 3 PROPERTIES('replication_num' = '1')");

        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), tableName);
        Partition partition = table.getPartitions().iterator().next();
        Assertions.assertTrue(partition.getDefaultPhysicalPartition().getVersionEpoch() > 0);

        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        localMetastore.addSubPartitions(db, table, partition, 1, WarehouseManager.DEFAULT_RESOURCE);
        Assertions.assertEquals(2, partition.getSubPartitions().size());
        for (PhysicalPartition physicalPartition : partition.getSubPartitions()) {
            Assertions.assertTrue(physicalPartition.getVersionEpoch() > 0);
        }
    }

    @Test
    public void testLoadClusterV2() throws Exception {
        LocalMetastore localMetaStore = new LocalMetastore(GlobalStateMgr.getCurrentState(),
                    GlobalStateMgr.getCurrentState().getRecycleBin(),
                    GlobalStateMgr.getCurrentState().getColocateTableIndex());

        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        localMetaStore.save(image.getImageWriter());

        SRMetaBlockReader reader = new SRMetaBlockReaderV2(image.getJsonReader());
        localMetaStore.load(reader);
        reader.close();

        Assertions.assertNotNull(localMetaStore.getDb(SystemId.INFORMATION_SCHEMA_DB_ID));
        Assertions.assertNotNull(localMetaStore.getDb(InfoSchemaDb.DATABASE_NAME));
        Assertions.assertNotNull(localMetaStore.getDb(SystemId.SYS_DB_ID));
        Assertions.assertNotNull(localMetaStore.getDb(SysDb.DATABASE_NAME));
    }

    @Test
    public void testReplayAddSubPartition() throws DdlException {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "t1");
        PhysicalPartition p = table.getPartitions().stream().findFirst().get().getDefaultPhysicalPartition();
        MaterializedIndex index = new MaterializedIndex();
        TabletMeta tabletMeta = new TabletMeta(db.getId(), table.getId(), p.getId(),
                    index.getId(), table.getPartitionInfo().getDataProperty(p.getParentId()).getStorageMedium());
        index.addTablet(new LocalTablet(0), tabletMeta);
        PhysicalPartitionPersistInfoV2 info = new PhysicalPartitionPersistInfoV2(
                    db.getId(), table.getId(), p.getParentId(), new PhysicalPartition(123, p.getId(), index));

        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        localMetastore.replayAddSubPartition(info);
    }

    @Test
    public void testReplayTruncateTable() throws DdlException {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "t1");
        Partition p = table.getPartitions().stream().findFirst().get();
        TruncateTableInfo info = new TruncateTableInfo(db.getId(), table.getId(), Lists.newArrayList(p), false);

        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        localMetastore.replayTruncateTable(info);
    }

    @Test
    public void testModifyAutomaticBucketSize() throws DdlException {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "t1");

        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            Map<String, String> properties = Maps.newHashMap();
            LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
            localMetastore.modifyTableAutomaticBucketSize(db, table, properties);
            localMetastore.modifyTableAutomaticBucketSize(db, table, properties);
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }
    }

    @Test
    public void testCreateTableIfNotExists() throws Exception {
        // create table if not exists, if the table already exists, do nothing
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "t1");
        Assertions.assertTrue(table instanceof OlapTable);
        AtomicInteger invokeCount = new AtomicInteger(0);

        new MockUp<LocalMetastore>() {
            @Mock
            public void onCreate(Invocation invocation, Database db, Table table, String storageVolumeId,
                                 boolean isSetIfNotExists) throws DdlException {
                invokeCount.incrementAndGet();
                invocation.proceed(db, table, storageVolumeId, isSetIfNotExists);
            }
        };

        starRocksAssert = new StarRocksAssert(connectContext);
        // with IF NOT EXIST
        starRocksAssert.useDatabase("test").withTable(
                    "CREATE TABLE IF NOT EXISTS test.t1(k1 int, k2 int, k3 int)" +
                                " distributed by hash(k1) buckets 3 properties('replication_num' = '1');");

        // w/o IF NOT EXIST
        Assertions.assertThrows(AnalysisException.class, () ->
                    starRocksAssert.useDatabase("test").withTable(
                                "CREATE TABLE test.t1(k1 int, k2 int, k3 int)" +
                                            " distributed by hash(k1) buckets 3 properties('replication_num' = '1');"));

        // No invocation at all
        Assertions.assertEquals(0, invokeCount.get());
    }

    @Test
    public void testAlterTableProperties() throws Exception {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "t1");

        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_DATACACHE_PARTITION_DURATION, "abcd");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        try {
            localMetastore.alterTableProperties(db, table, properties);
        } catch (DdlException e) {
            Assertions.assertEquals("Cannot parse text to Duration", e.getMessage());
        }
    }

    @Test
    public void testRenameColumnException() throws Exception {
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();

        try {
            Table table = new HiveTable();
            localMetastore.renameColumn(null, table, null);
            Assertions.fail("should not happen");
        } catch (ErrorReportException e) {
            Assertions.assertEquals(e.getErrorCode(), ErrorCode.ERR_COLUMN_RENAME_ONLY_FOR_OLAP_TABLE);
        }

        Database db = localMetastore.getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "t1");
        try {
            localMetastore.renameColumn(new Database(1, "_statistics_"), table, null);
            Assertions.fail("should not happen");
        } catch (ErrorReportException e) {
            Assertions.assertEquals(e.getErrorCode(), ErrorCode.ERR_CANNOT_RENAME_COLUMN_IN_INTERNAL_DB);
        }

        try {
            OlapTable olapTable = new OlapTable();
            olapTable.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
            localMetastore.renameColumn(db, olapTable, null);
            Assertions.fail("should not happen");
        } catch (ErrorReportException e) {
            Assertions.assertEquals(e.getErrorCode(), ErrorCode.ERR_CANNOT_RENAME_COLUMN_OF_NOT_NORMAL_TABLE);
        }

        try {
            ColumnRenameClause columnRenameClause = new ColumnRenameClause("k4", "k5");
            localMetastore.renameColumn(db, table, columnRenameClause);
            Assertions.fail("should not happen");
        } catch (ErrorReportException e) {
            Assertions.assertEquals(e.getErrorCode(), ErrorCode.ERR_BAD_FIELD_ERROR);
        }

        try {
            ColumnRenameClause columnRenameClause = new ColumnRenameClause("k3", "k2");
            localMetastore.renameColumn(db, table, columnRenameClause);
            Assertions.fail("should not happen");
        } catch (ErrorReportException e) {
            Assertions.assertEquals(e.getErrorCode(), ErrorCode.ERR_DUP_FIELDNAME);
        }
    }

    @Test
    public void testCreateTableSerializeException() {
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        Database db = localMetastore.getDb("test");
        SerializeFailedTable table = new SerializeFailedTable(1000010L, "serialize_test");

        Assertions.assertThrows(DdlException.class, () -> localMetastore.onCreate(db, table, "", true));
        Assertions.assertNull(db.getTable(table.getId()));
        Assertions.assertNull(db.getTable(table.getName()));
    }

    @Test
    public void testCreateFailsWhenCatalogLockIsUnavailable() {
        LocalMetastore metastore = spy(connectContext.getGlobalStateMgr().getLocalMetastore());
        Database db = metastore.getDb("test");
        LockDepthProbeTable table = new LockDepthProbeTable(1001090L, "catalog_lock_probe", false);
        doReturn(false).when(metastore).tryLock(false);

        DdlException failure = Assertions.assertThrows(DdlException.class, () -> metastore.onCreate(db, table, "", true));
        Assertions.assertTrue(failure.getMessage().contains("Failed to acquire globalStateMgr lock"));
        Assertions.assertNull(db.getTable(table.getId()));
    }

    @Test
    public void testCreateFailsWhenDatabaseIsMissingFromCatalog() {
        LocalMetastore metastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        Database db = new Database(Long.MAX_VALUE, "missing_db_probe");
        LockDepthProbeTable table = new LockDepthProbeTable(1001091L, "missing_db_table_probe", false);

        DdlException failure = Assertions.assertThrows(DdlException.class, () -> metastore.onCreate(db, table, "", true));
        Assertions.assertTrue(failure.getMessage().contains("Database has been dropped"));
        Assertions.assertNull(db.getTable(table.getId()));
    }

    @Test
    public void testCreateFailsInSystemDatabase() {
        LocalMetastore metastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        Database db = metastore.getDb("information_schema");
        Assertions.assertNotNull(db);
        LockDepthProbeTable table = new LockDepthProbeTable(1001092L, "system_db_table_probe", false);

        DdlException failure = Assertions.assertThrows(DdlException.class, () -> metastore.onCreate(db, table, "", true));
        Assertions.assertTrue(failure.getMessage().contains("cannot create table in system database"));
        Assertions.assertNull(db.getTable(table.getId()));
    }

    @Test
    public void testDropDuringSuccessfulPostUnlockHookRemainsAuthoritative() throws Exception {
        LocalMetastore metastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        Database db = metastore.getDb("test");
        LockDepthProbeTable table = new LockDepthProbeTable(1001093L, "dropped_during_create_probe", false);
        table.setWhileUnlocked(database -> {
            Assertions.assertSame(table, database.getTable(table.getId()));
            try {
                database.dropTable(table.getName(), false, true);
            } catch (DdlException e) {
                throw new AssertionError(e);
            }
        });

        try {
            metastore.onCreate(db, table, "", true);
            Assertions.assertEquals(0, table.getDepthInOnCreateAfterUnlock());
            Assertions.assertNull(db.getTable(table.getId()));
            Assertions.assertNull(db.getTable(table.getName()));
        } finally {
            db.dropTable(table.getName(), true, true);
        }
    }

    /**
     * The two halves of the create contract, pinned on the property rather than on where the calls sit:
     * onCreate runs inside the database write lock because it has to be atomic with the journal record,
     * onCreateAfterUnlock runs with no FE metadata lock held at all because for a materialized view it
     * resolves every base table through the connector.
     */
    @Test
    public void testOnCreateAfterUnlockRunsWithoutAnyMetadataLock() throws Exception {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        LockDepthProbeTable table = new LockDepthProbeTable(1000011L, "lock_depth_probe", false);

        try {
            localMetastore.onCreate(db, table, "", true);

            Assertions.assertTrue(table.getDepthInOnCreate() > 0,
                    "onCreate must run under the database write lock, saw depth " + table.getDepthInOnCreate());
            Assertions.assertEquals(0, table.getDepthInOnCreateAfterUnlock(),
                    "onCreateAfterUnlock must not run with any FE metadata lock held");
            Assertions.assertSame(table, db.getTable(1000011L));
        } finally {
            db.dropTable("lock_depth_probe", true, true);
        }
    }

    /**
     * A failure after the creation has been journaled has to be rolled back. Without it the caller is told
     * the DDL failed while the table stays registered and durable -- and for a materialized view, without
     * the refresh task the create path would have added afterwards.
     */
    @Test
    public void testFailureAfterUnlockRollsBackTheJournaledCreate() {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        LockDepthProbeTable table = new LockDepthProbeTable(1000012L, "rollback_probe", true);

        Assertions.assertThrows(DdlException.class,
                () -> localMetastore.onCreate(db, table, "", true));

        Assertions.assertEquals(0, table.getDepthInOnCreateAfterUnlock(),
                "the failing hook must have run outside the lock");
        Assertions.assertNull(db.getTable(1000012L), "a failed create must not leave the table registered");
        Assertions.assertNull(db.getTable("rollback_probe"));
    }

    /**
     * IF NOT EXISTS returns before anything is journaled, so neither half of the new contract may run: not
     * the post-unlock hook, and not the rollback -- the table that is already there belongs to someone else.
     * The probe is built to fail if its hook is ever reached, so this cannot pass by accident.
     */
    @Test
    public void testExistingTableWithIfNotExistsIsLeftAlone() throws Exception {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        LockDepthProbeTable existing = new LockDepthProbeTable(1000013L, "exists_probe", false);
        localMetastore.onCreate(db, existing, "", true);

        try {
            LockDepthProbeTable second = new LockDepthProbeTable(1000014L, "exists_probe", true);
            localMetastore.onCreate(db, second, "", true);

            Assertions.assertEquals(-1, second.getDepthInOnCreateAfterUnlock(),
                    "nothing was journaled, so the post-unlock half must not run");
            Assertions.assertSame(existing, db.getTable("exists_probe"), "the existing table must be untouched");
            Assertions.assertNull(db.getTable(1000014L));
        } finally {
            db.dropTable("exists_probe", true, true);
        }
    }

    @Test
    public void testExistingTableWithoutIfNotExistsFails() throws Exception {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        LockDepthProbeTable existing = new LockDepthProbeTable(1000015L, "exists_probe_strict", false);
        localMetastore.onCreate(db, existing, "", true);

        try {
            LockDepthProbeTable second = new LockDepthProbeTable(1000016L, "exists_probe_strict", true);
            Assertions.assertThrows(DdlException.class,
                    () -> localMetastore.onCreate(db, second, "", false));

            Assertions.assertEquals(-1, second.getDepthInOnCreateAfterUnlock());
            Assertions.assertSame(existing, db.getTable("exists_probe_strict"));
        } finally {
            db.dropTable("exists_probe_strict", true, true);
        }
    }

    /**
     * The database can be dropped between the global-lock check and the database lock, which is the whole
     * reason the second check exists. Nothing is journaled at that point, so the failure is free.
     */
    @Test
    public void testCreateFailsWhenTheDatabaseWasDroppedUnderneath() {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        LockDepthProbeTable table = new LockDepthProbeTable(1000019L, "dropped_db_probe", true);

        db.setExist(false);
        try {
            Assertions.assertThrows(DdlException.class,
                    () -> localMetastore.onCreate(db, table, "", true));
            Assertions.assertEquals(-1, table.getDepthInOnCreateAfterUnlock(),
                    "nothing was journaled, so the post-unlock half must not run");
            Assertions.assertNull(db.getTable(1000019L));
        } finally {
            db.setExist(true);
        }
    }

    /**
     * The rollback identifies its table by id, not by name, because the lock was released in between -- so
     * when a concurrent drop got there first it must journal nothing rather than drop whatever now answers to
     * that name. Counted rather than inferred: exactly one drop record, the concurrent one.
     */
    @Test
    public void testRollbackSkipsATableThatIsAlreadyGone() {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();

        AtomicInteger dropRecords = new AtomicInteger();
        new MockUp<EditLog>() {
            @Mock
            public void logDropTable(Invocation invocation, DropInfo info, WALApplier walApplier) {
                dropRecords.incrementAndGet();
                invocation.proceed(info, walApplier);
            }
        };

        LockDepthProbeTable table = new LockDepthProbeTable(1000017L, "rollback_raced_probe", true);
        table.setWhileUnlocked(database -> {
            try {
                // A concurrent DROP completing inside the window the post-unlock hook opened.
                database.dropTable("rollback_raced_probe", true, true);
            } catch (DdlException e) {
                throw new RuntimeException(e);
            }
        });

        Assertions.assertThrows(DdlException.class,
                () -> localMetastore.onCreate(db, table, "", true));

        Assertions.assertNull(db.getTable(1000017L));
        Assertions.assertEquals(1, dropRecords.get(),
                "the rollback must not journal a second drop for a table that is already gone");
    }

    /**
     * The rollback is best effort: whatever it fails on, the exception the caller sees has to stay the one
     * that made the DDL fail, or the report names the cleanup instead of the cause.
     */
    @Test
    public void testRollbackFailureDoesNotReplaceTheOriginalError() {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();

        new MockUp<EditLog>() {
            @Mock
            public void logDropTable(DropInfo info, WALApplier walApplier) {
                throw new IllegalStateException("journal is unavailable");
            }
        };

        LockDepthProbeTable table = new LockDepthProbeTable(1000018L, "rollback_broken_probe", true);
        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> localMetastore.onCreate(db, table, "", true));
        Assertions.assertTrue(e.getMessage().contains("probe failure after the database lock was released"),
                "the cleanup's own failure must not replace the original: " + e.getMessage());

        // The rollback could not run, so take the table back out by hand rather than leaving it for the
        // next test in this JVM.
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            db.unRegisterTableUnlocked(table);
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }
    }

    @Test
    public void testTruncateInTheMiddleOfDatabaseDropped() throws Exception {
        String dbName = "db_to_be_dropped";
        starRocksAssert.withDatabase(dbName).useDatabase(dbName)
                .withTable("CREATE TABLE t1(k1 int, k2 int, k3 int) distributed by " +
                        "hash(k1) buckets 3 properties('replication_num' = '1');");

        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        Database db = localMetastore.getDb(dbName);
        long t1TableId = db.getTable("t1").getId();
        AtomicBoolean writeLockAcquired = new AtomicBoolean(false);

        long tabletsCountBefore = connectContext.getGlobalStateMgr().getTabletInvertedIndex().getTabletCount();
        new MockUp<Locker>() {
            @Mock
            public boolean lockTableAndCheckDbExist(Invocation invocation, Database database, long tableId,
                                                    LockType lockType)
                    throws DdlException, MetaNotFoundException {
                if (lockType == LockType.WRITE && database.getId() == db.getId() && t1TableId == tableId) {
                    // simulate that the database is dropped after locking the table
                    localMetastore.dropDb(connectContext, dbName, false);
                    long tabletCountInMiddle =
                            connectContext.getGlobalStateMgr().getTabletInvertedIndex().getTabletCount();
                    // The new partition is ready, but not committed yet, so 3 more tablets are created
                    Assertions.assertEquals(tabletsCountBefore + 3, tabletCountInMiddle,
                            "3 new tablets should be created for the new partition during truncate");
                    writeLockAcquired.set(true);
                    return false;
                } else {
                    return Boolean.TRUE.equals(invocation.proceed(database, tableId, lockType));
                }
            }
        };


        List<String> parts = Lists.newArrayList(dbName, "t1");
        TableRef tableRef = new TableRef(QualifiedName.of(parts), null, NodePosition.ZERO);
        TruncateTableStmt stmt = new TruncateTableStmt(tableRef);
        DdlException exception =
                Assertions.assertThrows(DdlException.class, () -> localMetastore.truncateTable(stmt, connectContext));
        Assertions.assertEquals("Unknown database 'db_to_be_dropped'", exception.getMessage());
        long tabletsCountAfter = connectContext.getGlobalStateMgr().getTabletInvertedIndex().getTabletCount();
        Assertions.assertEquals(tabletsCountBefore, tabletsCountAfter,
                "Tablets should not be changed when truncate fails");
        Assertions.assertTrue(writeLockAcquired.get(), "Write lock should be acquired during truncate");
    }

    @Test
    public void testTruncateTableEditLog() throws Exception {
        String catalogName = connectContext.getCurrentCatalog();
        String dbFullName = "test";
        String tableName = "edit_log_t1";
        starRocksAssert.useDatabase("test").withTable(
                        "CREATE TABLE test.edit_log_t1(k1 int, k2 int, k3 int)" +
                                " distributed by hash(k1) buckets 3 properties('replication_num' = '1');");
        // Include catalog name in QualifiedName, use dbFullName for database name
        QualifiedName qualifiedName = QualifiedName.of(List.of(catalogName, dbFullName, tableName));
        TableRef tableRef = new TableRef(qualifiedName, null, NodePosition.ZERO);
        TruncateTableStmt stmt = new TruncateTableStmt(tableRef, NodePosition.ZERO);
        // Analyze the statement (normally done before execution)
        TruncateTableAnalyzer.analyze(stmt, connectContext);

        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbFullName);
        OlapTable table = (OlapTable) database.getTable(tableName);
        OlapTable followerTable;
        // Under the read lock, as the planner copies a published table.
        try (AutoCloseableLock ignored = new AutoCloseableLock(database.getId(), table.getId(), LockType.READ)) {
            followerTable = AnalyzerUtils.getShadowCopyTable(table);
        }
        long oldPartitionId = table.getPartition(tableName).getId();

        // 3. Execute truncateTable
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        metastore.truncateTable(stmt, connectContext);

        // 4. Verify master state - partition is replaced with new one
        // For unpartitioned table, partition name should be the same as table name
        Partition newPartition = table.getPartition(tableName);
        Assertions.assertNotNull(newPartition);
        Assertions.assertNotEquals(oldPartitionId, newPartition.getId());

        // 5. Test follower replay
        TruncateTableInfo replayInfo = (TruncateTableInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_TRUNCATE_TABLE);

        Assertions.assertNotNull(replayInfo);
        Assertions.assertEquals(database.getId(), replayInfo.getDbId());
        Assertions.assertEquals(table.getId(), replayInfo.getTblId());
        Assertions.assertNotNull(replayInfo.getPartitions());
        Assertions.assertFalse(replayInfo.getPartitions().isEmpty());

        LocalMetastore followerLocalMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(),
                GlobalStateMgr.getCurrentState().getRecycleBin(),
                GlobalStateMgr.getCurrentState().getColocateTableIndex());
        Database followerDatabase = new Database(database.getId(), database.getFullName());
        followerLocalMetastore.replayCreateDb(followerDatabase);
        followerDatabase.registerTableUnlocked(followerTable);
        followerLocalMetastore.replayTruncateTable(replayInfo);
        Partition followerPartition = followerTable.getPartition(tableName);
        Assertions.assertNotNull(followerPartition);
        Assertions.assertNotEquals(oldPartitionId, followerPartition.getId());

        UtFrameUtils.tearDownForPersisTest();
    }

    @Test
    public void testTruncateTableEditLogException() throws Exception {
        String catalogName = connectContext.getCurrentCatalog();
        String dbFullName = "test";
        String tableName = "edit_log_t2";
        starRocksAssert.useDatabase(dbFullName).withTable(
                        "CREATE TABLE " + tableName + "(k1 int, k2 int, k3 int)" +
                                " distributed by hash(k1) buckets 3 properties('replication_num' = '1');");
        // Include catalog name in QualifiedName, use dbFullName for database name
        QualifiedName qualifiedName = QualifiedName.of(List.of(catalogName, dbFullName, tableName));
        TableRef tableRef = new TableRef(qualifiedName, null, NodePosition.ZERO);
        TruncateTableStmt stmt = new TruncateTableStmt(tableRef, NodePosition.ZERO);
        // Analyze the statement (normally done before execution)
        TruncateTableAnalyzer.analyze(stmt, connectContext);

        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbFullName);
        OlapTable table = (OlapTable) database.getTable(tableName);
        long oldPartitionId = table.getPartition(tableName).getId();

        // 3. Mock EditLog.logTruncateTable to throw exception
        EditLog spyEditLog = spy(new EditLog(null));
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logTruncateTable(any(TruncateTableInfo.class), any());
        GlobalStateMgr.getCurrentState().setEditLog(spyEditLog);

        // 4. Execute truncateTable and expect exception
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        RuntimeException exception = Assertions.assertThrows(RuntimeException.class, () -> {
            metastore.truncateTable(stmt, connectContext);
        });
        Assertions.assertTrue(exception.getMessage().contains("EditLog write failed"), exception::getMessage);

        // 5. Verify partition ID remains unchanged after exception
        // For unpartitioned table, partition name should be the same as table name
        Assertions.assertEquals(oldPartitionId, table.getPartition(tableName).getId());
    }

    @Test
    public void testAddPhysicalPartitionForNonPartitionedTable() throws Exception {
        // Create a non-partitioned table with random distribution
        starRocksAssert.useDatabase("test").withTable(
                "CREATE TABLE test.add_pp_random(k1 INT, k2 VARCHAR(50), v1 INT) " +
                        "ENGINE=olap DUPLICATE KEY(k1) DISTRIBUTED BY RANDOM BUCKETS 8 " +
                        "PROPERTIES ('replication_num' = '1')");

        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb("test");
        OlapTable table = (OlapTable) db.getTable("add_pp_random");
        Assertions.assertEquals(1, table.getPhysicalPartitions().size());

        // Record original mutableBucketNum to verify it is not modified
        long originalMutableBucketNum = table.getMutableBucketNum();

        // Add physical partition with custom bucket number
        metastore.addPhysicalPartition("test", "add_pp_random", null, 4);
        Assertions.assertEquals(2, table.getPhysicalPartitions().size());

        // Verify the new physical partition has the specified bucket number
        Partition partition = table.getPartitions().iterator().next();
        List<PhysicalPartition> subPartitions = new java.util.ArrayList<>(partition.getSubPartitions());
        // The newly added physical partition (not the default one) should have bucketNum = 4
        PhysicalPartition newPartition = subPartitions.stream()
                .filter(p -> p.getId() != partition.getDefaultPhysicalPartition().getId())
                .findFirst().orElseThrow();
        Assertions.assertEquals(4, newPartition.getBucketNum());

        // Verify the original table's mutableBucketNum is NOT modified (concurrency-safe)
        Assertions.assertEquals(originalMutableBucketNum, table.getMutableBucketNum());

        starRocksAssert.dropTable("test.add_pp_random");
    }

    @Test
    public void testAddPhysicalPartitionForPartitionedTable() throws Exception {
        // Create a partitioned table with random distribution
        starRocksAssert.useDatabase("test").withTable(
                "CREATE TABLE test.add_pp_part(k1 DATE, k2 INT, v1 VARCHAR(100)) " +
                        "ENGINE=olap DUPLICATE KEY(k1, k2) " +
                        "PARTITION BY RANGE (k1) (" +
                        "  PARTITION p20240101 VALUES LESS THAN ('2024-01-02')," +
                        "  PARTITION p20240102 VALUES LESS THAN ('2024-01-03')" +
                        ") DISTRIBUTED BY RANDOM BUCKETS 10 " +
                        "PROPERTIES ('replication_num' = '1')");

        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb("test");
        OlapTable table = (OlapTable) db.getTable("add_pp_part");
        Partition partition = table.getPartition("p20240101");
        Assertions.assertEquals(2, table.getPhysicalPartitions().size());
        Assertions.assertEquals(1, partition.getSubPartitions().size());

        long originalMutableBucketNum = table.getMutableBucketNum();

        // Add physical partition to a specific partition with default bucket
        metastore.addPhysicalPartition("test", "add_pp_part", "p20240101", 0);
        Assertions.assertEquals(3, table.getPhysicalPartitions().size());
        Assertions.assertEquals(2, partition.getSubPartitions().size());

        // Add physical partition with custom bucket number to another partition
        Partition partition2 = table.getPartition("p20240102");
        metastore.addPhysicalPartition("test", "add_pp_part", "p20240102", 6);
        Assertions.assertEquals(4, table.getPhysicalPartitions().size());
        Assertions.assertEquals(2, partition2.getSubPartitions().size());

        // Verify the new physical partition in p20240102 has the specified bucket number
        PhysicalPartition newPartition = partition2.getSubPartitions().stream()
                .filter(p -> p.getId() != partition2.getDefaultPhysicalPartition().getId())
                .findFirst().orElseThrow();
        Assertions.assertEquals(6, newPartition.getBucketNum());

        // Verify the original table's mutableBucketNum is NOT modified
        Assertions.assertEquals(originalMutableBucketNum, table.getMutableBucketNum());

        starRocksAssert.dropTable("test.add_pp_part");
    }

    @Test
    public void testAddPhysicalPartitionErrors() throws Exception {
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();

        // 1. Database not found
        Assertions.assertThrows(DdlException.class, () ->
                metastore.addPhysicalPartition("nonexistent_db", "t", null, 0));

        // 2. Table not found
        Assertions.assertThrows(DdlException.class, () ->
                metastore.addPhysicalPartition("test", "nonexistent_table", null, 0));

        // 3. Hash distribution table (t1 uses hash distribution)
        DdlException hashEx = Assertions.assertThrows(DdlException.class, () ->
                metastore.addPhysicalPartition("test", "t1", null, 0));
        Assertions.assertTrue(hashEx.getMessage().contains("random distribution"));

        // 4. Partitioned table without partition name & non-existent partition & negative bucket
        starRocksAssert.useDatabase("test").withTable(
                "CREATE TABLE test.add_pp_err(k1 DATE, k2 INT) ENGINE=olap DUPLICATE KEY(k1, k2) " +
                        "PARTITION BY RANGE (k1) (PARTITION p1 VALUES LESS THAN ('2024-01-02')) " +
                        "DISTRIBUTED BY RANDOM BUCKETS 8 PROPERTIES ('replication_num' = '1')");

        DdlException partEx = Assertions.assertThrows(DdlException.class, () ->
                metastore.addPhysicalPartition("test", "add_pp_err", null, 0));
        Assertions.assertTrue(partEx.getMessage().contains("Partition name must be specified"));

        DdlException notFoundEx = Assertions.assertThrows(DdlException.class, () ->
                metastore.addPhysicalPartition("test", "add_pp_err", "no_such_partition", 0));
        Assertions.assertTrue(notFoundEx.getMessage().contains("does not exist"));

        DdlException bucketEx = Assertions.assertThrows(DdlException.class, () ->
                metastore.addPhysicalPartition("test", "add_pp_err", "p1", -1));
        Assertions.assertTrue(bucketEx.getMessage().contains("non-negative"));

        starRocksAssert.dropTable("test.add_pp_err");
    }

    @Test
    public void testAddPhysicalPartitionBatch() throws Exception {
        // Create a non-partitioned table with random distribution
        starRocksAssert.useDatabase("test").withTable(
                "CREATE TABLE test.add_pp_batch(k1 INT, k2 VARCHAR(50), v1 INT) " +
                        "ENGINE=olap DUPLICATE KEY(k1) DISTRIBUTED BY RANDOM BUCKETS 8 " +
                        "PROPERTIES ('replication_num' = '1')");

        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb("test");
        OlapTable table = (OlapTable) db.getTable("add_pp_batch");
        Assertions.assertEquals(1, table.getPhysicalPartitions().size());

        long originalMutableBucketNum = table.getMutableBucketNum();
        Partition partition = table.getPartitions().iterator().next();

        // Batch-add 3 physical partitions, each with bucketNum = 4, in a single call
        metastore.addPhysicalPartition("test", "add_pp_batch", null, 4, 3);
        Assertions.assertEquals(4, table.getPhysicalPartitions().size());
        Assertions.assertEquals(4, partition.getSubPartitions().size());

        // The 3 newly added (non-default) physical partitions should each have bucketNum = 4
        int newPartitionCount = 0;
        for (PhysicalPartition p : partition.getSubPartitions()) {
            if (p.getId() != partition.getDefaultPhysicalPartition().getId()) {
                newPartitionCount++;
                Assertions.assertEquals(4, p.getBucketNum());
            }
        }
        Assertions.assertEquals(3, newPartitionCount);

        // The original table's mutableBucketNum must not be modified (concurrency-safe)
        Assertions.assertEquals(originalMutableBucketNum, table.getMutableBucketNum());

        starRocksAssert.dropTable("test.add_pp_batch");
    }

    @Test
    public void testAddPhysicalPartitionBatchCountOne() throws Exception {
        // The 5-arg overload with count = 1 must behave exactly like the 4-arg form
        starRocksAssert.useDatabase("test").withTable(
                "CREATE TABLE test.add_pp_one(k1 INT, v1 INT) " +
                        "ENGINE=olap DUPLICATE KEY(k1) DISTRIBUTED BY RANDOM BUCKETS 8 " +
                        "PROPERTIES ('replication_num' = '1')");

        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb("test");
        OlapTable table = (OlapTable) db.getTable("add_pp_one");
        Partition partition = table.getPartitions().iterator().next();

        metastore.addPhysicalPartition("test", "add_pp_one", null, 6, 1);
        Assertions.assertEquals(2, table.getPhysicalPartitions().size());

        PhysicalPartition newPartition = partition.getSubPartitions().stream()
                .filter(p -> p.getId() != partition.getDefaultPhysicalPartition().getId())
                .findFirst().orElseThrow();
        Assertions.assertEquals(6, newPartition.getBucketNum());

        starRocksAssert.dropTable("test.add_pp_one");
    }

    @Test
    public void testAddPhysicalPartitionBatchCountValidation() throws Exception {
        starRocksAssert.useDatabase("test").withTable(
                "CREATE TABLE test.add_pp_count(k1 INT, v1 INT) " +
                        "ENGINE=olap DUPLICATE KEY(k1) DISTRIBUTED BY RANDOM BUCKETS 4 " +
                        "PROPERTIES ('replication_num' = '1')");

        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();

        // count < 1 is rejected
        DdlException zeroEx = Assertions.assertThrows(DdlException.class, () ->
                metastore.addPhysicalPartition("test", "add_pp_count", null, 0, 0));
        Assertions.assertTrue(zeroEx.getMessage().contains("at least 1"));
        Assertions.assertThrows(DdlException.class, () ->
                metastore.addPhysicalPartition("test", "add_pp_count", null, 0, -1));

        // count > max_partitions_in_one_batch is rejected; the message names the config and value
        long originalLimit = Config.max_partitions_in_one_batch;
        try {
            Config.max_partitions_in_one_batch = 2;
            DdlException overEx = Assertions.assertThrows(DdlException.class, () ->
                    metastore.addPhysicalPartition("test", "add_pp_count", null, 0, 3));
            Assertions.assertTrue(overEx.getMessage().contains("max_partitions_in_one_batch"));
        } finally {
            Config.max_partitions_in_one_batch = originalLimit;
        }

        starRocksAssert.dropTable("test.add_pp_count");
    }

    @Test
    public void testAddPartitionsRejectedWhenBatchWouldExceedPerTableLimit() throws Exception {
        starRocksAssert.useDatabase("test").withTable(
                "CREATE TABLE test.add_partition_limit(dt DATE NOT NULL, v1 INT) " +
                        "ENGINE=olap DUPLICATE KEY(dt) " +
                        "PARTITION BY RANGE(dt) (PARTITION p20210101 VALUES [('2021-01-01'), ('2021-01-02'))) " +
                        "DISTRIBUTED BY HASH(dt) BUCKETS 3 PROPERTIES ('replication_num' = '1')");

        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable("test", "add_partition_limit");
        Assertions.assertEquals(1, table.getNumberOfPartitions());

        long originalLimit = Config.max_partition_number_per_table;
        try {
            // one existing partition, limit 2: a batch of 3 new partitions must be rejected up front
            Config.max_partition_number_per_table = 2;
            Exception e = Assertions.assertThrows(Exception.class, () -> starRocksAssert.alterTable(
                    "ALTER TABLE test.add_partition_limit ADD PARTITIONS "
                            + "START (\"2021-01-02\") END (\"2021-01-05\") EVERY (INTERVAL 1 DAY)"));
            Assertions.assertTrue(e.getMessage().contains("max_partition_number_per_table"),
                    "unexpected message: " + e.getMessage());
            Assertions.assertEquals(1, table.getNumberOfPartitions());

            // a batch that still fits is accepted
            starRocksAssert.alterTable("ALTER TABLE test.add_partition_limit ADD PARTITIONS "
                    + "START (\"2021-01-02\") END (\"2021-01-03\") EVERY (INTERVAL 1 DAY)");
            Assertions.assertEquals(2, table.getNumberOfPartitions());
        } finally {
            Config.max_partition_number_per_table = originalLimit;
        }

        starRocksAssert.dropTable("test.add_partition_limit");
    }

    @Test
    public void testAddTempPartitionsNotCountedAgainstPerTableLimit() throws Exception {
        // Temp partitions live outside idToPartition, so getNumberOfPartitions() never sees them. Counting a
        // temp batch against the limit would break INSERT OVERWRITE / partition merge on a table at the limit.
        starRocksAssert.useDatabase("test").withTable(
                "CREATE TABLE test.add_temp_partition_limit(dt DATE NOT NULL, v1 INT) " +
                        "ENGINE=olap DUPLICATE KEY(dt) " +
                        "PARTITION BY RANGE(dt) (PARTITION p20210101 VALUES [('2021-01-01'), ('2021-01-02'))) " +
                        "DISTRIBUTED BY HASH(dt) BUCKETS 3 PROPERTIES ('replication_num' = '1')");

        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable("test", "add_temp_partition_limit");

        long originalLimit = Config.max_partition_number_per_table;
        try {
            Config.max_partition_number_per_table = 1;
            starRocksAssert.alterTable("ALTER TABLE test.add_temp_partition_limit ADD TEMPORARY PARTITION tp20210101 "
                    + "VALUES [(\"2021-01-01\"), (\"2021-01-02\"))");
            Assertions.assertEquals(1, table.getNumberOfPartitions());
            Assertions.assertNotNull(table.getPartition("tp20210101", true));
        } finally {
            Config.max_partition_number_per_table = originalLimit;
        }

        starRocksAssert.dropTable("test.add_temp_partition_limit");
    }

    @Test
    public void testAddPartitionsRecheckesPerTableLimitUnderWriteLock() throws Exception {
        // The first partition num check runs under the READ lock, which is dropped while the tablets are
        // built. Another committer landing in that window makes the checked count stale, so the limit has to
        // be re-checked under the WRITE lock that actually commits the batch.
        starRocksAssert.useDatabase("test").withTable(
                "CREATE TABLE test.add_partition_race(dt DATE NOT NULL, v1 INT) " +
                        "ENGINE=olap DUPLICATE KEY(dt) " +
                        "PARTITION BY RANGE(dt) (PARTITION p20210101 VALUES [('2021-01-01'), ('2021-01-02'))) " +
                        "DISTRIBUTED BY HASH(dt) BUCKETS 3 PROPERTIES ('replication_num' = '1')");

        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable("test", "add_partition_race");

        AtomicBoolean injected = new AtomicBoolean(false);
        new MockUp<LocalMetastore>() {
            @Mock
            void buildPartitions(Invocation invocation, Database db, OlapTable olapTable,
                                 List<PhysicalPartition> partitions, ComputeResource computeResource)
                    throws Exception {
                // stand in for a concurrent committer that fills the table up while this batch holds no lock
                if (injected.compareAndSet(false, true)) {
                    starRocksAssert.alterTable("ALTER TABLE test.add_partition_race ADD PARTITION p20210102 "
                            + "VALUES [(\"2021-01-02\"), (\"2021-01-03\"))");
                }
                invocation.proceed(db, olapTable, partitions, computeResource);
            }
        };

        long originalLimit = Config.max_partition_number_per_table;
        try {
            Config.max_partition_number_per_table = 2;
            Exception e = Assertions.assertThrows(Exception.class, () -> starRocksAssert.alterTable(
                    "ALTER TABLE test.add_partition_race ADD PARTITION p20210103 "
                            + "VALUES [(\"2021-01-03\"), (\"2021-01-04\"))"));
            Assertions.assertTrue(e.getMessage().contains("max_partition_number_per_table"),
                    "unexpected message: " + e.getMessage());
            Assertions.assertTrue(injected.get(), "the concurrent committer never ran");
            Assertions.assertEquals(2, table.getNumberOfPartitions());
        } finally {
            Config.max_partition_number_per_table = originalLimit;
        }

        starRocksAssert.dropTable("test.add_partition_race");
    }

    @Test
    public void testAddPartitionAutoBucketUsesPartitionReplicationNum() throws Exception {
        // ADD PARTITION with DISTRIBUTED BY HASH (no BUCKETS) must size via the partition RF.
        // Poison getDefaultReplicationNum so a mistaken 1-arg inferDistribution would capture 7.
        starRocksAssert.useDatabase("test").withTable(
                "CREATE TABLE test.add_part_rf_bucket(dt DATE NOT NULL, k1 INT, v1 INT) " +
                        "ENGINE=olap DUPLICATE KEY(dt, k1) " +
                        "PARTITION BY RANGE(dt) (PARTITION p1 VALUES [('2024-01-01'), ('2024-01-02'))) " +
                        "DISTRIBUTED BY HASH(k1) BUCKETS 3 " +
                        "PROPERTIES ('replication_num' = '1')");

        AtomicInteger capturedRf = new AtomicInteger(-1);
        new MockUp<OlapTable>() {
            @Mock
            public short getDefaultReplicationNum() {
                return 7;
            }

            @Mock
            public void inferDistribution(Invocation invocation, DistributionInfo info, short replicationNum) {
                if (info.getBucketNum() == 0) {
                    capturedRf.set(replicationNum);
                }
                invocation.proceed(info, replicationNum);
            }
        };

        starRocksAssert.alterTable(
                "ALTER TABLE test.add_part_rf_bucket ADD PARTITION p2 " +
                        "VALUES [('2024-01-02'), ('2024-01-03')) DISTRIBUTED BY HASH(k1) " +
                        "PROPERTIES ('replication_num' = '1')");

        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable("test", "add_part_rf_bucket");
        Partition p2 = table.getPartition("p2");
        Assertions.assertNotNull(p2);
        Assertions.assertEquals((short) 1, table.getPartitionInfo().getReplicationNum(p2.getId()));
        Assertions.assertEquals(1, capturedRf.get(),
                "auto-bucket must use partition replication_num, not table default");
        Assertions.assertTrue(p2.getDistributionInfo().getBucketNum() > 0);

        starRocksAssert.dropTable("test.add_part_rf_bucket");
    }

    @Test
    public void testPartitionBuiltWithStaleDistributionColumnsIsNotAttached() throws Exception {
        // An optimize may give the table other distribution columns while a partition is built from a copy of it.
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", "t1");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        OlapTable copiedTable = localMetastore.getCopiedTable(db, table,
                Lists.newArrayList(table.getPartition("t1").getId()), Maps.newHashMap());
        copiedTable.setDefaultDistributionInfo(new HashDistributionInfo(3, List.of(copiedTable.getColumn("k2"))));
        Exception e = Assertions.assertThrows(Exception.class,
                () -> Deencapsulation.invoke(localMetastore, "checkIfMetaChange", table, copiedTable, "t1"));
        Assertions.assertTrue(e.getMessage().contains("meta has been changed"), e.getMessage());
    }

    @Test
    public void testAddPartitionFailedToSendTasksDropsItsTablets() throws Exception {
        // A create replica task that cannot be sent to a backend that is down fails with a RuntimeException. The
        // tablets of the new partition must leave the inverted index, or a decommission of that backend never ends.
        starRocksAssert.useDatabase("test").withTable(
                "CREATE TABLE test.add_part_send_failed(dt DATE NOT NULL, k1 INT, v1 INT) " +
                        "ENGINE=olap DUPLICATE KEY(dt, k1) " +
                        "PARTITION BY RANGE(dt) (PARTITION p1 VALUES [('2024-01-01'), ('2024-01-02'))) " +
                        "DISTRIBUTED BY HASH(k1) BUCKETS 3 " +
                        "PROPERTIES ('replication_num' = '1')");
        long tabletsBefore = GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getTabletCount();

        // The mock-up lasts until the end of the test.
        new MockUp<TabletTaskExecutor>() {
            @Mock
            public static void buildPartitionsSequentially(long dbId, OlapTable table, List<PhysicalPartition> partitions,
                                                           int numReplicas, int numBackends,
                                                           ComputeResource computeResource,
                                                           TabletTaskExecutor.CreateTabletOption option) {
                throw new RuntimeException("Send failed to node 10001: Connection refused");
            }

            @Mock
            public static void buildPartitionsConcurrently(long dbId, OlapTable table, List<PhysicalPartition> partitions,
                                                           int numReplicas, int numBackends,
                                                           ComputeResource computeResource,
                                                           TabletTaskExecutor.CreateTabletOption option) {
                throw new RuntimeException("Send failed to node 10001: Connection refused");
            }
        };
        Exception e = Assertions.assertThrows(Exception.class, () -> starRocksAssert.alterTable(
                "ALTER TABLE test.add_part_send_failed ADD PARTITION p2 VALUES [('2024-01-02'), ('2024-01-03'))"));
        Assertions.assertTrue(e.getMessage().contains("Connection refused"), e.getMessage());

        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable("test", "add_part_send_failed");
        Assertions.assertNull(table.getPartition("p2"));
        Assertions.assertEquals(tabletsBefore, GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getTabletCount());
        starRocksAssert.dropTable("test.add_part_send_failed");
    }

    @Test
    public void testAddPhysicalPartitionAutoBucketUsesPartitionReplicationNum() throws Exception {
        starRocksAssert.useDatabase("test").withTable(
                "CREATE TABLE test.add_pp_rf_bucket(k1 INT, v1 INT) " +
                        "ENGINE=olap DUPLICATE KEY(k1) DISTRIBUTED BY RANDOM BUCKETS 8 " +
                        "PROPERTIES ('replication_num' = '1')");

        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        OlapTable table = (OlapTable) metastore.getTable("test", "add_pp_rf_bucket");
        // Force the auto-bucket path: default dist has 0 buckets and bucketNum arg is 0.
        table.getDefaultDistributionInfo().setBucketNum(0);

        AtomicInteger capturedRf = new AtomicInteger(-1);
        new MockUp<OlapTable>() {
            @Mock
            public void inferDistribution(Invocation invocation, DistributionInfo info, short replicationNum) {
                if (info.getBucketNum() == 0) {
                    capturedRf.set(replicationNum);
                }
                invocation.proceed(info, replicationNum);
            }
        };

        metastore.addPhysicalPartition("test", "add_pp_rf_bucket", null, 0);
        Partition partition = table.getPartitions().iterator().next();
        PhysicalPartition newPp = partition.getSubPartitions().stream()
                .filter(p -> p.getId() != partition.getDefaultPhysicalPartition().getId())
                .findFirst().orElseThrow();
        Assertions.assertEquals(1, capturedRf.get());
        Assertions.assertTrue(newPp.getBucketNum() > 0);

        starRocksAssert.dropTable("test.add_pp_rf_bucket");
    }

    @Test
    public void testAddPartitionColocateEarlyInferThenCheckDistribution() throws Exception {
        // Colocate CREATE without BUCKETS pins group schema; ADD with DISTRIBUTED BY HASH
        // (no BUCKETS) must early-infer then pass checkColocation with the same bucket count.
        starRocksAssert.useDatabase("test").withTable(
                "CREATE TABLE test.colocate_auto_add(dt DATE NOT NULL, k1 INT, v1 INT) " +
                        "ENGINE=olap DUPLICATE KEY(dt, k1) " +
                        "PARTITION BY RANGE(dt) (PARTITION p1 VALUES [('2024-01-01'), ('2024-01-02'))) " +
                        "DISTRIBUTED BY HASH(k1) " +
                        "PROPERTIES ('replication_num' = '1', 'colocate_with' = 'cg_auto_add')");

        AtomicBoolean oneArgInferOnZeroBuckets = new AtomicBoolean(false);
        new MockUp<OlapTable>() {
            @Mock
            public void inferDistribution(Invocation invocation, DistributionInfo info) {
                if (info.getBucketNum() == 0) {
                    oneArgInferOnZeroBuckets.set(true);
                }
                invocation.proceed(info);
            }
        };

        starRocksAssert.alterTable(
                "ALTER TABLE test.colocate_auto_add ADD PARTITION p2 " +
                        "VALUES [('2024-01-02'), ('2024-01-03')) DISTRIBUTED BY HASH(k1)");

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable("test", "colocate_auto_add");
        Partition p2 = table.getPartition("p2");
        Assertions.assertNotNull(p2);
        Assertions.assertTrue(oneArgInferOnZeroBuckets.get(),
                "colocate ADD with auto buckets must call 1-arg inferDistribution before checkColocation");

        ColocateTableIndex index = GlobalStateMgr.getCurrentState().getColocateTableIndex();
        String fullGroupName = ColocateTableIndex.getFullGroupName(db.getId(), "cg_auto_add");
        ColocateGroupSchema groupSchema = index.getGroupSchema(fullGroupName);
        Assertions.assertNotNull(groupSchema);
        Assertions.assertTrue(groupSchema.getBucketsNum() > 0);
        Assertions.assertEquals(groupSchema.getBucketsNum(), p2.getDistributionInfo().getBucketNum());

        starRocksAssert.dropTable("test.colocate_auto_add");
    }

    @Test
    public void testReplayModifyPartitionVacuumState() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table =
                (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "t1");
        PhysicalPartition partition = table.getPartitions().stream().findFirst().get().getDefaultPhysicalPartition();
        partition.setMetadataSwitchVersion(40L);
        partition.setLastSuccVacuumVersion(10L);

        VacuumState state = new VacuumState();
        state.setMinRetainedVersion(50L);
        PartitionVacuumStateInfo info =
                new PartitionVacuumStateInfo(db.getId(), table.getId(), partition.getId(), state);

        // Round-trip through GSON exactly as the journal does (logJsonObject / EditLogDeserializer), so the
        // payload's fields and the nested VacuumState survive serialization.
        PartitionVacuumStateInfo replayed =
                GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(info), PartitionVacuumStateInfo.class);
        Assertions.assertEquals(db.getId(), replayed.getDbId());
        Assertions.assertEquals(table.getId(), replayed.getTableId());
        Assertions.assertEquals(partition.getId(), replayed.getPhysicalPartitionId());
        Assertions.assertEquals(50L, replayed.getVacuumState().getMinRetainedVersion());

        GlobalStateMgr.getCurrentState().getLocalMetastore().replayModifyPartitionVacuumState(replayed);

        // Replay installs the state, restores the image-excluded watermark from the retain floor (10 -> 50),
        // and clears a metadataSwitchVersion the floor has now reached (40 <= 50).
        Assertions.assertEquals(50L, partition.getVacuumState().getMinRetainedVersion());
        Assertions.assertEquals(50L, partition.getLastSuccVacuumVersion());
        Assertions.assertEquals(0L, partition.getMetadataSwitchVersion());
    }

    /**
     * When CREATE TABLE IF NOT EXISTS is called for a table that already exists, the implementation
     * should clean up the rejected candidate's tablets from TabletInvertedIndex and remove replicas
     * from BE. The cleanup for OlapTable happens outside the write lock to avoid blocking other
     * operations. This test verifies that:
     * 1. The existing table's tablets remain in the inverted index
     * 2. The rejected candidate's tablets are removed from the inverted index
     * 3. TabletTaskExecutor.deleteAllReplicas() is called for the rejected candidate
     * 4. The existing table remains intact
     */
    @Test
    public void testExistingTableWithIfNotExistsCleansUpOnRegisterConflict() throws Exception {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();

        // Reset and initialize the static flag for this test
        deleteAllReplicasCalledSecondTable = new AtomicBoolean(false);

        // Mock deleteAllReplicas to track calls per table
        new MockUp<TabletTaskExecutor>() {
            @Mock
            public static void deleteAllReplicas(OlapTable table) {
                // Only record calls to the second table (rejected candidate)
                if (table.getId() == secondTableIdForOlapExceptionTest) {
                    deleteAllReplicasCalledSecondTable.set(true);
                }
            }
        };

        // Create an existing OlapTable with tablets registered in TabletInvertedIndex
        // Use unique table IDs in 1001xxx range to avoid conflicts with other tests
        long existingTableId = 1001090L;
        long existingTabletId = 1001091L;
        long existingPartitionId = 1001092L;
        long existingIndexId = 1001093L;
        long existingReplicaId = 1001094L;
        long backendId = 1001025L;

        OlapTable existingTable = createOlapTableWithTabletAndInvertedIndex(existingTableId, "cleanup_probe",
                existingTabletId, existingPartitionId, existingIndexId, existingReplicaId, backendId);
        db.registerTableUnlocked(existingTable);

        try {
            // Create a second table with the same name (different ID) but with tablets
            long secondTableId = 1001100L;
            long secondTabletId = 1001101L;
            long secondPartitionId = 1001102L;
            long secondIndexId = 1001103L;
            long secondReplicaId = 1001104L;

            // Store the second table ID for use in static mock method
            secondTableIdForOlapExceptionTest = secondTableId;

            OlapTable secondTable = createOlapTableWithTabletAndInvertedIndex(secondTableId, "cleanup_probe",
                    secondTabletId, secondPartitionId, secondIndexId, secondReplicaId, backendId);

            // Call onCreate with IF NOT EXISTS - this should:
            // 1. Detect table exists (via isTableExist check)
            // 2. Set cleanupRejectedTable flag and return early
            // 3. In outer finally block (after lock release):
            //    - Call removeTableBinds(false) to clean storage volume bindings
            //    - Call removeTabletsFromInvertedIndex() to remove tablets from FE
            //    - Call TabletTaskExecutor.deleteAllReplicas() to send delete to BE
            localMetastore.onCreate(db, secondTable, "", true);

            // Verify the existing table is still intact
            Assertions.assertSame(existingTable, db.getTable("cleanup_probe"),
                    "the existing table must be untouched");
            Assertions.assertNull(db.getTable(secondTableId),
                    "the second table must not be registered");

            // Verify the second table's tablet was cleaned up (removed from inverted index)
            Assertions.assertNull(GlobalStateMgr.getCurrentState().getTabletInvertedIndex()
                            .getTabletMeta(secondTabletId),
                    "second table's tablet should be removed from inverted index");

            // Verify the existing table's tablet is still in the inverted index
            Assertions.assertNotNull(GlobalStateMgr.getCurrentState().getTabletInvertedIndex()
                            .getTabletMeta(existingTabletId),
                    "existing table's tablet should still be in inverted index");

            // Verify deleteAllReplicas was called for the rejected candidate (secondTable)
            Assertions.assertTrue(deleteAllReplicasCalledSecondTable.get(),
                    "deleteAllReplicas should be called for OlapTable cleanup on IF NOT EXISTS conflict");
        } finally {
            db.dropTable("cleanup_probe", true, true);
        }
    }

    private static OlapTable createOlapTableWithTabletAndInvertedIndex(long tableId, String tableName,
                                                           long tabletId, long partitionId, long indexId,
                                                           long replicaId, long backendId) {
        OlapTable olapTable = createOlapTableWithTablet(tableId, tableName, tabletId, partitionId, indexId,
                replicaId, backendId);
        // Add tablet to TabletInvertedIndex so cleanup can be verified
        TabletMeta tabletMeta = new TabletMeta(1L, tableId, partitionId, indexId, HDD);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex()
                .addTablet(tabletId, tabletMeta);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex()
                .addReplica(tabletId, new Replica(replicaId, backendId, 0, Replica.ReplicaState.NORMAL));
        return olapTable;
    }

    private static OlapTable createOlapTableWithTablet(long tableId, String tableName,
                                                       long tabletId, long partitionId, long indexId,
                                                       long replicaId, long backendId) {
        List<Column> columns = new ArrayList<>();
        Column col1 = new Column("v1", BIGINT);
        col1.setIsKey(true);
        columns.add(col1);
        columns.add(new Column("v2", BIGINT));

        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(partitionId, DataProperty.DEFAULT_DATA_PROPERTY);
        partitionInfo.setReplicationNum(partitionId, (short) 1);

        DistributionInfo distributionInfo = new HashDistributionInfo(3, List.of(col1));

        MaterializedIndex baseIndex = new MaterializedIndex(indexId, MaterializedIndex.IndexState.NORMAL);
        LocalTablet tablet = new LocalTablet(tabletId);
        TabletMeta tabletMeta = new TabletMeta(1L, tableId, partitionId, indexId, HDD);
        baseIndex.addTablet(tablet, tabletMeta);

        // Add replica to tablet
        Replica replica = new Replica(replicaId, backendId, 0, Replica.ReplicaState.NORMAL);
        replica.updateVersionInfo(2, 2, 2);
        tablet.addReplica(replica);

        // For unpartitioned table, partition name should be the same as table name
        Partition partition = new Partition(partitionId, partitionId, tableName, baseIndex, distributionInfo);

        OlapTable olapTable = new OlapTable(tableId, tableName, columns, KeysType.DUP_KEYS, partitionInfo, distributionInfo);
        olapTable.setIndexMeta(indexId, tableName, columns, 0, 0, (short) 1, COLUMN, KeysType.DUP_KEYS);
        olapTable.setBaseIndexMetaId(indexId);
        olapTable.addPartition(partition);
        olapTable.setTableProperty(new TableProperty(new HashMap<>()));
        return olapTable;
    }

    /**
     * Test that LakeTable cleanup exception is handled gracefully during IF NOT EXISTS conflict.
     * This test verifies the exception handling path at lines 2472-2473 in LocalMetastore.java.
     */
    @Test
    public void testExistingLakeTableWithIfNotExistsCleansUpOnRegisterConflictWithException() throws Exception {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();

        // Capture tablet count before adding new tablets to avoid pollution from other tests
        long tabletCountBefore = GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getTabletCount();

        // Create an existing LakeTable with tablets registered in TabletInvertedIndex
        // Use unique table IDs in 1001xxx range to avoid conflicts with other tests
        long existingTableId = 1001030L;
        long existingTabletId = 1001031L;
        long existingPartitionId = 1001032L;
        long existingIndexId = 1001033L;
        long existingReplicaId = 1001034L;
        long backendId = 1001025L;

        LakeTable existingTable = createLakeTableWithTabletAndInvertedIndex(existingTableId, "lake_cleanup_test",
                existingTabletId, existingPartitionId, existingIndexId, existingReplicaId, backendId);
        db.registerTableUnlocked(existingTable);

        try {
            // Create a second table with the same name (different ID) but with tablets
            long secondTableId = 1001040L;
            long secondTabletId = 1001041L;
            long secondPartitionId = 1001042L;
            long secondIndexId = 1001043L;
            long secondReplicaId = 1001044L;

            LakeTable secondTable = createLakeTableWithTabletAndInvertedIndex(secondTableId, "lake_cleanup_test",
                    secondTabletId, secondPartitionId, secondIndexId, secondReplicaId, backendId);

            // Store the second table ID for use in static mock method
            secondTableIdForLakeExceptionTest = secondTableId;

            // Mock LakeTableHelper.deleteTableFromRecycleBin to throw an exception for the second table
            // This tests the exception handling path at lines 2472-2473 in LocalMetastore.java
            new MockUp<LakeTableHelper>() {
                @Mock
                static boolean deleteTableFromRecycleBin(long dbId, OlapTable table, boolean replay) {
                    // Only throw for the second (rejected) table
                    if (table.getId() == secondTableIdForLakeExceptionTest) {
                        throw new RuntimeException("Simulated cleanup failure");
                    }
                    return true;
                }
            };

            // Call onCreate with IF NOT EXISTS - this should:
            // 1. Detect table exists (via isTableExist check)
            // 2. Set cleanupRejectedTable flag and return early
            // 3. In outer finally block (after lock release):
            //    - Call deleteFromRecycleBin() which throws exception (handled gracefully)
            localMetastore.onCreate(db, secondTable, "", true);

            // Verify tablet count is unchanged - in exception case, tablet remains in inverted index
            long tabletCountAfter = GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getTabletCount();
            // Tablet count should be 2 more than before (existing + second) because exception
            // occurred before cleanup
            Assertions.assertEquals(tabletCountBefore + 2, tabletCountAfter,
                    "tablet count should be " + (tabletCountBefore + 2) + " (tabletCountBefore + existing + second) " +
                            "after exception during LakeTable cleanup");

            // Verify the existing table is still intact
            Assertions.assertSame(existingTable, db.getTable("lake_cleanup_test"),
                    "the existing table must be untouched");
            Assertions.assertNull(db.getTable(secondTableId),
                    "the second table must not be registered");

            // Verify the second table's tablet remains in inverted index (cleanup failed due to exception)
            Assertions.assertNotNull(GlobalStateMgr.getCurrentState().getTabletInvertedIndex()
                            .getTabletMeta(secondTabletId),
                    "second table's tablet should remain in inverted index after exception");

            // Verify the existing table's tablet is still in the inverted index
            Assertions.assertNotNull(GlobalStateMgr.getCurrentState().getTabletInvertedIndex()
                            .getTabletMeta(existingTabletId),
                    "existing table's tablet should still be in inverted index");
        } finally {
            db.dropTable("lake_cleanup_test", true, true);
        }
    }

    /**
     * Test that LakeTable cleanup succeeds during IF NOT EXISTS conflict.
     * This test verifies that LakeTable tablets are properly cleaned up when a table
     * already exists and CREATE TABLE IF NOT EXISTS is used.
     */
    @Test
    public void testExistingLakeTableWithIfNotExistsCleansUpOnRegisterConflict() throws Exception {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();

        // Create an existing LakeTable with tablets registered in TabletInvertedIndex
        // Use unique tablet IDs to avoid conflicts with other tests
        long existingTableId = 1001050L;
        long existingTabletId = 1001051L;
        long existingPartitionId = 1001052L;
        long existingIndexId = 1001053L;
        long existingReplicaId = 1001054L;
        long backendId = 1001025L;

        LakeTable existingTable = createLakeTableWithTabletAndInvertedIndex(existingTableId, "lake_cleanup_test",
                existingTabletId, existingPartitionId, existingIndexId, existingReplicaId, backendId);
        db.registerTableUnlocked(existingTable);

        try {
            // Create a second table with the same name (different ID) but with tablets
            long secondTableId = 1001060L;
            long secondTabletId = 1001061L;
            long secondPartitionId = 1001062L;
            long secondIndexId = 1001063L;
            long secondReplicaId = 1001064L;

            LakeTable secondTable = createLakeTableWithTabletAndInvertedIndex(secondTableId, "lake_cleanup_test",
                    secondTabletId, secondPartitionId, secondIndexId, secondReplicaId, backendId);

            // The shared-nothing test cluster has no StarOS agent.
            StarOSAgent starOSAgent = mock(StarOSAgent.class);
            when(starOSAgent.getShardInfo(anyLong(), anyLong()))
                    .thenThrow(new StarClientException(StatusCode.NOT_EXIST, "Shard not found"));
            new MockUp<GlobalStateMgr>() {
                @Mock
                public StarOSAgent getStarOSAgent() {
                    return starOSAgent;
                }
            };

            // Call onCreate with IF NOT EXISTS - this should:
            // 1. Detect table exists (via isTableExist check)
            // 2. Set cleanupRejectedTable flag and return early
            // 3. In outer finally block (after lock release):
            //    - Call deleteFromRecycleBin() which cleans up the table
            localMetastore.onCreate(db, secondTable, "", true);

            // Verify the existing table is still intact
            Assertions.assertSame(existingTable, db.getTable("lake_cleanup_test"),
                    "the existing table must be untouched");
            Assertions.assertNull(db.getTable(secondTableId),
                    "the second table must not be registered");

            // Verify the second table's tablet was cleaned up (removed from inverted index)
            Assertions.assertNull(GlobalStateMgr.getCurrentState().getTabletInvertedIndex()
                            .getTabletMeta(secondTabletId),
                    "second table's tablet should be removed from inverted index");

            // Verify the existing table's tablet is still in the inverted index
            Assertions.assertNotNull(GlobalStateMgr.getCurrentState().getTabletInvertedIndex()
                            .getTabletMeta(existingTabletId),
                    "existing table's tablet should still be in inverted index");
        } finally {
            db.dropTable("lake_cleanup_test", true, true);
        }
    }

    /**
     * Test that OlapTable cleanup exception is handled gracefully during IF NOT EXISTS conflict.
     * This test verifies the exception handling path at lines 2489-2490 in LocalMetastore.java.
     */
    @Test
    public void testExistingOlapTableWithIfNotExistsCleansUpOnRegisterConflictWithException() throws Exception {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();

        // Create an existing OlapTable with tablets registered in TabletInvertedIndex
        // Use unique tablet IDs to avoid conflicts with other tests
        long existingTableId = 1001070L;
        long existingTabletId = 1001071L;
        long existingPartitionId = 1001072L;
        long existingIndexId = 1001073L;
        long existingReplicaId = 1001074L;
        long backendId = 1001025L;

        OlapTable existingTable = createOlapTableWithTabletAndInvertedIndex(existingTableId, "olap_exception_test",
                existingTabletId, existingPartitionId, existingIndexId, existingReplicaId, backendId);
        db.registerTableUnlocked(existingTable);

        try {
            // Create a second table with the same name (different ID) but with tablets
            long secondTableId = 1001080L;
            long secondTabletId = 1001081L;
            long secondPartitionId = 1001082L;
            long secondIndexId = 1001083L;
            long secondReplicaId = 1001084L;

            OlapTable secondTable = createOlapTableWithTabletAndInvertedIndex(secondTableId, "olap_exception_test",
                    secondTabletId, secondPartitionId, secondIndexId, secondReplicaId, backendId);

            // Store the second table ID for use in static mock method
            secondTableIdForOlapExceptionTest = secondTableId;

            // Mock deleteAllReplicas to throw an exception
            new MockUp<TabletTaskExecutor>() {
                @Mock
                public static void deleteAllReplicas(OlapTable table) {
                    if (table.getId() == secondTableIdForOlapExceptionTest) {
                        throw new RuntimeException("Simulated cleanup failure");
                    }
                }
            };

            // Call onCreate with IF NOT EXISTS - this should:
            // 1. Detect table exists (via isTableExist check)
            // 2. Set cleanupRejectedTable flag and return early
            // 3. In outer finally block (after lock release):
            //    - Call removeTableBinds(false)
            //    - Call removeTabletsFromInvertedIndex()
            //    - Call TabletTaskExecutor.deleteAllReplicas() which throws (handled gracefully)
            localMetastore.onCreate(db, secondTable, "", true);

            // Verify the existing table is still intact
            Assertions.assertSame(existingTable, db.getTable("olap_exception_test"),
                    "the existing table must be untouched");
            Assertions.assertNull(db.getTable(secondTableId),
                    "the second table must not be registered");

            // Verify the second table's tablet was cleaned up (removed from inverted index)
            // removeTableBinds() and removeTabletsFromInvertedIndex() succeeded before deleteAllReplicas() threw
            Assertions.assertNull(GlobalStateMgr.getCurrentState().getTabletInvertedIndex()
                            .getTabletMeta(secondTabletId),
                    "second table's tablet should be removed from inverted index before exception");

            // Verify the existing table's tablet is still in the inverted index
            Assertions.assertNotNull(GlobalStateMgr.getCurrentState().getTabletInvertedIndex()
                            .getTabletMeta(existingTabletId),
                    "existing table's tablet should still be in inverted index");
        } finally {
            db.dropTable("olap_exception_test", true, true);
        }
    }

    private static LakeTable createLakeTableWithTabletAndInvertedIndex(long tableId, String tableName,
                                                           long tabletId, long partitionId, long indexId,
                                                           long replicaId, long backendId) {
        // Create a proper LakeTable with partitions so removeTabletsFromInvertedIndex() works correctly
        // The table must have partitions for tablet cleanup to be properly verified
        LakeTable lakeTable = createLakeTableWithTablet(tableId, tableName, tabletId, partitionId, indexId);
        // Add tablet to TabletInvertedIndex so cleanup can be verified
        TabletMeta tabletMeta = new TabletMeta(1L, tableId, partitionId, indexId, HDD);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex()
                .addTablet(tabletId, tabletMeta);
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex()
                .addReplica(tabletId, new Replica(replicaId, backendId, 0, Replica.ReplicaState.NORMAL));
        return lakeTable;
    }

    private static LakeTable createLakeTableWithTablet(long tableId, String tableName,
                                                           long tabletId, long partitionId, long indexId) {
        List<Column> columns = new ArrayList<>();
        Column col1 = new Column("v1", BIGINT);
        col1.setIsKey(true);
        columns.add(col1);
        columns.add(new Column("v2", BIGINT));

        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(partitionId, DataProperty.DEFAULT_DATA_PROPERTY);
        partitionInfo.setReplicationNum(partitionId, (short) 1);

        DistributionInfo distributionInfo = new HashDistributionInfo(3, List.of(col1));

        LakeTable lakeTable = new LakeTable(tableId, tableName, columns, KeysType.DUP_KEYS, partitionInfo, distributionInfo);
        lakeTable.setIndexMeta(indexId, tableName, columns, 0, 0, (short) 1, COLUMN, KeysType.DUP_KEYS);
        lakeTable.setBaseIndexMetaId(indexId);
        lakeTable.setTableProperty(new TableProperty(new HashMap<>()));

        // Add tablet to the table's partition structure
        // Use LakeTablet instead of LocalTablet for LakeTable tests
        MaterializedIndex baseIndex = new MaterializedIndex(indexId, MaterializedIndex.IndexState.NORMAL);
        LakeTablet tablet = new LakeTablet(tabletId);
        TabletMeta tabletMeta = new TabletMeta(1L, tableId, partitionId, indexId, HDD);
        baseIndex.addTablet(tablet, tabletMeta);

        // Note: Replica is added to TabletInvertedIndex by createLakeTableWithTabletAndInvertedIndex(),
        // not here. LakeTablet has no addReplica() method.

        // For unpartitioned table, partition name should be the same as table name
        Partition partition = new Partition(partitionId, partitionId, tableName, baseIndex, distributionInfo);
        lakeTable.addPartition(partition);

        return lakeTable;
    }

    /**
     * Test that HiveTable (external table) IF NOT EXISTS path has no cleanup needed.
     * This test verifies the else branch at lines 2461-2492 in LocalMetastore.java where
     * HiveTable falls through without any cleanup since it's not a Cloud Native table
     * and not an OlapTable.
     */
    @Test
    public void testExistingHiveTableWithIfNotExistsNoCleanupNeeded() throws Exception {
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();

        // Create an existing HiveTable (external table)
        long existingTableId = 1000060L;

        HiveTable existingTable = createHiveTable(existingTableId, "hive_cleanup_test");
        db.registerTableUnlocked(existingTable);

        long tabletCountBefore = GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getTabletCount();

        try {
            // Create a second table with the same name (different ID)
            long secondTableId = 1000070L;
            HiveTable secondTable = createHiveTable(secondTableId, "hive_cleanup_test");

            // Call onCreate with IF NOT EXISTS
            // For HiveTable:
            // - isCloudNativeTableOrMaterializedView() returns false
            // - instanceof OlapTable returns false
            // So cleanup code is skipped (correct behavior for external tables)
            localMetastore.onCreate(db, secondTable, "", true);

            // Verify the existing table is still intact
            Assertions.assertSame(existingTable, db.getTable("hive_cleanup_test"),
                    "the existing table must be untouched");
            Assertions.assertNull(db.getTable(secondTableId),
                    "the second table must not be registered");

            // Verify no tablets were created/cleaned up (HiveTable doesn't manage tablets locally)
            long tabletCountAfter = GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getTabletCount();
            Assertions.assertEquals(tabletCountBefore, tabletCountAfter,
                    "tablet count should be unchanged for HiveTable");
        } finally {
            db.dropTable("hive_cleanup_test", true, true);
        }
    }

    private static HiveTable createHiveTable(long tableId, String tableName) {
        List<Column> columns = new ArrayList<>();
        Column col1 = new Column("v1", BIGINT);
        col1.setIsKey(true);
        columns.add(col1);
        columns.add(new Column("v2", BIGINT));

        List<String> dataColumnNames = new ArrayList<>();
        dataColumnNames.add("v1");
        dataColumnNames.add("v2");

        // HiveTable uses the full constructor with all required parameters
        // For external tables, use HiveTableType.EXTERNAL_TABLE
        return new HiveTable(
                tableId, tableName, columns, "test_resource", "test_catalog",
                "hive_db", "hive_table", "hdfs://path", "comment", System.currentTimeMillis(),
                new ArrayList<>(), dataColumnNames, new HashMap<>(), new HashMap<>(),
                HiveStorageFormat.PARQUET, HiveTable.HiveTableType.EXTERNAL_TABLE);
    }
}
