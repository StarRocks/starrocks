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
import com.starrocks.analysis.TableName;
import com.starrocks.analysis.TableRef;
import com.starrocks.catalog.CatalogRecycleBin;
import com.starrocks.catalog.ColocateTableIndex;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.KeysType;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RandomDistributionInfo;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableProperty;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.catalog.Type;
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
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.persist.CreateTableInfo;
import com.starrocks.persist.DropInfo;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.PhysicalPartitionPersistInfoV2;
import com.starrocks.persist.TruncateTableInfo;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.ColumnRenameClause;
import com.starrocks.sql.ast.TruncateTableStmt;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public class LocalMetaStoreTest {
    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        Config.alter_scheduler_interval_millisecond = 1000;
        FeConstants.runningUnitTest = true;

        UtFrameUtils.createMinStarRocksCluster(true, RunMode.SHARED_NOTHING);

        // create connect context
        connectContext = UtFrameUtils.createDefaultCtx();
        connectContext.setQueryId(UUIDUtil.genUUID());
        starRocksAssert = new StarRocksAssert(connectContext);

        starRocksAssert.withDatabase("test").useDatabase("test")
                    .withTable(
                                "CREATE TABLE test.t1(k1 int, k2 int, k3 int)" +
                                            " distributed by hash(k1) buckets 3 properties('replication_num' = '1');");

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
                    partitionInfo.getReplicationNum(sourcePartition.getId()),
                    partitionInfo.getIsInMemory(sourcePartition.getId()));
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
        int schemaHash = table.getSchemaHashByIndexId(p.getBaseIndex().getId());
        MaterializedIndex index = new MaterializedIndex();
        TabletMeta tabletMeta = new TabletMeta(db.getId(), table.getId(), p.getId(),
                    index.getId(), table.getPartitionInfo().getDataProperty(p.getParentId()).getStorageMedium());
        index.addTablet(new LocalTablet(0), tabletMeta);
        PhysicalPartitionPersistInfoV2 info = new PhysicalPartitionPersistInfoV2(
                    db.getId(), table.getId(), p.getParentId(), new PhysicalPartition(123, "", p.getId(), index));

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
            table.setTableProperty(null);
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
        } catch (RuntimeException e) {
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
        final long tableId = 1000010L;
        final String tableName = "test";
        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        LocalMetastore localMetastore = connectContext.getGlobalStateMgr().getLocalMetastore();
        SerializeFailedTable table = new SerializeFailedTable(1000010L, "serialize_test");

        Assertions.assertThrows(DdlException.class, () -> localMetastore.onCreate(db, table, "", true));

        Assertions.assertNull(db.getTable(tableId));
        Assertions.assertNull(db.getTable(tableName));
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
            public void logDropTable(Invocation invocation, DropInfo info) {
                dropRecords.incrementAndGet();
                invocation.proceed(info);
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
            public void logDropTable(DropInfo info) {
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


        TableRef tableRef = new TableRef(new TableName(dbName, "t1"), null);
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

    // onReload reaches external systems for an MV with external base tables (twice per base table, and
    // recursively through a hierarchical MV's whole dependency chain), so it must not run under the
    // database's write lock: on a replaying follower the connector caches are cold, so those are real remote
    // calls and every query against that database used to wait for them.
    @Test
    public void testReplayCreateTableRunsOnReloadOutsideDbLock() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        AtomicReference<Boolean> lockHeldDuringReload = new AtomicReference<>();
        new MockUp<OlapTable>() {
            @Mock
            public void onReload() {
                lockHeldDuringReload.set(isDatabaseLockedByThisThread(db.getId()));
            }
        };

        String tableName = "test_replay_create_table_onreload_lock";
        LocalMetastore followerMetastore = newFollowerMetastore(db);
        followerMetastore.replayCreateTable(new CreateTableInfo(db.getFullName(), newReplayTable(tableName), null));

        Assertions.assertEquals(Boolean.FALSE, lockHeldDuringReload.get(),
                "onReload must run after the database write lock is released");
        Assertions.assertNotNull(followerMetastore.getDb(db.getFullName()).getTable(tableName));
    }

    // Pins the ordering the lock-scope reasoning rests on: the table is registered inside the lock and
    // reloaded only after it is released, so the worst a concurrent reader can observe is a just-registered
    // table whose derived state is not rebuilt yet -- never a table that is missing after the entry replayed.
    @Test
    public void testReplayCreateTableRegistersTableBeforeReloadingIt() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        String tableName = "test_replay_create_table_register_order";
        LocalMetastore followerMetastore = newFollowerMetastore(db);

        AtomicReference<Boolean> visibleDuringReload = new AtomicReference<>();
        new MockUp<OlapTable>() {
            @Mock
            public void onReload() {
                visibleDuringReload.set(followerMetastore.getDb(db.getFullName()).getTable(tableName) != null);
            }
        };

        followerMetastore.replayCreateTable(new CreateTableInfo(db.getFullName(), newReplayTable(tableName), null));

        Assertions.assertEquals(Boolean.TRUE, visibleDuringReload.get(),
                "the table must already be registered by the time onReload runs");
    }

    // Moving onReload out of the lock must not turn a reload failure into a leaked database write lock, and
    // the failure must still propagate so that replay aborts instead of silently skipping the journal entry.
    @Test
    public void testReplayCreateTableRethrowsReloadFailureWithoutLeakingDbLock() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        // Positive control for isDatabaseLockedByThisThread: without it the "lock is not held" assertions here and in
        // testReplayCreateTableRunsOnReloadOutsideDbLock would also pass if the helper never detected a lock.
        Locker probe = new Locker();
        probe.lockDatabase(db.getId(), LockType.WRITE);
        try {
            Assertions.assertTrue(isDatabaseLockedByThisThread(db.getId()));
        } finally {
            probe.unLockDatabase(db.getId(), LockType.WRITE);
        }
        Assertions.assertFalse(isDatabaseLockedByThisThread(db.getId()), () -> "owners: " + databaseLockOwners(db.getId()));

        new MockUp<OlapTable>() {
            @Mock
            public void onReload() {
                throw new IllegalStateException("mocked reload failure");
            }
        };

        String tableName = "test_replay_create_table_reload_failure";
        LocalMetastore followerMetastore = newFollowerMetastore(db);
        IllegalStateException e = Assertions.assertThrows(IllegalStateException.class,
                () -> followerMetastore.replayCreateTable(
                        new CreateTableInfo(db.getFullName(), newReplayTable(tableName), null)));
        Assertions.assertEquals("mocked reload failure", e.getMessage());
        Assertions.assertFalse(isDatabaseLockedByThisThread(db.getId()),
                () -> "the database write lock must be released even when onReload fails; owners: "
                        + databaseLockOwners(db.getId()));
    }

    private static LocalMetastore newFollowerMetastore(Database db) {
        LocalMetastore followerMetastore = new LocalMetastore(
                GlobalStateMgr.getCurrentState(), new CatalogRecycleBin(), new ColocateTableIndex());
        followerMetastore.unprotectCreateDb(new Database(db.getId(), db.getFullName()));
        return followerMetastore;
    }

    // No partitions, so replaying it touches neither the tablet inverted index nor the leader's tables.
    private static OlapTable newReplayTable(String tableName) {
        OlapTable table = new OlapTable(GlobalStateMgr.getCurrentState().getNextId(), tableName,
                Lists.newArrayList(new Column("k1", Type.INT)), KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new RandomDistributionInfo(1));
        table.setTableProperty(new TableProperty(new HashMap<>()));
        return table;
    }

    // Whether this thread holds a lock of the database. The replay under test runs on this thread, so a lock it leaked is held by
    // it; the lock manager also lists the locks of the background daemons of the cluster (createMinStarRocksCluster), which take
    // the database lock on their own schedule, so "any owner" made these assertions fail whenever one of them held it.
    private static boolean isDatabaseLockedByThisThread(long dbId) {
        long thisThread = Thread.currentThread().getId();
        return GlobalStateMgr.getCurrentState().getLockManager().dumpLockManager().stream()
                .filter(lockInfo -> lockInfo.getRid() == dbId)
                .flatMap(lockInfo -> lockInfo.getOwners().stream())
                .anyMatch(holder -> holder.getLocker().getThreadId() == thisThread);
    }

    // The holders of the locks of the database, for the message of a failed assertion
    private static String databaseLockOwners(long dbId) {
        return GlobalStateMgr.getCurrentState().getLockManager().dumpLockManager().stream()
                .filter(lockInfo -> lockInfo.getRid() == dbId)
                .flatMap(lockInfo -> lockInfo.getOwners().stream())
                .map(holder -> holder.getLocker().getThreadName() + "(" + holder.getLockType() + ")")
                .collect(Collectors.joining(", ", "[", "]"));
    }
}
