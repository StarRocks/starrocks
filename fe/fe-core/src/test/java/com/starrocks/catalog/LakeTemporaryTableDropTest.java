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

package com.starrocks.catalog;

import com.starrocks.ha.FrontendNodeType;
import com.starrocks.persist.DropInfo;
import com.starrocks.persist.MultiEraseTableInfo;
import com.starrocks.persist.OperationType;
import com.starrocks.proto.DropTableRequest;
import com.starrocks.proto.DropTableResponse;
import com.starrocks.proto.StatusPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.rpc.BrpcProxy;
import com.starrocks.rpc.LakeService;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Dropping a temporary table of a shared-data cluster, forced or not, on the leader or by replaying the drop on a
 * follower or a checkpoint, must leave nothing behind once the leader's recycle bin has erased it: no recycle bin
 * entry (which a checkpoint would write into every image), no tablet in the TabletInvertedIndex and no storage
 * volume binding. On its way through the recycle bin it must leave a dropped table of the same name recoverable, and
 * a delete that fails on the leader must still take it out of its session and into the recycle bin.
 */
public class LakeTemporaryTableDropTest {
    private static final String DB_NAME = "lake_temporary_table_drop";

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        GlobalStateMgr.getCurrentState().getWarehouseMgr().initDefaultWarehouse();
        // The tests run the recycle bin's erase themselves.
        GlobalStateMgr.getCurrentState().getRecycleBin().setStop();
        new StarRocksAssert(UtFrameUtils.createDefaultCtx()).withDatabase(DB_NAME);
    }

    @BeforeEach
    public void setUp() {
        GlobalStateMgr.getCurrentState().getRecycleBin().clear();
        UtFrameUtils.setUpForPersistTest();
    }

    @AfterEach
    public void tearDown() {
        UtFrameUtils.tearDownForPersisTest();
    }

    @Test
    public void testLeaderDropsTemporaryTableWhenSessionEnds(@Mocked LakeService lakeService) throws Exception {
        // A new session, as each connection has its own.
        StarRocksAssert session = new StarRocksAssert(UtFrameUtils.createDefaultCtx()).useDatabase(DB_NAME);
        OlapTable table = createTemporaryTable(session, "tmp_session_end");

        // What the leader runs for a session that is gone: a force drop of each of its temporary tables.
        GlobalStateMgr.getCurrentState().getMetadataMgr().cleanTemporaryTables(session.getCtx().getSessionId());

        checkLeaderDeletesTable(lakeService, table, true);
    }

    @Test
    public void testLeaderDropsTemporaryTableWithoutForce(@Mocked LakeService lakeService) throws Exception {
        StarRocksAssert session = new StarRocksAssert(UtFrameUtils.createDefaultCtx()).useDatabase(DB_NAME);
        OlapTable table = createTemporaryTable(session, "tmp_drop");

        session.dropTemporaryTable("tmp_drop", false);

        checkLeaderDeletesTable(lakeService, table, false);
    }

    @Test
    public void testReplayForceDropTemporaryTable() throws Exception {
        checkReplayDeletesTable("tmp_replay_force", true);
    }

    @Test
    public void testReplayDropTemporaryTableWithoutForce() throws Exception {
        checkReplayDeletesTable("tmp_replay", false);
    }

    @Test
    public void testLeaderDropLeavesDroppedTableOfSameNameRecoverable() throws Exception {
        StarRocksAssert session = new StarRocksAssert(UtFrameUtils.createDefaultCtx()).useDatabase(DB_NAME);
        OlapTable table = createAndDropTable(session, "same_name_leader");
        OlapTable temporaryTable = createTemporaryTable(session, "same_name_leader");

        session.dropTemporaryTable("same_name_leader", false);

        checkDroppedTableOfSameNameRecoverable(session, "same_name_leader", table, temporaryTable);
    }

    @Test
    public void testReplayDropLeavesDroppedTableOfSameNameRecoverable() throws Exception {
        StarRocksAssert session = new StarRocksAssert(UtFrameUtils.createDefaultCtx()).useDatabase(DB_NAME);
        OlapTable table = createAndDropTable(session, "same_name_replay");
        OlapTable temporaryTable = createTemporaryTable(session, "same_name_replay");

        GlobalStateMgr.getCurrentState().setFrontendNodeType(FrontendNodeType.FOLLOWER);
        try {
            GlobalStateMgr.getCurrentState().getLocalMetastore().replayDropTable(getDb(), temporaryTable.getId(), true);
        } finally {
            GlobalStateMgr.getCurrentState().setFrontendNodeType(FrontendNodeType.LEADER);
        }

        checkDroppedTableOfSameNameRecoverable(session, "same_name_replay", table, temporaryTable);
    }

    @Test
    public void testLeaderDropsTemporaryTablesWhenDeleteFails() throws Exception {
        StarRocksAssert session = new StarRocksAssert(UtFrameUtils.createDefaultCtx()).useDatabase(DB_NAME);
        UUID sessionId = session.getCtx().getSessionId();
        OlapTable dropped = createTemporaryTable(session, "tmp_delete_fails");
        OlapTable droppedAtSessionEnd = createTemporaryTable(session, "tmp_delete_fails_at_session_end");
        // What a delete runs into when this frontend stops being the leader while it runs: the journal refuses the
        // record the delete writes for an auto-increment column.
        new MockUp<LocalMetastore>() {
            @Mock
            public void removeAutoIncrementIdByTableId(Long tableId) {
                throw new IllegalStateException("Current node is not leader, but FOLLOWER, submit log is not allowed");
            }
        };

        session.dropTemporaryTable("tmp_delete_fails", false);
        GlobalStateMgr.getCurrentState().getMetadataMgr().cleanTemporaryTables(sessionId);

        // Both drops are done all the same: the tables are out of the database and out of the session, and deleted
        // as a replayed drop deletes them, so the erase that the next leader journals takes them out for good.
        Database db = getDb();
        CatalogRecycleBin recycleBin = GlobalStateMgr.getCurrentState().getRecycleBin();
        Assertions.assertFalse(GlobalStateMgr.getCurrentState().getTemporaryTableMgr().sessionExists(sessionId));
        for (OlapTable table : List.of(dropped, droppedAtSessionEnd)) {
            Assertions.assertNull(db.getTable(table.getId()));
            Assertions.assertFalse(recycleBin.isTableRecoverable(db.getId(), table.getId()));
            Assertions.assertNotNull(recycleBin.getTable(db.getId(), table.getId()));
            Assertions.assertNull(getStorageVolumeIdOfTable(table.getId()));
        }
        GlobalStateMgr.getCurrentState().setFrontendNodeType(FrontendNodeType.FOLLOWER);
        try {
            GlobalStateMgr.getCurrentState().getLocalMetastore().replayEraseMultiTables(
                    new MultiEraseTableInfo(List.of(dropped.getId(), droppedAtSessionEnd.getId())));
        } finally {
            GlobalStateMgr.getCurrentState().setFrontendNodeType(FrontendNodeType.LEADER);
        }
        for (OlapTable table : List.of(dropped, droppedAtSessionEnd)) {
            Assertions.assertNull(recycleBin.getTable(db.getId(), table.getId()));
            assertTabletsIndexed(table, false);
        }
    }

    private static OlapTable createTemporaryTable(StarRocksAssert session, String name) throws Exception {
        session.withTemporaryTable("create temporary table " + name + " (k1 int, v1 int) duplicate key(k1) " +
                "distributed by hash(k1) buckets 3 properties('replication_num' = '1')");
        Database db = getDb();
        Long tableId = GlobalStateMgr.getCurrentState().getTemporaryTableMgr()
                .getTable(session.getCtx().getSessionId(), db.getId(), name);
        Assertions.assertNotNull(tableId);
        OlapTable table = (OlapTable) db.getTable(tableId);
        Assertions.assertTrue(table.isCloudNativeTable());
        Assertions.assertTrue(table.isTemporaryTable());
        Assertions.assertNotNull(getStorageVolumeIdOfTable(table.getId()));
        assertTabletsIndexed(table, true);
        return table;
    }

    /**
     * The leader has just dropped {@code table}: it must hand the table to its recycle bin as unrecoverable, and
     * erasing it there must delete its data, clear it from the TabletInvertedIndex and journal the erase, which
     * is what removes the copy a follower or a checkpoint put into its own recycle bin when it replayed the drop.
     */
    private static void checkLeaderDeletesTable(LakeService lakeService, OlapTable table, boolean force)
            throws Exception {
        Database db = getDb();
        CatalogRecycleBin recycleBin = GlobalStateMgr.getCurrentState().getRecycleBin();
        Assertions.assertNull(db.getTable(table.getId()));
        Assertions.assertNotNull(recycleBin.getTable(db.getId(), table.getId()));
        Assertions.assertFalse(recycleBin.isTableRecoverable(db.getId(), table.getId()));
        Assertions.assertNull(getStorageVolumeIdOfTable(table.getId()));

        DropInfo dropInfo = (DropInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_DROP_TABLE_V2);
        Assertions.assertEquals(table.getId(), dropInfo.getTableId());
        Assertions.assertEquals(force, dropInfo.isForceDrop());

        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(TNetworkAddress address) {
                return lakeService;
            }

            @Mock
            public LakeService getLakeService(String host, int port) {
                return lakeService;
            }
        };
        new MockUp<ConnectContext>() {
            @Mock
            public ComputeResource getCurrentComputeResource() {
                return WarehouseManager.DEFAULT_RESOURCE;
            }
        };
        new Expectations() {
            {
                // The data of the table's only partition is deleted, once.
                lakeService.dropTable((DropTableRequest) any);
                times = 1;
                result = dropTableSucceeded();
            }
        };

        long deadline = System.currentTimeMillis() + 10_000L;
        while (recycleBin.getRecycleTableInfo(table.getId()) != null) {
            Assertions.assertTrue(System.currentTimeMillis() < deadline,
                    "temporary table " + table.getId() + " is not erased from the recycle bin");
            recycleBin.erasePartition(System.currentTimeMillis());
            recycleBin.eraseTable(System.currentTimeMillis());
            Thread.sleep(50);
        }
        assertTabletsIndexed(table, false);

        MultiEraseTableInfo eraseInfo = (MultiEraseTableInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_ERASE_MULTI_TABLES);
        Assertions.assertEquals(List.of(table.getId()), eraseInfo.getTableIds());
    }

    /**
     * What a follower or a checkpoint does with the leader's journal of a temporary table drop: replay the drop,
     * then the recycle bin erase the leader journals for it. Nothing may remain afterwards, neither in memory nor
     * in the image a checkpoint would write.
     */
    private static void checkReplayDeletesTable(String name, boolean force) throws Exception {
        StarRocksAssert session = new StarRocksAssert(UtFrameUtils.createDefaultCtx()).useDatabase(DB_NAME);
        OlapTable table = createTemporaryTable(session, name);
        Database db = getDb();
        LocalMetastore localMetastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        CatalogRecycleBin recycleBin = GlobalStateMgr.getCurrentState().getRecycleBin();

        GlobalStateMgr.getCurrentState().setFrontendNodeType(FrontendNodeType.FOLLOWER);
        try {
            localMetastore.replayDropTable(db, table.getId(), force);
            Assertions.assertNull(db.getTable(table.getId()));
            Assertions.assertNull(GlobalStateMgr.getCurrentState().getTemporaryTableMgr()
                    .getTable(session.getCtx().getSessionId(), db.getId(), name));
            // Deleted as on the leader: in the recycle bin as unrecoverable, until the leader erases it.
            Assertions.assertNotNull(recycleBin.getTable(db.getId(), table.getId()));
            Assertions.assertFalse(recycleBin.isTableRecoverable(db.getId(), table.getId()));
            Assertions.assertNull(getStorageVolumeIdOfTable(table.getId()));

            localMetastore.replayEraseMultiTables(new MultiEraseTableInfo(List.of(table.getId())));
            Assertions.assertNull(recycleBin.getTable(db.getId(), table.getId()));
            assertTabletsIndexed(table, false);

            UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
            recycleBin.save(image.getImageWriter());
            CatalogRecycleBin loadedRecycleBin = new CatalogRecycleBin();
            loadedRecycleBin.load(image.getMetaBlockReader());
            Assertions.assertNull(loadedRecycleBin.getTable(db.getId(), table.getId()));
        } finally {
            GlobalStateMgr.getCurrentState().setFrontendNodeType(FrontendNodeType.LEADER);
        }
    }

    /**
     * Creates a table and drops it without FORCE, so that RECOVER TABLE can still bring it back.
     */
    private static OlapTable createAndDropTable(StarRocksAssert session, String name) throws Exception {
        session.withTable("create table " + name + " (k1 int, v1 int) duplicate key(k1) " +
                "distributed by hash(k1) buckets 3 properties('replication_num' = '1')");
        Database db = getDb();
        OlapTable table = (OlapTable) db.getTable(name);
        session.dropTable(name);
        Assertions.assertTrue(GlobalStateMgr.getCurrentState().getRecycleBin().isTableRecoverable(db.getId(),
                table.getId()));
        return table;
    }

    /**
     * {@code temporaryTable}, just dropped, is in the recycle bin by its id alone, under its own name and as
     * unrecoverable, and has left {@code table}, dropped before it under the same name, as it was: RECOVER TABLE
     * brings it back.
     */
    private static void checkDroppedTableOfSameNameRecoverable(StarRocksAssert session, String name, OlapTable table,
                                                               OlapTable temporaryTable) throws Exception {
        Database db = getDb();
        CatalogRecycleBin recycleBin = GlobalStateMgr.getCurrentState().getRecycleBin();
        Assertions.assertSame(temporaryTable, recycleBin.getTable(db.getId(), temporaryTable.getId()));
        Assertions.assertEquals(name, temporaryTable.getName());
        Assertions.assertFalse(recycleBin.isTableRecoverable(db.getId(), temporaryTable.getId()));
        Assertions.assertEquals(name, table.getName());
        Assertions.assertTrue(recycleBin.isTableRecoverable(db.getId(), table.getId()));

        session.ddl("recover table " + name);
        Assertions.assertSame(table, db.getTable(name));
    }

    private static Database getDb() {
        return GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
    }

    private static String getStorageVolumeIdOfTable(long tableId) {
        return GlobalStateMgr.getCurrentState().getStorageVolumeMgr().getStorageVolumeIdOfTable(tableId);
    }

    private static void assertTabletsIndexed(OlapTable table, boolean expected) {
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        List<Long> tabletIds = new ArrayList<>();
        for (PhysicalPartition partition : table.getAllPhysicalPartitions()) {
            for (MaterializedIndex index : partition.getAllMaterializedIndices(MaterializedIndex.IndexExtState.ALL)) {
                for (Tablet tablet : index.getTablets()) {
                    tabletIds.add(tablet.getId());
                }
            }
        }
        Assertions.assertEquals(3, tabletIds.size());
        for (long tabletId : tabletIds) {
            Assertions.assertEquals(expected, invertedIndex.getTabletMeta(tabletId) != null, "tablet " + tabletId);
        }
    }

    private static CompletableFuture<DropTableResponse> dropTableSucceeded() {
        DropTableResponse response = new DropTableResponse();
        response.status = new StatusPB();
        response.status.statusCode = 0;
        return CompletableFuture.completedFuture(response);
    }
}
