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

import com.starrocks.persist.CreateTableInfo;
import com.starrocks.persist.DropInfo;
import com.starrocks.persist.OperationType;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.SharedDataStorageVolumeMgr;
import com.starrocks.server.StorageVolumeMgr;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

public class LakeTemporaryTableDropTest {
    private static final String DB = "lake_temp_drop";
    private static final String NAME = "tmp";
    private static ConnectContext ctx;
    private static StarRocksAssert sql;

    @BeforeAll
    public static void beforeAll() throws Exception {
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        GlobalStateMgr.getCurrentState().getWarehouseMgr().initDefaultWarehouse();
        GlobalStateMgr.getCurrentState().getRecycleBin().setStop();
        ctx = UtFrameUtils.createDefaultCtx();
        sql = new StarRocksAssert(ctx).withDatabase(DB).useDatabase(DB);
        sql.withTable("CREATE TABLE keep_me (k INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1");
    }

    @BeforeEach
    public void setUp() {
        UtFrameUtils.setUpForPersistTest();
    }

    @AfterEach
    public void tearDown() {
        UtFrameUtils.tearDownForPersisTest();
    }

    @ParameterizedTest
    @ValueSource(strings = {"DROP TEMPORARY TABLE tmp", "DROP TABLE tmp", "DROP TEMPORARY TABLE tmp FORCE",
            "session cleanup"})
    public void testDropAndReplay(String operation) throws Exception {
        GlobalStateMgr state = GlobalStateMgr.getCurrentState();
        Database db = state.getLocalMetastore().getDb(DB);
        StorageVolumeMgr volumes = state.getStorageVolumeMgr();
        long keepId = db.getTable("keep_me").getId();
        sql.withTable("CREATE TABLE tmp (k INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1");
        long permanentId = db.getTable(NAME).getId();
        sql.ddl("DROP TABLE tmp");
        CatalogRecycleBin bin = state.getRecycleBin();
        Assertions.assertTrue(bin.isTableRecoverable(db.getId(), permanentId));

        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        sql.withTemporaryTable("CREATE TEMPORARY TABLE tmp (k INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1");
        CreateTableInfo create = (CreateTableInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_CREATE_TABLE_V2);
        long id = create.getTable().getId();
        Assertions.assertTrue(db.getTable(id).isTemporaryTable());
        Assertions.assertTrue(db.getTable(id).isCloudNativeTable());
        String volume = volumes.getStorageVolumeIdOfTable(id);
        Assertions.assertNotNull(volume);
        Assertions.assertEquals(volume, volumes.getStorageVolumeIdOfTable(keepId));

        if ("session cleanup".equals(operation)) {
            state.getMetadataMgr().cleanTemporaryTables(ctx.getSessionId());
        } else {
            sql.ddl(operation);
        }
        assertDropped(state, db, id);
        Assertions.assertTrue(bin.isTableRecoverable(db.getId(), permanentId));
        Assertions.assertEquals(NAME, bin.getTable(db.getId(), permanentId).getName());
        DropInfo drop = (DropInfo) UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_DROP_TABLE_V2);
        Assertions.assertTrue(drop.isForceDrop());
        Assertions.assertEquals(id, drop.getTableId());
        Assertions.assertEquals(db.getId(), drop.getDbId());

        // Restore the pre-drop state from the actual CREATE record, then exercise the same
        // replay path used by followers and the checkpoint worker.
        state.getRecycleBin().replayEraseTable(List.of(id));
        state.getLocalMetastore().replayCreateTable(create);
        Assertions.assertEquals(volume, volumes.getStorageVolumeIdOfTable(id));
        state.getLocalMetastore().replayDropTable(db, drop.getTableId(), drop.isForceDrop());
        assertDropped(state, db, id);

        // svToTables is persisted and the reverse index is rebuilt when loading the image.
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        volumes.save(image.getImageWriter());
        SharedDataStorageVolumeMgr restored = new SharedDataStorageVolumeMgr();
        restored.load(image.getMetaBlockReader());
        Assertions.assertNull(restored.getStorageVolumeIdOfTable(id));
        Assertions.assertEquals(volume, restored.getStorageVolumeIdOfTable(keepId));
        Assertions.assertEquals(volume, restored.getStorageVolumeIdOfTable(permanentId));

        // Reload both entries and exercise the name index rebuilt from the image.
        UtFrameUtils.PseudoImage recycleImage = new UtFrameUtils.PseudoImage();
        bin.save(recycleImage.getImageWriter());
        bin.clear();
        bin.load(recycleImage.getMetaBlockReader());
        assertDropped(state, db, id);
        Assertions.assertTrue(bin.isTableRecoverable(db.getId(), permanentId));
        bin.replayEraseTable(List.of(id));
        Assertions.assertNull(bin.getTable(db.getId(), id));
        sql.ddl("RECOVER TABLE tmp");
        Assertions.assertEquals(permanentId, db.getTable(NAME).getId());
        Assertions.assertEquals(volume, volumes.getStorageVolumeIdOfTable(permanentId));
        sql.ddl("DROP TABLE tmp FORCE");
        bin.replayEraseTable(List.of(permanentId));
    }

    @Test
    public void testQuotedCleanupNameCollision() throws Exception {
        GlobalStateMgr state = GlobalStateMgr.getCurrentState();
        Database db = state.getLocalMetastore().getDb(DB);
        CatalogRecycleBin bin = state.getRecycleBin();
        sql.withTemporaryTable("CREATE TEMPORARY TABLE tmp (k INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1");
        long id = state.getTemporaryTableMgr().getTable(ctx.getSessionId(), db.getId(), NAME);
        String candidate = NAME + "@" + id;
        String quoted = "`" + candidate + "`";
        sql.withTable("CREATE TABLE " + quoted + " (k INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1");
        long otherId = db.getTable(candidate).getId();
        sql.ddl("DROP TABLE " + quoted);
        sql.ddl("DROP TEMPORARY TABLE tmp");

        Assertions.assertNotEquals(candidate, bin.getTable(db.getId(), id).getName());
        Assertions.assertTrue(bin.isTableRecoverable(db.getId(), otherId));
        sql.ddl("RECOVER TABLE " + quoted);
        Assertions.assertEquals(otherId, db.getTable(candidate).getId());
        sql.ddl("DROP TABLE " + quoted + " FORCE");
        bin.replayEraseTable(List.of(id, otherId));
    }

    private static void assertDropped(GlobalStateMgr state, Database db, long id) {
        Assertions.assertNull(db.getTable(id));
        Assertions.assertNull(state.getTemporaryTableMgr().getTable(ctx.getSessionId(), db.getId(), NAME));
        Assertions.assertNull(state.getStorageVolumeMgr().getStorageVolumeIdOfTable(id));
        OlapTable recycled = (OlapTable) state.getRecycleBin().getTable(db.getId(), id);
        Assertions.assertNotNull(recycled);
        String cleanupName = NAME + "@" + id;
        Assertions.assertEquals(cleanupName, recycled.getName());
        Assertions.assertEquals(recycled.getBaseIndexMetaId(), recycled.getIndexMetaIdByName(cleanupName).longValue());
        Assertions.assertNull(recycled.getIndexMetaIdByName(NAME));
        Assertions.assertNotNull(recycled.getPartition(cleanupName));
        Assertions.assertNull(recycled.getPartition(NAME));
        Assertions.assertFalse(state.getRecycleBin().isTableRecoverable(db.getId(), id));
    }
}
