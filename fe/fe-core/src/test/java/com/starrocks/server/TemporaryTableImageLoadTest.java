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

import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.persist.Storage;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

// An FE that starts from an image registers each temporary table in it under the session that created it, which can
// still be alive on another FE.
public class TemporaryTableImageLoadTest {
    private static final String DB_NAME = "temporary_table_image_load";

    @TempDir
    Path imageDir;

    @BeforeAll
    public static void beforeClass() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();
    }

    @Test
    public void testTemporaryTableKeepsItsSessionThroughAnImage() throws Exception {
        ConnectContext session = UtFrameUtils.createDefaultCtx();
        StarRocksAssert starRocksAssert = new StarRocksAssert(session).withDatabase(DB_NAME).useDatabase(DB_NAME);
        // A table of the same name, which the session must not read in place of its temporary table.
        starRocksAssert.withTable("create table tmp(k1 int) duplicate key(k1) distributed by hash(k1) buckets 1 " +
                "properties('replication_num'='1')");
        starRocksAssert.withTemporaryTable("create temporary table tmp(k1 int) duplicate key(k1) " +
                "distributed by hash(k1) buckets 1 properties('replication_num'='1')");
        UUID sessionId = session.getSessionId();
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        TemporaryTableMgr temporaryTableMgr = GlobalStateMgr.getCurrentState().getTemporaryTableMgr();
        Long tableId = temporaryTableMgr.getTable(sessionId, db.getId(), "tmp");
        Assertions.assertNotNull(tableId);

        // Another FE starts from an image that holds the table, as a restarted FE does.
        TemporaryTableMgr loadedMgr = loadImageIntoNewState().getTemporaryTableMgr();
        Map<Long, UUID> loadedSessions = loadedMgr.getAllTemporaryTables(Set.of(db.getId())).row(db.getId());
        Assertions.assertEquals(Map.of(tableId, sessionId), loadedSessions);

        // That FE becomes the leader with what it registered from the image, while the session is alive elsewhere.
        temporaryTableMgr.clear();
        for (Map.Entry<Long, UUID> loaded : loadedSessions.entrySet()) {
            temporaryTableMgr.addTemporaryTable(loaded.getValue(), db.getId(), db.getTable(loaded.getKey()).getName(),
                    loaded.getKey());
        }
        // A statement the session forwards to the leader reads its temporary table, not the table of the same name.
        Table table = MetaUtils.getSessionAwareTable(session, db, new TableName(DB_NAME, "tmp"));
        Assertions.assertEquals(tableId.longValue(), table.getId());

        runCleaner(Set.of(sessionId));
        Assertions.assertNotNull(db.getTable(tableId));
        Assertions.assertEquals(tableId, temporaryTableMgr.getTable(sessionId, db.getId(), "tmp"));

        // Once the session is gone, the cleaner drops its table.
        runCleaner(Set.of());
        Assertions.assertNull(db.getTable(tableId));
        Assertions.assertFalse(temporaryTableMgr.sessionExists(sessionId));
    }

    // Dumps the image of this FE and starts another GlobalStateMgr from it.
    private GlobalStateMgr loadImageIntoNewState() throws Exception {
        Path image = Path.of(GlobalStateMgr.getCurrentState().dumpImage());
        String imageName = image.getFileName().toString();
        String journalId = imageName.substring(imageName.lastIndexOf('.') + 1);
        // loadImage() reads the image directory under meta_dir, so the new state reads a meta_dir of its own.
        Path metaDir = imageDir.resolve("meta");
        Path v2 = Files.createDirectories(Path.of(metaDir + GlobalStateMgr.IMAGE_DIR, "v2"));
        Files.move(image, v2.resolve(imageName), StandardCopyOption.REPLACE_EXISTING);
        Files.move(Path.of(Config.meta_dir, Storage.CHECKSUM + "." + journalId),
                v2.resolve(Storage.CHECKSUM + "." + journalId), StandardCopyOption.REPLACE_EXISTING);

        GlobalStateMgr state = new GlobalStateMgr(new NodeMgr());
        String metaDirOfThisFe = Config.meta_dir;
        Config.meta_dir = metaDir.toString();
        try {
            state.loadImage();
        } finally {
            Config.meta_dir = metaDirOfThisFe;
        }
        return state;
    }

    private static void runCleaner(Set<UUID> aliveSessions) {
        boolean cleanerTest = FeConstants.temporaryTableCleanerTest;
        FeConstants.temporaryTableCleanerTest = true;
        try {
            new TemporaryTableCleaner() {
                @Override
                protected Set<UUID> getAliveSessions() {
                    return aliveSessions;
                }
            }.runAfterLeaseValid();
        } finally {
            FeConstants.temporaryTableCleanerTest = cleanerTest;
        }
    }
}
