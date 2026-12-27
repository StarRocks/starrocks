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

package com.starrocks.alter;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.journal.JournalEntity;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.RunMode;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** On shared-data tables, the schema change jobs rebind synchronous MVs on the leader and when a follower replays them. */
public class SyncMvDefinitionRestoreLakeTest {
    private static final String DB = "sync_mv_restore_lake";

    private static StarRocksAssert sr;
    private static GlobalStateMgr state;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        UtFrameUtils.stopBackgroundSchemaChangeHandler(60000);
        UtFrameUtils.setUpForPersistTest();
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        sr = new StarRocksAssert(ctx);
        sr.withDatabase(DB).useDatabase(DB);
        state = GlobalStateMgr.getCurrentState();
    }

    @AfterEach
    public void dropTables() {
        Database db = state.getLocalMetastore().getDb(DB);
        for (Table table : db.getTables()) {
            db.dropTable(table.getId());
        }
    }

    @Test
    public void testBaseOnlyChangeRebindsOnReplay() throws Exception {
        OlapTable table = table("t_base_only", "(k INT, v INT) DUPLICATE KEY(k, v)",
                "'fast_schema_evolution'='false', 'cloud_native_fast_schema_evolution_v2'='false'");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m_base_only AS SELECT k, v + 1 AS x FROM t_base_only");
        UtFrameUtils.PseudoImage image = imageBeforeAlter();

        // A value column type change is a fast schema change on shared-data; a key column one rewrites the base index.
        sr.alterTable("ALTER TABLE t_base_only MODIFY COLUMN v BIGINT KEY");
        AlterJobV2 job = runToFinished(table);
        assertInstanceOf(LakeTableSchemaChangeJob.class, job);
        assertEquals(IntegerType.BIGINT, slotType(derived(table, "m_base_only")));

        OlapTable replayed = replayOnFollower(image, table.getName(), job);
        assertEquals(MaterializedIndexMeta.SyncMvState.NORMAL, mv(replayed, "m_base_only").getSyncMvStatus().state());
        assertEquals(IntegerType.BIGINT, slotType(derived(replayed, "m_base_only")));
    }

    @Test
    public void testAsyncFastSchemaEvolutionKeepsDefinition() throws Exception {
        OlapTable table = table("t_async_fse", "(k1 INT, k2 INT, k3 INT, w INT, v INT) DUPLICATE KEY(k1, k2, k3)",
                "'fast_schema_evolution'='true', 'cloud_native_fast_schema_evolution_v2'='false'");
        // w is not a key of the MV, so dropping it stays a fast schema change.
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m_async_fse AS SELECT k1, k2, k3, w, v + 1 AS x FROM t_async_fse");
        UtFrameUtils.PseudoImage image = imageBeforeAlter();

        sr.alterTable("ALTER TABLE t_async_fse DROP COLUMN w");
        AlterJobV2 job = runToFinished(table);
        assertInstanceOf(LakeTableAsyncFastSchemaChangeJob.class, job);
        assertNotNull(derived(table, "m_async_fse"));

        OlapTable replayed = replayOnFollower(image, table.getName(), job);
        assertNull(replayed.getBaseColumn("w"));
        assertEquals(MaterializedIndexMeta.SyncMvState.NORMAL, mv(replayed, "m_async_fse").getSyncMvStatus().state());
        assertNotNull(derived(replayed, "m_async_fse"));
    }

    private static OlapTable table(String name, String columns, String properties) throws Exception {
        sr.withTable("CREATE TABLE " + name + " " + columns + " DISTRIBUTED BY RANDOM BUCKETS 1 "
                + "PROPERTIES(" + properties + ")");
        return (OlapTable) state.getLocalMetastore().getTable(DB, name);
    }

    private static UtFrameUtils.PseudoImage imageBeforeAlter() throws Exception {
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        state.getLocalMetastore().save(image.getImageWriter());
        return image;
    }

    private static AlterJobV2 runToFinished(OlapTable table) throws Exception {
        List<AlterJobV2> jobs = state.getSchemaChangeHandler().getUnfinishedAlterJobV2ByTableId(table.getId());
        assertEquals(1, jobs.size());
        AlterJobV2 job = jobs.get(0);
        long deadline = System.currentTimeMillis() + 60_000L;
        while (job.getJobState() != AlterJobV2.JobState.FINISHED || table.getState() != OlapTable.OlapTableState.NORMAL) {
            assertTrue(System.currentTimeMillis() < deadline, "job is still " + job.getJobState());
            job.run();
            Thread.sleep(100);
        }
        return job;
    }

    // A follower that loaded the image taken before the change, then replays the job's journal entries.
    private static OlapTable replayOnFollower(UtFrameUtils.PseudoImage image, String tableName, AlterJobV2 job)
            throws Exception {
        LocalMetastore follower = new LocalMetastore(state, null, null);
        SRMetaBlockReader reader = new SRMetaBlockReaderV2(image.getJsonReader());
        follower.load(reader);
        reader.close();
        OlapTable followerTable = (OlapTable) follower.getTable(DB, tableName);
        followerTable.onReload();
        SchemaChangeHandler handler = new SchemaChangeHandler();
        LocalMetastore leader = state.getLocalMetastore();
        try {
            state.setLocalMetastore(follower);
            for (JournalEntity entity : UtFrameUtils.PseudoJournalReplayer.drainFollowerJournal()) {
                if (entity.opCode() == OperationType.OP_ALTER_JOB_V2
                        && ((AlterJobV2) entity.data()).getJobId() == job.getJobId()) {
                    handler.replayAlterJobV2((AlterJobV2) entity.data());
                }
            }
        } finally {
            state.setLocalMetastore(leader);
        }
        assertEquals(AlterJobV2.JobState.FINISHED, handler.getAlterJobsV2().get(job.getJobId()).getJobState());
        return followerTable;
    }

    private static MaterializedIndexMeta mv(OlapTable table, String name) {
        return table.getIndexMetaByMetaId(table.getIndexMetaIdByName(name));
    }

    private static Expr derived(OlapTable table, String mvName) {
        Column column = mv(table, mvName).getSchema().stream().filter(c -> c.getName().equals("mv_x"))
                .findFirst().orElseThrow();
        return column.getDefineExpr();
    }

    private static Type slotType(Expr expr) {
        List<SlotRef> slots = new ArrayList<>();
        expr.collect(SlotRef.class, slots);
        assertEquals(1, slots.size(), slots.toString());
        return slots.get(0).getType();
    }
}
