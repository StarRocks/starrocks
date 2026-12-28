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
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedIndexMeta.SyncMvState;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.SyncMvDefinitionRecord;
import com.starrocks.catalog.Table;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.thrift.TStorageType;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A base-table ALTER is rejected when it would change what a synchronous MV computes. */
public class SyncMvAlterValidationTest {
    private static final String DB = "sync_mv_alter_validation";
    private static final String MV = "CREATE MATERIALIZED VIEW m AS SELECT k1, v, k2 + 1 AS x, k3 + 1 AS y, x * 2 AS z FROM t";

    private static ConnectContext ctx;
    private static StarRocksAssert sr;
    private static GlobalStateMgr state;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        UtFrameUtils.setUpForPersistTest();
        UtFrameUtils.stopBackgroundSchemaChangeHandler(60000);
        ctx = UtFrameUtils.createDefaultCtx();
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
        state.getSchemaChangeHandler().clearJobs();
    }

    @Test
    public void testModifyChangingDerivedTypeRejected() throws Exception {
        OlapTable table = fixture();
        String message = rejected("ALTER TABLE t MODIFY COLUMN k2 INT");
        assertTrue(message.contains("mv_x"), message);
        assertTrue(message.contains("INT"), message);
        assertTrue(message.contains("BIGINT"), message);
        assertTrue(message.contains("Drop the materialized view first"), message);
        assertEquals(IntegerType.SMALLINT, table.getBaseColumn("k2").getType());
    }

    @Test
    public void testModifyKeepingDerivedTypeAllowed() throws Exception {
        OlapTable table = fixture();
        alter(table, "ALTER TABLE t MODIFY COLUMN k3 BIGINT");
        assertEquals(IntegerType.BIGINT, table.getBaseColumn("k3").getType());
        assertEquals(SyncMvState.NORMAL, mv(table).getSyncMvStatus().state());
    }

    @Test
    public void testLegacyMvAlsoValidated() throws Exception {
        OlapTable table = fixture();
        mv(table).setSyncMvRecord(null);
        // Without a record the derived types are compared with the stored columns.
        String message = rejected("ALTER TABLE t MODIFY COLUMN k2 INT");
        assertTrue(message.contains("it changes the type of column mv_x of synchronous materialized view m"), message);
        assertTrue(message.contains("Drop the materialized view first"), message);
        assertEquals(IntegerType.SMALLINT, table.getBaseColumn("k2").getType());
    }

    @Test
    public void testLegacyMvColumnTypeChangeRejected() throws Exception {
        OlapTable table = fixture();
        mv(table).setSyncMvRecord(null);
        String message = rejected("ALTER TABLE t MODIFY COLUMN mv_y LARGEINT AFTER mv_z FROM m");
        assertTrue(message.contains("column mv_y of synchronous materialized view m would store BIGINT values as "
                + "LARGEINT"), message);
    }

    @Test
    public void testMvColumnStorageChangeRejected() throws Exception {
        fixture();
        String message = rejected("ALTER TABLE t MODIFY COLUMN mv_y VARCHAR(32) AFTER mv_x FROM m");
        assertTrue(message.contains("column mv_y of synchronous materialized view m would store BIGINT values as "
                + "VARCHAR"), message);

        sr.withTable("CREATE TABLE tn (k INT, v INT NOT NULL) DUPLICATE KEY(k) "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW mn AS SELECT k, v + 1 AS x FROM tn");
        message = rejected("ALTER TABLE tn MODIFY COLUMN v INT NULL");
        assertTrue(message.contains("column mv_x of synchronous materialized view mn is NOT NULL"), message);
    }

    @Test
    public void testPositionalStructFieldChangeRejected() throws Exception {
        sr.withTable("CREATE TABLE ts (k INT, st STRUCT<a INT, b INT>, sa STRUCT<a ARRAY<INT>, b ARRAY<INT>>) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW ms AS SELECT k, st[1] AS f, st[-1] AS l, sa[1][1] AS n "
                + "FROM ts");
        // Dropping the first field moves b to position 1 with the same type, also under another subscript.
        String message = rejected("ALTER TABLE ts MODIFY COLUMN st DROP FIELD a");
        assertTrue(message.contains("it changes the columns that mv_f of synchronous materialized view ms reads"),
                message);
        message = rejected("ALTER TABLE ts MODIFY COLUMN sa DROP FIELD a");
        assertTrue(message.contains("it changes the columns that mv_n of synchronous materialized view ms reads"),
                message);

        // The subscripts read the same fields before and after, but not each the same one.
        sr.withTable("CREATE TABLE tp (k INT, st STRUCT<a INT, b INT, c INT>) DUPLICATE KEY(k) "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW mp AS SELECT k, st[2] * 100 + st[-2] * 10 + st[-1] AS x "
                + "FROM tp");
        message = rejected("ALTER TABLE tp MODIFY COLUMN st DROP FIELD a");
        assertTrue(message.contains("it changes the columns that mv_x of synchronous materialized view mp reads"),
                message);
    }

    @Test
    public void testLegacyStructFieldTypeChangeRejected() throws Exception {
        sr.withTable("CREATE TABLE tsd (k INT, st STRUCT<a INT, b INT>) DUPLICATE KEY(k) "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')");
        OlapTable table = (OlapTable) state.getLocalMetastore().getDb(DB).getTable("tsd");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW msd AS SELECT k, st.a AS sa FROM tsd");
        table.getIndexMetaByMetaId(table.getIndexMetaIdByName("msd")).setSyncMvRecord(null);
        String message = rejected("ALTER TABLE tsd MODIFY COLUMN mv_sa BIGINT KEY AFTER k FROM msd");
        assertTrue(message.contains("column mv_sa of synchronous materialized view msd would store INT values as "
                + "BIGINT"), message);
    }

    @Test
    public void testRenameUsedColumnRejected() throws Exception {
        OlapTable table = fixture();
        for (String clause : List.of("RENAME COLUMN k2 TO k4", "RENAME COLUMN v TO v2")) {
            String message = rejected("ALTER TABLE t " + clause);
            assertTrue(message.contains("Can not rename the column " + clause.split(" ")[2]), message);
            assertTrue(message.contains("used in the synchronous materialized view m"), message);
            assertTrue(message.contains("please drop the materialized view first"), message);
        }
        assertNotNull(table.getBaseColumn("k2"));
        assertNotNull(table.getBaseColumn("v"));
    }

    @Test
    public void testAliasRebindingRejected() throws Exception {
        OlapTable table = fixture();
        for (String clause : List.of("ADD COLUMN x BIGINT", "RENAME COLUMN w TO x")) {
            String message = rejected("ALTER TABLE t " + clause);
            assertTrue(message.contains("changes the columns that mv_z of synchronous materialized view m reads"),
                    message);
        }
        assertNull(table.getBaseColumn("x"));
        assertNotNull(table.getBaseColumn("w"));
    }

    @Test
    public void testModifyProjectedColumnAllowed() throws Exception {
        OlapTable table = fixture();
        alter(table, "ALTER TABLE t MODIFY COLUMN v BIGINT");
        assertEquals(IntegerType.BIGINT, table.getBaseColumn("v").getType());
        assertEquals(SyncMvState.NORMAL, mv(table).getSyncMvStatus().state());
    }

    @Test
    public void testDropUnusedColumnAllowed() throws Exception {
        OlapTable table = fixture();
        alter(table, "ALTER TABLE t DROP COLUMN w");
        assertNull(table.getBaseColumn("w"));
        assertEquals(SyncMvState.NORMAL, mv(table).getSyncMvStatus().state());
    }

    @Test
    public void testAddColumnHidingDerivedRejected() throws Exception {
        OlapTable table = fixture();
        String message = rejected("ALTER TABLE t ADD COLUMN mv_x INT");
        assertTrue(message.contains("column mv_x would hide column mv_x of synchronous materialized view m"),
                message);
        assertNull(table.getBaseColumn("mv_x"));
    }

    @Test
    public void testModifyMvColumnKeepingDefinitionAllowed() throws Exception {
        OlapTable table = fixture();
        // The changed comment makes the proposed MV column a copy that carries the schema change's shadow prefix.
        alter(table, "ALTER TABLE t MODIFY COLUMN mv_z BIGINT COMMENT 'z' AFTER mv_x FROM m");
        MaterializedIndexMeta after = mv(table);
        assertEquals(SyncMvState.NORMAL, after.getSyncMvStatus().state());
        assertEquals(List.of("k1", "v", "mv_x", "mv_z", "mv_y"),
                after.getSchema().stream().map(column -> column.getName()).toList());
    }

    @Test
    public void testRejectionOfModifiedMvColumnNamesItWithoutShadowPrefix() throws Exception {
        OlapTable table = fixture();
        String message = rejected(
                "ALTER TABLE t ADD COLUMN x BIGINT, MODIFY COLUMN mv_z BIGINT COMMENT 'z' AFTER mv_x FROM m");
        assertTrue(message.contains("changes the columns that mv_z of synchronous materialized view m reads"),
                message);
        assertFalse(message.contains(SchemaChangeHandler.SHADOW_NAME_PREFIX), message);
        assertNull(table.getBaseColumn("x"));
    }

    @Test
    public void testUnresolvableMvBlocksSchemaChange() throws Exception {
        OlapTable table = fixture();
        MaterializedIndexMeta meta = mv(table);
        meta.setDefineStmt(new OriginStatementInfo(
                "CREATE MATERIALIZED VIEW m AS SELECT k1, v, missing + 1 AS x, k3 + 1 AS y, x * 2 AS z FROM t", 0));
        meta.setViewDefineSql(null);
        table.resolveSyncMvDefinition(meta.getIndexMetaId());
        assertEquals(SyncMvState.UNRESOLVABLE, mv(table).getSyncMvStatus().state());

        for (String clause : List.of("ADD COLUMN x BIGINT", "DROP COLUMN w")) {
            String message = rejected("ALTER TABLE t " + clause);
            assertTrue(message.contains("synchronous materialized view m on table t is not available"), message);
        }

        sr.ddl("DROP MATERIALIZED VIEW m");
        alter(table, "ALTER TABLE t ADD COLUMN x BIGINT");
        alter(table, "ALTER TABLE t DROP COLUMN w");
        assertNotNull(table.getBaseColumn("x"));
        assertNull(table.getBaseColumn("w"));
    }

    @Test
    public void testUnrelatedSchemaChangeAllowed() throws Exception {
        OlapTable table = fixture();
        alter(table, "ALTER TABLE t ADD COLUMN u INT");
        alter(table, "ALTER TABLE t MODIFY COLUMN w BIGINT");
        assertNotNull(table.getBaseColumn("u"));
        assertEquals(IntegerType.BIGINT, table.getBaseColumn("w").getType());
        assertEquals(SyncMvState.NORMAL, mv(table).getSyncMvStatus().state());
    }

    @Test
    public void testTypeChangedMvBlocksSchemaChange() throws Exception {
        OlapTable table = fixture();
        MaterializedIndexMeta meta = mv(table);
        // The definition now gives mv_x another type than the one recorded at CREATE.
        meta.setSyncMvRecord(new SyncMvDefinitionRecord(meta.getSyncMvRecord().getSqlMode(), Map.of("mv_x", "BIGINT")));
        table.resolveSyncMvDefinition(meta.getIndexMetaId());
        assertEquals(SyncMvState.DEFINITION_CHANGED, mv(table).getSyncMvStatus().state());

        String message = rejected("ALTER TABLE t ADD COLUMN u INT");
        assertTrue(message.contains("Can not change schema: synchronous materialized view m on table t no longer "
                + "matches its definition (the type of column mv_x changed from BIGINT to INT; rebuild the materialized "
                + "view). Drop and re-create the materialized view before altering the table."), message);
        assertNull(table.getBaseColumn("u"));
    }

    @Test
    public void testHiddenColumnMvBlocksSchemaChange() throws Exception {
        sr.withTable("CREATE TABLE t (k1 INT, v INT, mv_x BIGINT, w INT) DUPLICATE KEY(k1) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES('replication_num'='1')");
        Database db = state.getLocalMetastore().getDb(DB);
        OlapTable table = (OlapTable) db.getTable("t");
        // A view whose derived column mv_x has the name of a base column, as views created before such names were
        // rejected can have.
        long mvId = state.getNextId();
        table.setIndexMeta(mvId, "m", List.of(new Column(table.getBaseColumn("k1")), new Column("mv_x", IntegerType.BIGINT)),
                0, 0, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS,
                new OriginStatementInfo("CREATE MATERIALIZED VIEW m AS SELECT k1, v + 1 AS x FROM t", 0));
        table.getIndexMetaByMetaId(mvId).setDbId(db.getId());
        for (PhysicalPartition partition : table.getPhysicalPartitions()) {
            partition.createRollupIndex(new MaterializedIndex(mvId, MaterializedIndex.IndexState.NORMAL));
        }
        table.resolveSyncMvDefinition(mvId);
        assertEquals(SyncMvState.DEFINITION_CHANGED, mv(table).getSyncMvStatus().state());

        String message = rejected("ALTER TABLE t ADD COLUMN u INT");
        assertTrue(message.contains("Can not change schema: synchronous materialized view m on table t no longer "
                + "matches its definition (column mv_x is hidden by the base column of the same name"), message);
        assertTrue(message.contains("Drop and re-create the materialized view before altering the table."), message);
        assertNull(table.getBaseColumn("u"));
    }

    @Test
    public void testErrorCarriesNoAnalyzerText() throws Exception {
        sr.withTable("CREATE TABLE t (k1 INT, v INT, s VARCHAR(20)) DUPLICATE KEY(k1) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES('replication_num'='1')");
        OlapTable table = (OlapTable) state.getLocalMetastore().getDb(DB).getTable("t");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k1, v + 1 AS x FROM t "
                + "WHERE s = 'secret_literal'");
        assertEquals(SyncMvState.NORMAL, mv(table).getSyncMvStatus().state());

        String message = rejected("ALTER TABLE t DROP COLUMN v");
        assertTrue(message.contains("synchronous materialized view m on table t would no longer analyze"), message);
        assertFalse(message.contains("secret_literal"), message);
        assertNotNull(table.getBaseColumn("v"));
    }

    private static OlapTable fixture() throws Exception {
        sr.withTable("CREATE TABLE t (k1 INT, k2 SMALLINT, k3 INT, v INT, w INT) DUPLICATE KEY(k1) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES('replication_num'='1')");
        OlapTable table = (OlapTable) state.getLocalMetastore().getDb(DB).getTable("t");
        sr.withMaterializedView(MV);
        assertEquals(SyncMvState.NORMAL, mv(table).getSyncMvStatus().state());
        return table;
    }

    private static MaterializedIndexMeta mv(OlapTable table) {
        return table.getIndexMetaByMetaId(table.getIndexMetaIdByName("m"));
    }

    private static String rejected(String sql) {
        Exception e = assertThrows(Exception.class, () -> sr.alterTable(sql), sql);
        return e.getMessage();
    }

    // Runs the ALTER and the schema change job it may start to completion.
    private static void alter(OlapTable table, String sql) throws Exception {
        sr.alterTable(sql);
        for (AlterJobV2 job : state.getSchemaChangeHandler().getUnfinishedAlterJobV2ByTableId(table.getId())) {
            long deadline = System.currentTimeMillis() + 60_000L;
            while (!job.isDone()) {
                assertTrue(System.currentTimeMillis() < deadline, "job is still " + job.getJobState());
                job.run();
                Thread.sleep(100);
            }
            assertEquals(AlterJobV2.JobState.FINISHED, job.getJobState(), job.toString());
        }
    }
}
