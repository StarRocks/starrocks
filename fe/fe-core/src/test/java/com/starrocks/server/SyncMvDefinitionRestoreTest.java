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

import com.google.gson.JsonObject;
import com.starrocks.alter.AlterJobV2;
import com.starrocks.alter.SchemaChangeHandler;
import com.starrocks.alter.SchemaChangeJobV2;
import com.starrocks.backup.BackupJobInfo;
import com.starrocks.backup.BackupMeta;
import com.starrocks.backup.RestoreJob;
import com.starrocks.backup.mv.MvRestoreContext;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedIndexMeta.SyncMvState;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.SyncMvDefinitionRecord;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.journal.JournalEntity;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.persist.RecoverInfo;
import com.starrocks.persist.TableColumnAlterInfo;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowExecutor;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.ShowStmt;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.thrift.TStorageType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A synchronous MV derives its definition from its CREATE statement wherever a table enters the catalog. */
public class SyncMvDefinitionRestoreTest {
    private static final String DB = "sync_mv_restore";
    private static final String PROPERTIES = " DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')";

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
        Database db = db(DB);
        for (Table table : db.getTables()) {
            db.dropTable(table.getId());
        }
        ctx.setDatabase(DB);
    }

    @Test
    public void testImageRestoresCreateDefinition() throws Exception {
        OlapTable table = table("t", "(k INT, d DECIMAL(10, 4), dt DATETIME, st STRUCT<a INT, b INT>) DUPLICATE KEY(k)");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k, round(d, 2) AS r, date_trunc('day', dt) AS dd, "
                + "st.a AS sa FROM t WHERE k > 0");
        MaterializedIndexMeta before = mv(table, "m");
        Map<String, Type> typesBefore = defineExprTypes(before);
        assertEquals(3, typesBefore.size(), typesBefore.toString());

        OlapTable reloaded = reload(table);

        MaterializedIndexMeta after = mv(reloaded, "m");
        assertEquals(SyncMvState.NORMAL, after.getSyncMvStatus().state());
        assertEquals(typesBefore, defineExprTypes(after));
        for (Column column : before.getSchema()) {
            assertEquals(column.getType(), after.getSchema().stream()
                    .filter(c -> c.getName().equals(column.getName())).findFirst().orElseThrow().getType());
        }
        assertNotNull(after.getWhereClause());
        assertFalse(UtFrameUtils.getPlanThriftString(ctx,
                "INSERT INTO t VALUES (1, 1.5, '2024-01-01 10:00:00', row(1, 2))").isEmpty());
    }

    @Test
    public void testLegacyRecordRestores() throws Exception {
        OlapTable table = table("t", "(k INT, v INT) DUPLICATE KEY(k)");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k, v + 1 AS x FROM t WHERE v > 0");
        // An image written before the definition record existed carries the old definition object instead.
        JsonObject image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        JsonObject meta = image.getAsJsonObject("indexIdToMeta")
                .getAsJsonObject(String.valueOf(table.getIndexMetaIdByName("m")));
        assertNotNull(meta.remove("syncMvRecord"));
        meta.add("syncMvDefinition", GsonUtils.GSON.fromJson("{\"columnExprSql\":{\"mv_x\":\"`v` + 1\"},"
                + "\"sourceColumnNames\":[\"k\"],\"whereClauseSql\":\"`v` > 0\"}", JsonObject.class));
        OlapTable reloaded = GsonUtils.GSON.fromJson(image, OlapTable.class);
        db(DB).dropTable(table.getId());
        assertTrue(db(DB).registerTableUnlocked(reloaded));
        reloaded.onReload();

        MaterializedIndexMeta after = mv(reloaded, "m");
        assertEquals(SyncMvState.NORMAL, after.getSyncMvStatus().state());
        assertNotNull(column(after, "mv_x").getDefineExpr());
        assertNotNull(after.getWhereClause());
    }

    @Test
    public void testLegacyTypeChangeKeepsLoading() throws Exception {
        OlapTable table = table("t", "(k INT, v INT) DUPLICATE KEY(k)");
        long sqlMode = ctx.getSessionVariable().getSqlMode();
        ctx.getSessionVariable().setSqlMode(SqlModeHelper.MODE_DOUBLE_LITERAL);
        try {
            sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k, v * 1.5 AS x FROM t");
        } finally {
            ctx.getSessionVariable().setSqlMode(sqlMode);
        }
        // Without its record, the MV is read with the default sql_mode, which makes 1.5 a DECIMAL.
        mv(table, "m").setSyncMvRecord(null);

        OlapTable reloaded = reload(table);

        MaterializedIndexMeta after = mv(reloaded, "m");
        assertEquals(SyncMvState.DEFINITION_CHANGED, after.getSyncMvStatus().state());
        String reason = after.getSyncMvStatus().reason();
        assertTrue(reason.contains("the type of column mv_x changed from DOUBLE"), reason);
        assertFalse(after.isSyncMvUsable());
        assertNotNull(column(after, "mv_x").getDefineExpr());
        assertDoesNotThrow(reloaded::checkSyncMvsWritable);
    }

    @Test
    public void testUnresolvableDoesNotStopImageLoad() throws Exception {
        OlapTable table = table("t", "(k INT, v INT, s VARCHAR(20)) DUPLICATE KEY(k)");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k, v + 1 AS x FROM t WHERE s = 'a'");
        String statement = "CREATE MATERIALIZED VIEW m AS SELECT k, missing + 1 AS x FROM t WHERE 'secret_literal' = s";
        MaterializedIndexMeta meta = mv(table, "m");
        meta.setSyncMvRecord(null);
        meta.setViewDefineSql(null);
        meta.setDefineStmt(new OriginStatementInfo(statement, 0));
        OlapTable image = imageCopy(table);

        assertDoesNotThrow(state::postLoadImageWithRecoveryPolicy);

        MaterializedIndexMeta after = mv(image, "m");
        assertEquals(SyncMvState.UNRESOLVABLE, after.getSyncMvStatus().state());
        String reason = after.getSyncMvStatus().reason();
        assertFalse(reason.contains("secret_literal"), reason);
        assertFalse(reason.contains("missing + 1"), reason);
        assertFalse(reason.contains(statement), reason);
        assertNull(column(after, "mv_x").getDefineExpr());
        assertNull(after.getWhereClause());
        assertFalse(after.isSyncMvUsable());
    }

    @Test
    public void testSharedNameWithUnresolvableMvRejected() throws Exception {
        OlapTable table = table("t", "(k INT, v INT) DUPLICATE KEY(k)");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m1 AS SELECT k, v + 1 AS x FROM t");
        makeUnresolvable(table, "m1", "CREATE MATERIALIZED VIEW m1 AS SELECT k, missing + 1 AS x FROM t");
        assertNull(column(mv(table, "m1"), "mv_x").getDefineExpr());

        for (String select : List.of("SELECT k, v + 2 AS x FROM t", "SELECT k, v + 1 AS x FROM t",
                "SELECT k, v + 2 AS X FROM t")) {
            Exception failure = assertThrows(Exception.class,
                    () -> sr.withMaterializedView("CREATE MATERIALIZED VIEW m2 AS " + select), select);
            assertTrue(failure.getMessage().contains("has already existed"), failure.getMessage());
            assertFalse(table.hasMaterializedIndex("m2"));
        }
    }

    @Test
    public void testPlainRollupUnaffected() throws Exception {
        sr.withTable("CREATE TABLE t (k INT, v INT, w INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "ROLLUP (r1(k, v)) PROPERTIES('replication_num'='1')");
        OlapTable table = (OlapTable) db(DB).getTable("t");
        sr.withRollup("ALTER TABLE t ADD ROLLUP r2(k, w)");

        for (String rollup : List.of("r1", "r2")) {
            MaterializedIndexMeta meta = mv(table, rollup);
            assertFalse(meta.isSyncMaterializedView());
            assertNull(meta.getSyncMvStatus());
            assertTrue(meta.isSyncMvUsable());
            assertTrue(UtFrameUtils.getFragmentPlan(ctx, "SELECT * FROM " + rollup + " [_SYNC_MV_]")
                    .contains("rollup: " + rollup));
        }
        ShowResultSet show = ShowExecutor.execute((ShowStmt) UtFrameUtils.parseStmtWithNewParser(
                "SHOW MATERIALIZED VIEWS", ctx), ctx);
        int active = indexOf(show, "is_active");
        Map<String, String> activeByName = show.getResultRows().stream()
                .collect(Collectors.toMap(row -> row.get(indexOf(show, "name")), row -> row.get(active)));
        assertEquals("true", activeByName.get("r1"));
        assertEquals("true", activeByName.get("r2"));
        assertDoesNotThrow(table::checkSyncMvsWritable);

        OlapTable reloaded = reload(table);
        assertNull(mv(reloaded, "r1").getSyncMvStatus());
        assertDoesNotThrow(reloaded::checkSyncMvsWritable);
    }

    @Test
    public void testUnresolvedMetaUnavailable() throws Exception {
        OlapTable table = table("t", "(k INT, v INT) DUPLICATE KEY(k)");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k, v + 1 AS x FROM t");

        OlapTable image = imageCopy(table);

        MaterializedIndexMeta meta = mv(image, "m");
        assertTrue(meta.isSyncMaterializedView());
        assertNull(meta.getSyncMvStatus());
        assertFalse(meta.isSyncMvUsable());
        SemanticException failure = assertThrows(SemanticException.class, image::checkSyncMvsWritable);
        assertEquals("Cannot load into table t: synchronous materialized view m is unresolvable: not resolved. "
                + "Drop the materialized view to resume loading.", failure.getDetailMsg());

        image.onReload();
        assertTrue(mv(image, "m").isSyncMvUsable());
        assertDoesNotThrow(image::checkSyncMvsWritable);
    }

    @Test
    public void testRecordedTypeChange() throws Exception {
        OlapTable table = table("t", "(k INT, d DECIMAL(10, 4)) DUPLICATE KEY(k)");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k, round(d, 2) AS r FROM t");
        MaterializedIndexMeta meta = mv(table, "m");
        meta.setSyncMvRecord(new SyncMvDefinitionRecord(meta.getSyncMvRecord().getSqlMode(), Map.of("mv_r", "DOUBLE")));

        table.resolveSyncMvDefinitions();

        MaterializedIndexMeta after = mv(table, "m");
        assertEquals(SyncMvState.DEFINITION_CHANGED, after.getSyncMvStatus().state());
        String reason = after.getSyncMvStatus().reason();
        Expr expr = column(after, "mv_r").getDefineExpr();
        assertNotNull(expr);
        assertTrue(reason.contains("mv_r"), reason);
        assertTrue(reason.contains("DOUBLE"), reason);
        assertTrue(reason.contains(SyncMvDefinitionRecord.recordedType(expr.getType())), reason);
        assertFalse(after.isSyncMvUsable());
    }

    @Test
    public void testHiddenColumnDefinitionChanged() throws Exception {
        OlapTable table = table("t", "(k INT, v INT, mv_x BIGINT) DUPLICATE KEY(k)");
        long mvId = 100;
        registerSyncMv(db(DB), table, mvId, "m", "CREATE MATERIALIZED VIEW m AS SELECT k, v + 1 AS x FROM t",
                new Column("mv_x", IntegerType.BIGINT));

        table.resolveSyncMvDefinitions();

        MaterializedIndexMeta after = table.getIndexMetaByMetaId(mvId);
        assertEquals(SyncMvState.DEFINITION_CHANGED, after.getSyncMvStatus().state());
        assertTrue(after.getSyncMvStatus().reason().contains("mv_x"), after.getSyncMvStatus().reason());
        assertNull(column(after, "mv_x").getDefineExpr());
    }

    @Test
    public void testRecordedHiddenColumnDefinitionChanged() throws Exception {
        OlapTable table = table("t", "(k INT, v INT, mv_x BIGINT) DUPLICATE KEY(k)");
        long mvId = 100;
        registerSyncMv(db(DB), table, mvId, "m", "CREATE MATERIALIZED VIEW m AS SELECT k, v + 1 AS x FROM t",
                new Column("mv_x", IntegerType.BIGINT));
        table.getIndexMetaByMetaId(mvId).setSyncMvRecord(
                new SyncMvDefinitionRecord(SqlModeHelper.MODE_DEFAULT, Map.of("mv_x", "BIGINT")));

        table.resolveSyncMvDefinitions();

        MaterializedIndexMeta after = table.getIndexMetaByMetaId(mvId);
        assertEquals(SyncMvState.DEFINITION_CHANGED, after.getSyncMvStatus().state());
        assertTrue(after.getSyncMvStatus().reason().contains("hidden"), after.getSyncMvStatus().reason());
        assertDoesNotThrow(table::checkSyncMvsWritable);
    }

    @Test
    public void testSharedNameUnderOtherSqlModeRejected() throws Exception {
        OlapTable table = table("t", "(k INT, v INT) DUPLICATE KEY(k)");
        boolean udfEnabled = Config.enable_udf;
        sr.withFunction("CREATE FUNCTION f_mode(x INT) RETURNS CAST(x * 0.29 AS BIGINT)");
        Config.enable_udf = true;
        try {
            assertSharedNameRejectedUnderOtherSqlMode(table, Map.of("x", "CAST(v * 0.29 AS BIGINT)", "y", "f_mode(v)"));
        } finally {
            Config.enable_udf = udfEnabled;
        }
    }

    private static void assertSharedNameRejectedUnderOtherSqlMode(OlapTable table, Map<String, String> items)
            throws Exception {
        for (Map.Entry<String, String> item : items.entrySet()) {
            String select = "SELECT k, " + item.getValue() + " AS " + item.getKey() + " FROM t";
            sr.withMaterializedView("CREATE MATERIALIZED VIEW m_" + item.getKey() + "1 AS " + select);
            long sqlMode = ctx.getSessionVariable().getSqlMode();
            ctx.getSessionVariable().setSqlMode(SqlModeHelper.MODE_DOUBLE_LITERAL);
            try {
                // Same text, but 0.29 is a DOUBLE here: the two views would compute the column differently.
                Exception failure = assertThrows(Exception.class, () -> sr.withMaterializedView(
                        "CREATE MATERIALIZED VIEW m_" + item.getKey() + "2 AS " + select), select);
                assertTrue(failure.getMessage().contains("has already existed"), failure.getMessage());
            } finally {
                ctx.getSessionVariable().setSqlMode(sqlMode);
            }
            assertFalse(table.hasMaterializedIndex("m_" + item.getKey() + "2"));
        }
    }

    @Test
    public void testStructFieldProjectionIsDerived() throws Exception {
        OlapTable table = table("t", "(k INT, st STRUCT<a INT, b INT> NOT NULL) DUPLICATE KEY(k)");
        Exception failure = assertThrows(Exception.class,
                () -> sr.withMaterializedView("CREATE MATERIALIZED VIEW m0 AS SELECT k, st.a FROM t"));
        assertTrue(failure.getMessage().contains("should have an alias"), failure.getMessage());

        failure = assertThrows(Exception.class, () -> sr.withMaterializedView(
                "CREATE MATERIALIZED VIEW m0 AS SELECT k, sum(st.a) FROM t GROUP BY k"));
        assertTrue(failure.getMessage().contains("should have an alias"), failure.getMessage());
        failure = assertThrows(Exception.class, () -> sr.withMaterializedView(
                "CREATE MATERIALIZED VIEW m0 AS SELECT st.a AS sa, sum(k) AS sk FROM t GROUP BY st.a ORDER BY st.a"));
        assertTrue(failure.getMessage().contains("must be original column without calculation"),
                failure.getMessage());

        sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k, st.a AS sa, st.a + 1 AS sb FROM t");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW ma AS SELECT k, sum(st.a) AS s FROM t GROUP BY k");
        assertTrue(table.getFullSchema().stream().anyMatch(column -> column.getName().equals("mv_sa")));
        assertNotNull(column(mv(table, "ma"), "mv_s"));
        // A field of a NOT NULL struct can still be NULL.
        assertTrue(column(mv(table, "m"), "mv_sa").isAllowNull());
        assertTrue(column(mv(table, "m"), "mv_sb").isAllowNull());
        // Queries on the base table still read the field by its name.
        for (String query : List.of("SELECT st.a FROM t", "SELECT k FROM t WHERE st.a > 0",
                "SELECT st.a, count(*) FROM t GROUP BY st.a")) {
            assertFalse(UtFrameUtils.getFragmentPlan(ctx, query).isEmpty(), query);
        }
    }

    @Test
    public void testAliasNamedLikeHiddenColumnRejected() throws Exception {
        table("th", "(k INT, v INT, w INT) DUPLICATE KEY(k)");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m1 AS SELECT k, v + 1 AS x FROM th");
        // The statement reads mv_x of m1, the derived definition the alias, that is w.
        Exception failure = assertThrows(Exception.class, () -> sr.withMaterializedView(
                "CREATE MATERIALIZED VIEW m2 AS SELECT k, w AS mv_x, mv_x + 100 AS y FROM th"));
        assertTrue(failure.getMessage().contains("definition derived from the statement reads [w]"),
                failure.getMessage());

        // The column of m3 aliased `st.a` is named like the struct field mv_st.a.
        table("tf", "(k INT, v INT, mv_st STRUCT<a BIGINT, b INT>) DUPLICATE KEY(k)");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m3 AS SELECT k, v + 1 AS `st.a` FROM tf");
        failure = assertThrows(Exception.class, () -> sr.withMaterializedView(
                "CREATE MATERIALIZED VIEW m4 AS SELECT k, mv_st.a AS `mv_st.a`, `mv_st.a` + 100 AS y FROM tf"));
        assertTrue(failure.getMessage().contains("definition derived from the statement reads [struct field mv_st.a]"),
                failure.getMessage());
    }

    @Test
    public void testSharedNameNeedsOneSlot() throws Exception {
        OlapTable table = table("t", "(k INT, st STRUCT<a INT, b INT>) DUPLICATE KEY(k)");
        List<String> projection = List.of("SELECT k, st.a AS amount FROM t", "SELECT k, st.a AS AMOUNT FROM t");
        String sum = "SELECT k, sum(st.a) AS amount FROM t GROUP BY k";
        String max = "SELECT k, max(st.a) AS amount FROM t GROUP BY k";
        // SUM stores BIGINT and the projection INT; another spelling would not find the shared slot.
        for (List<String> pair : List.of(List.of(projection.get(0), sum), List.of(sum, projection.get(0)),
                List.of(max, projection.get(1)))) {
            sr.withMaterializedView("CREATE MATERIALIZED VIEW m1 AS " + pair.get(0));
            Exception failure = assertThrows(Exception.class,
                    () -> sr.withMaterializedView("CREATE MATERIALIZED VIEW m2 AS " + pair.get(1)), pair.toString());
            assertTrue(failure.getMessage().contains("has already existed"), failure.getMessage());
            sr.dropMaterializedView("m1");
        }
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m1 AS " + projection.get(0));
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m2 AS " + max);
        assertTrue(table.hasMaterializedIndex("m2"));

        // Expressions compared without case still differ in their string literals.
        table("ts", "(k INT, s VARCHAR(10)) DUPLICATE KEY(k)");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW ms1 AS SELECT k, concat(s, 'A') AS tag FROM ts");
        Exception failure = assertThrows(Exception.class, () -> sr.withMaterializedView(
                "CREATE MATERIALIZED VIEW ms2 AS SELECT k, concat(s, 'a') AS tag FROM ts"));
        assertTrue(failure.getMessage().contains("has already existed"), failure.getMessage());
    }

    @Test
    public void testGeneratedNamesDifferingInCaseRejected() throws Exception {
        OlapTable table = table("t", "(k INT, v INT, w INT) DUPLICATE KEY(k)");
        Exception failure = assertThrows(Exception.class, () -> sr.withMaterializedView(
                "CREATE MATERIALIZED VIEW m AS SELECT k, v + 1 AS x, w + 2 AS X FROM t"));
        assertTrue(failure.getMessage().contains("Duplicate column name"), failure.getMessage());
        assertFalse(table.hasMaterializedIndex("m"));
    }

    @Test
    public void testMissingColumnUnresolvableDespiteHiddenColumn() throws Exception {
        OlapTable table = table("t", "(k INT, v INT, mv_x BIGINT) DUPLICATE KEY(k)");
        long mvId = 100;
        registerSyncMv(db(DB), table, mvId, "m", "CREATE MATERIALIZED VIEW m AS SELECT k, v + 1 AS x FROM t",
                new Column("mv_x", IntegerType.BIGINT), new Column("mv_y", IntegerType.BIGINT));
        // With a record the statement is taken as it is, so mv_y is left without a definition.
        table.getIndexMetaByMetaId(mvId).setSyncMvRecord(new SyncMvDefinitionRecord(SqlModeHelper.MODE_DEFAULT, Map.of()));

        table.resolveSyncMvDefinitions();

        MaterializedIndexMeta after = table.getIndexMetaByMetaId(mvId);
        assertEquals(SyncMvState.UNRESOLVABLE, after.getSyncMvStatus().state());
        assertTrue(after.getSyncMvStatus().reason().contains("mv_y"), after.getSyncMvStatus().reason());
        assertThrows(SemanticException.class, table::checkSyncMvsWritable);
    }

    @Test
    public void testShadowIndexReasonsNameColumnsWithoutPrefix() throws Exception {
        OlapTable table = table("t", "(k INT, v INT, mv_x BIGINT) DUPLICATE KEY(k)");
        String prefix = SchemaChangeHandler.SHADOW_NAME_PREFIX;
        String statement = "CREATE MATERIALIZED VIEW m AS SELECT k, v + 1 AS x, v + 2 AS z FROM t";
        registerSyncMv(db(DB), table, 100, prefix + "m_hidden", statement,
                new Column(prefix + "mv_x", IntegerType.BIGINT));
        registerSyncMv(db(DB), table, 101, prefix + "m_missing", statement,
                new Column(prefix + "mv_y", IntegerType.BIGINT));
        registerSyncMv(db(DB), table, 102, prefix + "m_type", statement,
                new Column(prefix + "mv_z", IntegerType.BIGINT));
        table.getIndexMetaByMetaId(101).setSyncMvRecord(new SyncMvDefinitionRecord(SqlModeHelper.MODE_DEFAULT, Map.of()));
        table.getIndexMetaByMetaId(102).setSyncMvRecord(
                new SyncMvDefinitionRecord(SqlModeHelper.MODE_DEFAULT, Map.of("mv_z", "INT")));

        table.resolveSyncMvDefinitions();

        Map<Long, String> columns = Map.of(100L, "mv_x", 101L, "mv_y", 102L, "mv_z");
        Map<Long, SyncMvState> states = Map.of(100L, SyncMvState.DEFINITION_CHANGED, 101L, SyncMvState.UNRESOLVABLE,
                102L, SyncMvState.DEFINITION_CHANGED);
        for (long mvId : List.of(100L, 101L, 102L)) {
            MaterializedIndexMeta.SyncMvStatus status = table.getIndexMetaByMetaId(mvId).getSyncMvStatus();
            assertEquals(states.get(mvId), status.state(), status.reason());
            assertTrue(status.reason().contains("column " + columns.get(mvId)), status.reason());
            assertFalse(status.reason().contains(prefix), status.reason());
        }
    }

    @Test
    public void testAggStateMismatchUnresolvable() throws Exception {
        OlapTable table = table("t", "(k INT, v INT, w DOUBLE) DUPLICATE KEY(k)");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k, avg_union(avg_state(v)) AS a FROM t GROUP BY k");
        assertEquals(SyncMvState.NORMAL, mv(table, "m").getSyncMvStatus().state());
        assertNotNull(column(mv(table, "m"), "mv_a").getAggStateDesc());
        // The statement now gives the state of avg over DOUBLE, while the stored column holds avg over INT.
        makeUnresolvable(table, "m",
                "CREATE MATERIALIZED VIEW m AS SELECT k, avg_union(avg_state(w)) AS a FROM t GROUP BY k");

        MaterializedIndexMeta after = mv(table, "m");
        assertEquals(SyncMvState.UNRESOLVABLE, after.getSyncMvStatus().state());
        assertTrue(after.getSyncMvStatus().reason().contains("aggregate state"), after.getSyncMvStatus().reason());
        assertNull(column(after, "mv_a").getDefineExpr());
    }

    @Test
    public void testResolveReplacesMetaObject() throws Exception {
        OlapTable table = table("t", "(k INT, v INT) DUPLICATE KEY(k)");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k, v + 1 AS x FROM t WHERE v > 0");
        long mvId = table.getIndexMetaIdByName("m");
        OlapTable snapshot = new OlapTable();
        Locker locker = new Locker();
        locker.lockTableWithIntensiveDbLock(db(DB).getId(), table.getId(), LockType.READ);
        try {
            table.copyOnlyForQuery(snapshot);
        } finally {
            locker.unLockTableWithIntensiveDbLock(db(DB).getId(), table.getId(), LockType.READ);
        }
        MaterializedIndexMeta snapshotMeta = snapshot.getIndexMetaByMetaId(mvId);
        List<Column> schema = snapshotMeta.getSchema();
        List<Column> columns = new ArrayList<>(schema);
        List<Expr> exprs = columns.stream().map(Column::getDefineExpr).collect(Collectors.toList());
        Expr where = snapshotMeta.getWhereClause();

        table.resolveSyncMvDefinitions();

        assertSame(snapshotMeta, snapshot.getIndexMetaByMetaId(mvId));
        assertSame(schema, snapshotMeta.getSchema());
        assertEquals(columns, snapshotMeta.getSchema());
        for (int i = 0; i < columns.size(); i++) {
            assertSame(columns.get(i), snapshotMeta.getSchema().get(i));
            assertSame(exprs.get(i), snapshotMeta.getSchema().get(i).getDefineExpr());
        }
        assertSame(where, snapshotMeta.getWhereClause());
        assertNotSame(snapshotMeta, table.getIndexMetaByMetaId(mvId));
        assertNotSame(column(snapshotMeta, "mv_x"), column(table.getIndexMetaByMetaId(mvId), "mv_x"));
    }

    @Test
    public void testDropProjectedColumnSurvivesReload() throws Exception {
        OlapTable table = table("t", "(k INT, w INT, v INT) DUPLICATE KEY(k)", "'fast_schema_evolution'='false'");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k, w, v + 1 AS x FROM t");

        sr.alterTable("ALTER TABLE t DROP COLUMN w");
        runToFinished(schemaChangeJob(table));

        OlapTable reloaded = reload(table);
        MaterializedIndexMeta after = mv(reloaded, "m");
        assertNull(reloaded.getBaseColumn("w"));
        assertEquals(SyncMvState.NORMAL, after.getSyncMvStatus().state());
        assertNotNull(column(after, "mv_x").getDefineExpr());
    }

    @Test
    public void testShadowBindsToBaseShadowAndVisibleUntouched() throws Exception {
        for (boolean reverse : List.of(false, true)) {
            String name = reverse ? "t_reverse" : "t";
            OlapTable table = table(name, "(k INT, v INT) DUPLICATE KEY(k)");
            sr.withMaterializedView("CREATE MATERIALIZED VIEW m_" + name + " AS SELECT k, v, v + 1 AS x FROM " + name);

            sr.alterTable("ALTER TABLE " + name + " MODIFY COLUMN v BIGINT");
            SchemaChangeJobV2 job = (SchemaChangeJobV2) schemaChangeJob(table);
            if (reverse) {
                Map<Long, Long> shadowToOrigin = Deencapsulation.getField(job, "indexMetaIdMap");
                List<Map.Entry<Long, Long>> entries = new ArrayList<>(shadowToOrigin.entrySet());
                Collections.reverse(entries);
                Map<Long, Long> reversed = new LinkedHashMap<>();
                entries.forEach(entry -> reversed.put(entry.getKey(), entry.getValue()));
                Deencapsulation.setField(job, "indexMetaIdMap", reversed);
            }
            Deencapsulation.invoke(job, "runPendingJob");
            assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());

            MaterializedIndexMeta shadow = mv(table, SchemaChangeHandler.SHADOW_NAME_PREFIX + "m_" + name);
            assertEquals(SyncMvState.NORMAL, shadow.getSyncMvStatus().state());
            assertEquals(IntegerType.BIGINT, slotType(column(shadow, "mv_x").getDefineExpr()));
            Column visible = column(mv(table, "m_" + name), "mv_x");
            assertEquals(IntegerType.INT, slotType(visible.getDefineExpr()));
            assertNotSame(visible, column(shadow, "mv_x"));

            if (reverse) {
                assertTrue(job.cancel("test"));
                MaterializedIndexMeta afterCancel = mv(table, "m_" + name);
                assertEquals(SyncMvState.NORMAL, afterCancel.getSyncMvStatus().state());
                assertEquals(IntegerType.INT, slotType(column(afterCancel, "mv_x").getDefineExpr()));
            } else {
                runToFinished(job);
                MaterializedIndexMeta finished = mv(table, "m_" + name);
                assertEquals(SyncMvState.NORMAL, finished.getSyncMvStatus().state());
                assertEquals(IntegerType.BIGINT, slotType(column(finished, "mv_x").getDefineExpr()));
            }
        }
    }

    @Test
    public void testBaseOnlyChangeRebindsOnReplay() throws Exception {
        OlapTable table = table("t", "(k INT, v INT) DUPLICATE KEY(k)");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k, v + 1 AS x FROM t");
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        state.getLocalMetastore().save(image.getImageWriter());

        sr.alterTable("ALTER TABLE t MODIFY COLUMN v BIGINT");
        AlterJobV2 job = schemaChangeJob(table);
        assertFalse(table.hasMaterializedIndex(SchemaChangeHandler.SHADOW_NAME_PREFIX + "m"));
        runToFinished(job);
        assertEquals(IntegerType.BIGINT, slotType(column(mv(table, "m"), "mv_x").getDefineExpr()));

        LocalMetastore follower = new LocalMetastore(state, null, null);
        SRMetaBlockReader reader = new SRMetaBlockReaderV2(image.getJsonReader());
        follower.load(reader);
        reader.close();
        OlapTable followerTable = (OlapTable) follower.getTable(DB, "t");
        followerTable.onReload();
        assertEquals(IntegerType.INT, slotType(column(mv(followerTable, "m"), "mv_x").getDefineExpr()));
        SchemaChangeHandler followerHandler = new SchemaChangeHandler();
        LocalMetastore leader = state.getLocalMetastore();
        try {
            state.setLocalMetastore(follower);
            for (JournalEntity entity : UtFrameUtils.PseudoJournalReplayer.drainFollowerJournal()) {
                if (entity.opCode() == OperationType.OP_ALTER_JOB_V2
                        && ((AlterJobV2) entity.data()).getJobId() == job.getJobId()) {
                    followerHandler.replayAlterJobV2((AlterJobV2) entity.data());
                }
            }
        } finally {
            state.setLocalMetastore(leader);
        }
        assertEquals(AlterJobV2.JobState.FINISHED, followerHandler.getAlterJobsV2().get(job.getJobId()).getJobState());
        MaterializedIndexMeta replayed = mv(followerTable, "m");
        assertEquals(SyncMvState.NORMAL, replayed.getSyncMvStatus().state());
        assertEquals(IntegerType.BIGINT, slotType(column(replayed, "mv_x").getDefineExpr()));
    }

    @Test
    public void testFastSchemaEvolutionKeepsDefinition() throws Exception {
        OlapTable table = table("t", "(k1 INT, k2 INT, k3 INT, w INT, v INT) DUPLICATE KEY(k1, k2, k3)",
                "'fast_schema_evolution'='true'", "k1");
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k1, k2, k3, w, v + 1 AS x FROM t");
        long mvId = table.getIndexMetaIdByName("m");
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        state.getLocalMetastore().save(image.getImageWriter());

        sr.alterTable("ALTER TABLE t DROP COLUMN w");

        assertTrue(state.getSchemaChangeHandler().getUnfinishedAlterJobV2ByTableId(table.getId()).isEmpty());
        TableColumnAlterInfo info = (TableColumnAlterInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_FAST_ALTER_TABLE_COLUMNS);
        assertTrue(info.getIndexSchemaMap().get(mvId).stream().anyMatch(column -> column.getName().equals("mv_x")));
        assertNotNull(column(mv(table, "m"), "mv_x").getDefineExpr());
        assertEquals(SyncMvState.NORMAL, mv(table, "m").getSyncMvStatus().state());

        LocalMetastore follower = new LocalMetastore(state, null, null);
        SRMetaBlockReader reader = new SRMetaBlockReaderV2(image.getJsonReader());
        follower.load(reader);
        reader.close();
        OlapTable followerTable = (OlapTable) follower.getTable(DB, "t");
        followerTable.onReload();
        LocalMetastore leader = state.getLocalMetastore();
        try {
            state.setLocalMetastore(follower);
            new SchemaChangeHandler().replayFastSchemaEvolutionMetaChange(info);
        } finally {
            state.setLocalMetastore(leader);
        }
        assertNull(followerTable.getBaseColumn("w"));
        MaterializedIndexMeta replayed = mv(followerTable, "m");
        assertEquals(SyncMvState.NORMAL, replayed.getSyncMvStatus().state());
        assertNotNull(column(replayed, "mv_x").getDefineExpr());
    }

    @Test
    public void testRecoverDatabaseResolves() throws Exception {
        String dbName = "sync_mv_recover";
        sr.withDatabase(dbName);
        sr.withTable("CREATE TABLE " + dbName + ".t (k INT, v INT) DUPLICATE KEY(k)" + PROPERTIES);
        sr.useDatabase(dbName);
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k, v + 1 AS x FROM t");
        long dbId = db(dbName).getId();
        long tableId = db(dbName).getTable("t").getId();
        try {
            sr.dropDatabase(dbName);
            forgetResolution((OlapTable) state.getRecycleBin().getTable(dbId, tableId));
            sr.ddl("RECOVER DATABASE " + dbName);
            assertEquals(SyncMvState.NORMAL, mv((OlapTable) db(dbName).getTable("t"), "m").getSyncMvStatus().state());

            sr.dropDatabase(dbName);
            forgetResolution((OlapTable) state.getRecycleBin().getTable(dbId, tableId));
            state.getLocalMetastore().replayRecoverDatabase(new RecoverInfo(dbId, -1, -1));
            assertEquals(SyncMvState.NORMAL, mv((OlapTable) db(dbName).getTable("t"), "m").getSyncMvStatus().state());
        } finally {
            sr.useDatabase(DB);
            sr.dropDatabase(dbName);
        }
    }

    @Test
    public void testRestoreToOtherDatabase() throws Exception {
        String source = "sync_mv_restore_src";
        String target = "sync_mv_restore_dst";
        sr.withDatabase(source).withDatabase(target).useDatabase(source);
        boolean udfEnabled = Config.enable_udf;
        sr.withFunction("CREATE FUNCTION restore_udf(INT) RETURNS INT PROPERTIES ("
                + "'symbol'='com.starrocks.udf.RestoreUdf', 'type'='StarrocksJar', 'file'='http://localhost/udf.jar')");
        Config.enable_udf = true;
        sr.withTable("CREATE TABLE " + source + ".t (k INT, v INT) DUPLICATE KEY(k)" + PROPERTIES);
        OlapTable sourceTable = (OlapTable) db(source).getTable("t");
        // Built directly: the backfill of a shared-nothing MV cannot look up a database UDF yet.
        registerSyncMv(db(source), sourceTable, 100, "m",
                "CREATE MATERIALIZED VIEW m AS SELECT k, restore_udf(v) AS x FROM t", new Column("mv_x", IntegerType.INT));
        sourceTable.resolveSyncMvDefinitions();
        assertEquals(SyncMvState.NORMAL, mv(sourceTable, "m").getSyncMvStatus().state());
        Database targetDb = db(target);
        Function function = db(source).getFunctions().get(0);
        try {
            // What the backup holds: the table and the function as serialized.
            OlapTable remote = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(sourceTable), OlapTable.class);
            BackupMeta backupMeta = new BackupMeta(List.of(remote));
            backupMeta.setFunctions(List.of(GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(function), Function.class)));
            RestoreJob job = new RestoreJob();
            job.setGlobalStateMgr(state);
            Deencapsulation.setField(job, "dbId", targetDb.getId());
            Deencapsulation.setField(job, "jobInfo", new BackupJobInfo());
            Deencapsulation.setField(job, "backupMeta", backupMeta);
            Deencapsulation.setField(job, "restoredTbls", new ArrayList<>(List.of(remote)));
            assertTrue(job.resetIdsForRestore(state, remote, targetDb, 1, new MvRestoreContext()).ok());
            Deencapsulation.invoke(job, "addRestorePartitionsAndTables", targetDb);
            Deencapsulation.invoke(job, "addRestoredFunctions", targetDb);
            Deencapsulation.invoke(job, "resolveRestoredSyncMvDefinitions", targetDb);
            assertRestoredDefinition(targetDb, (OlapTable) targetDb.getTable("t"));

            Deencapsulation.setField(job, "state", RestoreJob.RestoreJobState.DOWNLOAD);
            UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
            state.getEditLog().logRestoreJob(job, wal -> { });
            RestoreJob entry = (RestoreJob) UtFrameUtils.PseudoJournalReplayer
                    .replayNextJournal(OperationType.OP_RESTORE_JOB_V2);
            // A follower has the restored function from the journal entries before this one, not the table.
            targetDb.dropTable("t");
            entry.setGlobalStateMgr(state);
            entry.replayRun();
            assertRestoredDefinition(targetDb, (OlapTable) targetDb.getTable("t"));
        } finally {
            Config.enable_udf = udfEnabled;
            sr.useDatabase(DB);
            sr.dropDatabase(source);
            sr.dropDatabase(target);
        }
    }

    @Test
    public void testDatabaseRenameWithQualifiedFrom() throws Exception {
        String dbName = "sync_mv_rename";
        String renamed = "sync_mv_renamed";
        sr.withDatabase(dbName);
        sr.withTable("CREATE TABLE " + dbName + ".t (k INT, v INT) DUPLICATE KEY(k)" + PROPERTIES);
        sr.useDatabase(dbName);
        sr.withMaterializedView("CREATE MATERIALIZED VIEW m AS SELECT k, " + dbName + ".t.v + 1 AS x FROM " + dbName + ".t");
        try {
            sr.ddl("ALTER DATABASE " + dbName + " RENAME " + renamed);
            OlapTable table = (OlapTable) db(renamed).getTable("t");

            OlapTable reloaded = reload(db(renamed), table);

            MaterializedIndexMeta after = mv(reloaded, "m");
            assertEquals(SyncMvState.NORMAL, after.getSyncMvStatus().state(), String.valueOf(after.getSyncMvStatus()));
            assertNotNull(column(after, "mv_x").getDefineExpr());
        } finally {
            sr.useDatabase(DB);
            sr.dropDatabase(renamed);
        }
    }

    private static void assertRestoredDefinition(Database targetDb, OlapTable restored) {
        MaterializedIndexMeta meta = mv(restored, "m");
        assertEquals(targetDb.getId(), meta.getDbId());
        assertEquals(SyncMvState.NORMAL, meta.getSyncMvStatus().state(), String.valueOf(meta.getSyncMvStatus()));
        List<FunctionCallExpr> calls = new ArrayList<>();
        column(meta, "mv_x").getDefineExpr().collect(FunctionCallExpr.class, calls);
        assertEquals(1, calls.size());
        assertEquals(targetDb.getFullName(), calls.get(0).getFn().getFunctionName().getDb());
    }

    // Registers a synchronous MV of the table directly in the catalog, as CREATE leaves it once built.
    private static void registerSyncMv(Database db, OlapTable table, long mvId, String name, String statement,
                                       Column... derived) {
        List<Column> schema = new ArrayList<>();
        schema.add(new Column(table.getBaseColumn("k")));
        schema.addAll(List.of(derived));
        table.setIndexMeta(mvId, name, schema,
                0, 0, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS, new OriginStatementInfo(statement, 0));
        table.getIndexMetaByMetaId(mvId).setDbId(db.getId());
        for (PhysicalPartition physical : table.getPhysicalPartitions()) {
            physical.createRollupIndex(new MaterializedIndex(mvId, MaterializedIndex.IndexState.NORMAL));
        }
        table.rebuildFullSchema();
    }

    private static Database db(String name) {
        return state.getLocalMetastore().getDb(name);
    }

    private static OlapTable table(String name, String columns) throws Exception {
        return table(name, columns, null, "k");
    }

    private static OlapTable table(String name, String columns, String property) throws Exception {
        return table(name, columns, property, "k");
    }

    private static OlapTable table(String name, String columns, String property, String distribution)
            throws Exception {
        sr.withTable("CREATE TABLE " + name + " " + columns + " DISTRIBUTED BY HASH(" + distribution + ") BUCKETS 1 "
                + "PROPERTIES('replication_num'='1'" + (property == null ? "" : ", " + property) + ")");
        return (OlapTable) db(DB).getTable(name);
    }

    private static MaterializedIndexMeta mv(OlapTable table, String name) {
        return table.getIndexMetaByMetaId(table.getIndexMetaIdByName(name));
    }

    private static Column column(MaterializedIndexMeta meta, String name) {
        return meta.getSchema().stream().filter(column -> column.getName().equals(name)).findFirst().orElseThrow();
    }

    private static Type slotType(Expr expr) {
        List<SlotRef> slots = new ArrayList<>();
        expr.collect(SlotRef.class, slots);
        assertEquals(1, slots.size(), slots.toString());
        return slots.get(0).getType();
    }

    private static Map<String, Type> defineExprTypes(MaterializedIndexMeta meta) {
        Map<String, Type> types = new LinkedHashMap<>();
        meta.getSchema().stream().filter(column -> column.getDefineExpr() != null)
                .forEach(column -> types.put(column.getName(), column.getDefineExpr().getType()));
        return types;
    }

    private static int indexOf(ShowResultSet show, String columnName) {
        List<com.starrocks.catalog.Column> columns = show.getMetaData().getColumns();
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i).getName().equalsIgnoreCase(columnName)) {
                return i;
            }
        }
        throw new AssertionError(columnName);
    }

    // Points the MV at a statement that no longer gives its definition and resolves it again.
    private static void makeUnresolvable(OlapTable table, String mvName, String statement) {
        MaterializedIndexMeta meta = mv(table, mvName);
        meta.setSyncMvRecord(null);
        meta.setViewDefineSql(null);
        meta.setDefineStmt(new OriginStatementInfo(statement, 0));
        table.resolveSyncMvDefinitions();
    }

    // The metas a table has after it was read from an image: no derived definition and no status.
    private static void forgetResolution(OlapTable table) {
        for (MaterializedIndexMeta meta : List.copyOf(table.getIndexMetaIdToMeta().values())) {
            table.getIndexMetaIdToMeta().put(meta.getIndexMetaId(),
                    GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(meta), MaterializedIndexMeta.class));
        }
        assertNull(mv(table, "m").getSyncMvStatus());
    }

    // The table as read back from an image, registered in place of the original without being reloaded.
    private static OlapTable imageCopy(OlapTable table) {
        return imageCopy(db(DB), table);
    }

    private static OlapTable imageCopy(Database db, OlapTable table) {
        OlapTable copy = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        db.dropTable(table.getId());
        assertTrue(db.registerTableUnlocked(copy));
        return copy;
    }

    private static OlapTable reload(OlapTable table) {
        return reload(db(DB), table);
    }

    private static OlapTable reload(Database db, OlapTable table) {
        OlapTable copy = imageCopy(db, table);
        copy.onReload();
        return copy;
    }

    private static AlterJobV2 schemaChangeJob(OlapTable table) {
        List<AlterJobV2> jobs = state.getSchemaChangeHandler().getUnfinishedAlterJobV2ByTableId(table.getId());
        assertEquals(1, jobs.size());
        return jobs.get(0);
    }

    private static void runToFinished(AlterJobV2 job) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000L;
        while (!job.isDone()) {
            assertTrue(System.currentTimeMillis() < deadline, "job is still " + job.getJobState());
            job.run();
            Thread.sleep(100);
        }
        assertEquals(AlterJobV2.JobState.FINISHED, job.getJobState(), job.toString());
    }
}
