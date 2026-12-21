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

import com.google.gson.JsonObject;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.SyncMvDefinitionRecord;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.connector.hive.MockedHiveMetadata;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.QueryState;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.analyzer.CreateSyncMVStmtAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.analyzer.SyncMvResolution;
import com.starrocks.sql.ast.CreateSyncMVStmt;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.MVColumnItem;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.starrocks.catalog.SyncMvDefinitionRecord.recordedType;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** CREATE of a synchronous MV analyzes in a fixed context and hands its definition record to the job and meta. */
public class SyncMvDefinitionRecordCreateTest {
    private static final String TABLE_COLUMNS = "(k INT NOT NULL, s VARCHAR(20), d DECIMAL(10,4), v INT) DUPLICATE KEY(k) ";
    private static final String PROPERTIES = " PROPERTIES('replication_num'='1')";
    private static final String VOLUME = "sv_presign_create";

    private static ConnectContext ctx;
    private static StarRocksAssert sr;
    private static GlobalStateMgr state;
    private static Database db;
    private static boolean savedRangeDistribution;

    @BeforeAll
    public static void setup() throws Exception {
        new MockUp<MaterializedViewHandler>() {
            @Mock
            protected void runAfterLeaseValid() {
            }
        };
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        UtFrameUtils.stopBackgroundSchemaChangeHandler(60000);
        savedRangeDistribution = Config.enable_range_distribution;
        Config.enable_range_distribution = true;
        ctx = UtFrameUtils.createDefaultCtx();
        sr = new StarRocksAssert(ctx);
        sr.withDatabase("other").withDatabase("tpch").withDatabase("test").useDatabase("test");
        state = GlobalStateMgr.getCurrentState();
        db = state.getLocalMetastore().getDb("test");
        ConnectorPlanTestBase.mockHiveCatalog(ctx);

        Map<String, String> properties = new HashMap<>();
        properties.put("aws.s3.region", "us-east-1");
        properties.put("aws.s3.endpoint", "https://s3.us-east-1.amazonaws.com");
        properties.put("aws.s3.use_aws_sdk_default_behavior", "false");
        properties.put("aws.s3.use_instance_profile", "false");
        properties.put("aws.s3.access_key", "sync_mv_ak");
        properties.put("aws.s3.secret_key", "sync_mv_sk");
        boolean savedAccessCheck = Config.enable_storage_volume_access_check;
        Config.enable_storage_volume_access_check = false;
        try {
            state.getStorageVolumeMgr().createStorageVolume(VOLUME, "S3",
                    List.of("s3://sync-mv-bucket/media"), properties, Optional.of(true), "");
        } finally {
            Config.enable_storage_volume_access_check = savedAccessCheck;
        }
    }

    @AfterEach
    public void reset() {
        state.getRollupHandler().clearJobs();
        for (String dbName : List.of("test", "tpch")) {
            Database database = state.getLocalMetastore().getDb(dbName);
            for (com.starrocks.catalog.Table table : database.getTables()) {
                database.dropTable(table.getId());
            }
        }
        ctx.resetSessionVariable();
        ctx.setDatabase("test");
    }

    @AfterAll
    public static void teardown() {
        Config.enable_range_distribution = savedRangeDistribution;
    }

    private static OlapTable hashTable(String name) throws Exception {
        sr.withTable("CREATE TABLE test." + name + " " + TABLE_COLUMNS + "DISTRIBUTED BY HASH(k) BUCKETS 1" + PROPERTIES);
        return (OlapTable) db.getTable(name);
    }

    private static OlapTable rangeTable(String name) throws Exception {
        sr.withTable("CREATE TABLE test." + name + " " + TABLE_COLUMNS + "ORDER BY(k)" + PROPERTIES);
        return (OlapTable) db.getTable(name);
    }

    private static CreateSyncMVStmt analyze(String sql) {
        CreateSyncMVStmt stmt = (CreateSyncMVStmt) SqlParser.parse(sql, ctx.getSessionVariable()).get(0);
        Analyzer.analyze(stmt, ctx);
        return stmt;
    }

    private static <T extends AlterJobV2> T create(CreateSyncMVStmt stmt, OlapTable table, Class<T> jobClass)
            throws Exception {
        state.getRollupHandler().processCreateMaterializedView(stmt, db, table);
        return takeJob(table, jobClass);
    }

    private static <T extends AlterJobV2> T takeJob(OlapTable table, Class<T> jobClass) {
        MaterializedViewHandler handler = state.getRollupHandler();
        AlterJobV2 job = handler.getAlterJobsV2().values().stream()
                .filter(candidate -> candidate.getTableId() == table.getId()).findFirst().orElseThrow();
        handler.clearJobs();
        table.setState(OlapTable.OlapTableState.NORMAL);
        return assertInstanceOf(jobClass, job);
    }

    private static MVColumnItem item(CreateSyncMVStmt stmt, String name) {
        return stmt.getMVColumnItemList().stream().filter(item -> item.getName().equalsIgnoreCase(name))
                .findFirst().orElseThrow();
    }

    private static void execute(StatementBase statement) throws Exception {
        new StmtExecutor(ctx, statement).execute();
        assertNotEquals(QueryState.MysqlStateType.ERR, ctx.getState().getStateType(), ctx.getState().getErrorMessage());
    }

    private static <T extends AlterJobV2> T roundTrip(AlterJobV2 job) {
        @SuppressWarnings("unchecked")
        T copy = (T) GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(job.copyForPersist()), AlterJobV2.class);
        return copy;
    }

    private static <T extends AlterJobV2> T withoutRecord(AlterJobV2 job) {
        JsonObject json = GsonUtils.GSON.toJsonTree(job.copyForPersist(), AlterJobV2.class).getAsJsonObject();
        json.remove("syncMvRecord");
        @SuppressWarnings("unchecked")
        T copy = (T) GsonUtils.GSON.fromJson(json, AlterJobV2.class);
        return copy;
    }

    private static void assertSameRecord(SyncMvDefinitionRecord expected, SyncMvDefinitionRecord actual,
                                         String... columns) {
        assertNotNull(actual);
        assertEquals(expected.getSqlMode(), actual.getSqlMode());
        for (String column : columns) {
            assertEquals(expected.getResultType(column), actual.getResultType(column), column);
        }
    }

    // A table with no partitions, so that a shared-nothing rollup job can be built on it in a shared-data cluster.
    private static RollupJobV2 sharedNothingJob(SyncMvDefinitionRecord record) throws Exception {
        sr.withTable("CREATE TABLE test.te (k INT NOT NULL, v INT) DUPLICATE KEY(k) PARTITION BY RANGE(k) () "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1" + PROPERTIES);
        OlapTable table = (OlapTable) db.getTable("te");
        CreateSyncMVStmt stmt = analyze("CREATE MATERIALIZED VIEW te_mv AS SELECT k, v + 1 AS x FROM te");
        long baseIndexMetaId = table.getBaseIndexMetaId();
        return assertInstanceOf(RollupJobV2.class, new OlapTableRollupJobBuilder(table)
                .withJobId(state.getNextId())
                .withDbId(db.getId())
                .withTimeoutSeconds(3600)
                .withBaseIndexMetaId(baseIndexMetaId)
                .withMvIndexMetaId(state.getNextId())
                .withBaseIndexName(table.getName())
                .withMvName("te_mv")
                .withMvColumns(List.of(item(stmt, "k").toMVColumn(table), item(stmt, "mv_x").toMVColumn(table)))
                .withMvKeysType(KeysType.DUP_KEYS)
                .withOriginStmt(stmt.getOrigStmt())
                .withViewDefineSql(AstToSQLBuilder.toSQL(stmt.getQueryStatement()))
                .withSyncMvRecord(record)
                .build());
    }

    @Test
    public void testHashJobCarriesRecord() throws Exception {
        OlapTable table = hashTable("t");
        ctx.getSessionVariable().setSqlMode(SqlModeHelper.MODE_PIPES_AS_CONCAT);
        CreateSyncMVStmt stmt =
                analyze("CREATE MATERIALIZED VIEW m AS SELECT k, s || 'x' AS c, truncate(d, 2) AS tr FROM t");
        assertEquals(SqlModeHelper.MODE_PIPES_AS_CONCAT, stmt.getSqlMode());

        SyncMvDefinitionRecord record = create(stmt, table, LakeRollupJob.class).getSyncMvRecord();
        assertNotNull(record);
        assertEquals(SqlModeHelper.MODE_PIPES_AS_CONCAT, record.getSqlMode());
        assertEquals(recordedType(item(stmt, "mv_tr").getType()), record.getResultType("mv_tr"));
        assertEquals("VARCHAR", record.getResultType("mv_c"));
        assertNull(record.getResultType("k"));

        // The shared-nothing builder hands the record to its job as well.
        assertSame(record, sharedNothingJob(record).getSyncMvRecord());
    }

    @Test
    public void testParseModeRecorded() throws Exception {
        OlapTable table = hashTable("t");
        String sql = "SET sql_mode = 'PIPES_AS_CONCAT'; CREATE MATERIALIZED VIEW m2 AS SELECT k, s || 'x' AS c FROM t";
        List<StatementBase> statements = SqlParser.parse(sql, ctx.getSessionVariable());
        assertEquals(1, statements.get(1).getOrigStmt().getIdx());
        for (StatementBase statement : statements) {
            execute(statement);
        }
        assertEquals(SqlModeHelper.MODE_PIPES_AS_CONCAT, ctx.getSessionVariable().getSqlMode());
        // The CREATE was parsed before SET ran: || is OR there.
        SyncMvDefinitionRecord record = takeJob(table, LakeRollupJob.class).getSyncMvRecord();
        assertEquals(SqlModeHelper.MODE_DEFAULT, record.getSqlMode());
        assertEquals("BOOLEAN", record.getResultType("mv_c"));

        // A SET_VAR hint does not change how the lexer read ||, so the recorded mode is the base mode.
        ctx.getSessionVariable().setSqlMode(SqlModeHelper.MODE_DEFAULT);
        CreateSyncMVStmt hinted = analyze("CREATE MATERIALIZED VIEW m3 AS SELECT "
                + "/*+ SET_VAR(sql_mode='PIPES_AS_CONCAT') */ k, s FROM t WHERE s || 'x' = 'ax'");
        assertInstanceOf(CompoundPredicate.class, hinted.getWhereClause());
        LakeRollupJob job = create(hinted, table, LakeRollupJob.class);
        assertEquals(SqlModeHelper.MODE_DEFAULT, job.getSyncMvRecord().getSqlMode());
        SyncMvResolution resolution = CreateSyncMVStmtAnalyzer.resolve(
                new OriginStatementInfo(hinted.getOrigStmt().getOrigStmt(), hinted.getOrigStmt().getIdx()),
                null, job.getSyncMvRecord(), table.getBaseSchema(),
                List.of(table.getBaseColumn("k"), table.getBaseColumn("s")), "test");
        assertTrue(resolution.isResolvable(), resolution.getError());
        Expr where = resolution.getWhereClause();
        CompoundPredicate or = assertInstanceOf(CompoundPredicate.class, where);
        assertEquals(CompoundPredicate.Operator.OR, or.getOp());
    }

    @Test
    public void testCreateIgnoresSessionVariables() throws Exception {
        hashTable("t");
        String sql = "CREATE MATERIALIZED VIEW mx AS SELECT k, d * d * d * d AS x FROM test.t";
        CreateSyncMVStmt plain = analyze(sql);

        ctx.setDatabase("other");
        SessionVariable sessionVariable = ctx.getSessionVariable();
        sessionVariable.setDecimalOverflowToDouble(true);
        sessionVariable.setEnableGroupbyUseOutputAlias(true);
        CreateSyncMVStmt stmt = analyze(sql);
        assertNotEquals("DOUBLE", recordedType(item(stmt, "mv_x").getType()));
        assertEquals(recordedType(item(plain, "mv_x").getType()), recordedType(item(stmt, "mv_x").getType()));
        assertEquals(AstToSQLBuilder.toSQL(plain.getQueryStatement()), AstToSQLBuilder.toSQL(stmt.getQueryStatement()));

        assertSame(sessionVariable, ctx.getSessionVariable());
        assertTrue(ctx.getSessionVariable().isDecimalOverflowToDouble());
        assertEquals("other", ctx.getDatabase());
    }

    @Test
    public void testContextBaseRestored() throws Exception {
        hashTable("t");
        ctx.setCurrentContextBase("cb1");
        analyze("CREATE MATERIALIZED VIEW m_cb AS SELECT k, v + 1 AS x FROM test.t");
        assertEquals("cb1", ctx.getCurrentContextBase());
        assertThrows(SemanticException.class,
                () -> analyze("CREATE MATERIALIZED VIEW m_cb AS SELECT k, missing + 1 AS x FROM test.t"));
        assertEquals("cb1", ctx.getCurrentContextBase());
        assertEquals("", ctx.getDatabase());
    }

    @Test
    public void testExternalCurrentCatalogKeepsResolution() throws Exception {
        // An internal table with the name the external one has.
        sr.withTable("CREATE TABLE tpch.region (r_regionkey INT, r_name VARCHAR(25)) DUPLICATE KEY(r_regionkey) "
                + "DISTRIBUTED BY HASH(r_regionkey) BUCKETS 1" + PROPERTIES);
        ctx.setCurrentCatalog(MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME);
        ctx.setDatabase("tpch");
        try {
            SemanticException e = assertThrows(SemanticException.class,
                    () -> analyze("CREATE MATERIALIZED VIEW m_ext AS SELECT r_regionkey, r_name FROM region"));
            assertTrue(e.getMessage().contains("only support olap table"), e.getMessage());
            assertEquals(MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME, ctx.getCurrentCatalog());
        } finally {
            ctx.setCurrentCatalog("default_catalog");
        }
    }

    @Test
    public void testFunctionsResolveInTableDatabase() throws Exception {
        hashTable("t");
        boolean savedEnableUdf = Config.enable_udf;
        try {
            sr.withFunction("CREATE FUNCTION other.f1(x INT) RETURNS concat(x, 'a');");
            Config.enable_udf = true;
            ctx.setDatabase("other");
            String sql = "CREATE MATERIALIZED VIEW m_udf AS SELECT k, f1(v) AS x FROM test.t";
            SemanticException e = assertThrows(SemanticException.class, () -> analyze(sql));
            assertTrue(e.getMessage().contains("f1"), e.getMessage());

            // The function of the session database has another result type, which would fail the comparison
            // with the definition derived in the table's database.
            sr.withFunction("CREATE FUNCTION test.f1(x INT) RETURNS x + 1;");
            Config.enable_udf = true;
            ctx.setDatabase("other");
            CreateSyncMVStmt stmt = analyze(sql);
            assertEquals("BIGINT", recordedType(item(stmt, "mv_x").getType()));
            assertNotNull(item(stmt, "mv_x").getDefineExpr());
            assertEquals("other", ctx.getDatabase());
        } finally {
            Config.enable_udf = savedEnableUdf;
        }
    }

    @Test
    public void testUnsupportedFormsRejectedAtCreate() throws Exception {
        hashTable("t");
        String[][] cases = {
                {"SELECT k, v + (SELECT 1) AS x FROM t", "Subqueries are not supported"},
                {"SELECT k, v FROM t WHERE k IN (SELECT k FROM t)", "Subqueries are not supported"},
                {"SELECT k, v + @uv AS x FROM t", "Variables are not supported"},
                {"SELECT k, v + @@query_timeout AS x FROM t", "Variables are not supported"},
                {"SELECT k, get_presigned_url('" + VOLUME + "', s) AS u FROM t", "resigned"},
                {"SELECT k, inspect_table_partition_info(s) AS x FROM t", "not allowed"}};
        for (String[] testCase : cases) {
            SemanticException e = assertThrows(SemanticException.class,
                    () -> analyze("CREATE MATERIALIZED VIEW m_bad AS " + testCase[0]), testCase[0]);
            assertTrue(e.getMessage().contains(testCase[1]), e.getMessage());
        }
    }

    @Test
    public void testHashCollisionRejected() throws Exception {
        sr.withTable("CREATE TABLE test.tc (id INT, g BIGINT, v BIGINT, mv_sum_v BIGINT) DUPLICATE KEY(id) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1" + PROPERTIES);
        OlapTable table = (OlapTable) db.getTable("tc");
        CreateSyncMVStmt stmt = analyze("CREATE MATERIALIZED VIEW m_col AS SELECT g, SUM(v) FROM tc GROUP BY g");
        DdlException e = assertThrows(DdlException.class,
                () -> state.getRollupHandler().processCreateMaterializedView(stmt, db, table));
        assertTrue(e.getMessage().contains("conflicts with base column"), e.getMessage());
        assertTrue(state.getRollupHandler().getAlterJobsV2().isEmpty());
        assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
    }

    @Test
    public void testRangeJobCarriesRecord() throws Exception {
        OlapTable table = rangeTable("tr");
        assertTrue(MaterializedViewHandler.isRangeRollupRoutable(table));
        ctx.getSessionVariable().setSqlMode(SqlModeHelper.MODE_PIPES_AS_CONCAT);
        CreateSyncMVStmt stmt =
                analyze("CREATE MATERIALIZED VIEW m_range AS SELECT k, s || 'x' AS c, truncate(d, 2) AS tr FROM tr");
        SyncMvDefinitionRecord record = create(stmt, table, LakeRangeRollupJob.class).getSyncMvRecord();
        assertNotNull(record);
        assertEquals(SqlModeHelper.MODE_PIPES_AS_CONCAT, record.getSqlMode());
        assertEquals(recordedType(item(stmt, "mv_tr").getType()), record.getResultType("mv_tr"));
        assertEquals("VARCHAR", record.getResultType("mv_c"));
        assertNull(record.getResultType("k"));
    }

    @Test
    public void testRecordReachesIndexMeta() throws Exception {
        String select = " AS SELECT k, truncate(d, 2) AS tr FROM ";

        OlapTable hash = hashTable("t");
        LakeRollupJob lakeJob = create(analyze("CREATE MATERIALIZED VIEW m_lake" + select + "t"), hash,
                LakeRollupJob.class);
        lakeJob.addRollupIndexToCatalog(hash);
        MaterializedIndexMeta lakeMeta = hash.getIndexMetaByMetaId(hash.getIndexMetaIdByName("m_lake"));
        assertSame(lakeJob.getSyncMvRecord(), lakeMeta.getSyncMvRecord());
        assertSame(lakeJob.getSyncMvRecord(), lakeMeta.shallowCopy().getSyncMvRecord());

        OlapTable range = rangeTable("tr");
        LakeRangeRollupJob rangeJob = create(analyze("CREATE MATERIALIZED VIEW m_range" + select + "tr"), range,
                LakeRangeRollupJob.class);
        rangeJob.beforeShadowBuild();
        MaterializedIndexMeta candidate = Deencapsulation.getField(rangeJob, "syncMvCandidate");
        assertSame(rangeJob.getSyncMvRecord(), candidate.getSyncMvRecord());
        rangeJob.registerShadowIndexMeta(range);
        assertSame(rangeJob.getSyncMvRecord(),
                range.getIndexMetaByMetaId(rangeJob.getShadowIndexMetaId()).getSyncMvRecord());

        SyncMvDefinitionRecord record = new SyncMvDefinitionRecord(SqlModeHelper.MODE_PIPES_AS_CONCAT,
                Map.of("mv_x", "BIGINT"));
        RollupJobV2 job = sharedNothingJob(record);
        OlapTable empty = (OlapTable) db.getTable("te");
        Deencapsulation.invoke(job, "addRollupIndexToCatalog", empty);
        assertSame(record, empty.getIndexMetaByMetaId(empty.getIndexMetaIdByName("te_mv")).getSyncMvRecord());

        MaterializedIndexMeta copy = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(lakeMeta), MaterializedIndexMeta.class);
        assertSameRecord(lakeMeta.getSyncMvRecord(), copy.getSyncMvRecord(), "mv_tr", "k");
    }

    @Test
    public void testRecordSurvivesJobJournal() throws Exception {
        String select = " AS SELECT k, s || 'x' AS c, truncate(d, 2) AS tr FROM ";
        ctx.getSessionVariable().setSqlMode(SqlModeHelper.MODE_PIPES_AS_CONCAT);

        OlapTable hash = hashTable("t");
        LakeRollupJob lakeJob = create(analyze("CREATE MATERIALIZED VIEW m_lake" + select + "t"), hash,
                LakeRollupJob.class);
        LakeRollupJob lakeCopy = roundTrip(lakeJob);
        assertSameRecord(lakeJob.getSyncMvRecord(), lakeCopy.getSyncMvRecord(), "mv_c", "mv_tr", "k");
        LakeRollupJob lakeReplayed = withoutRecord(lakeJob);
        assertNull(lakeReplayed.getSyncMvRecord());
        lakeReplayed.replay(lakeCopy);
        assertSame(lakeCopy.getSyncMvRecord(), lakeReplayed.getSyncMvRecord());
        hash.setState(OlapTable.OlapTableState.NORMAL);

        OlapTable range = rangeTable("tr");
        LakeRangeRollupJob rangeJob = create(analyze("CREATE MATERIALIZED VIEW m_range" + select + "tr"), range,
                LakeRangeRollupJob.class);
        LakeRangeRollupJob rangeCopy = roundTrip(rangeJob);
        assertSameRecord(rangeJob.getSyncMvRecord(), rangeCopy.getSyncMvRecord(), "mv_c", "mv_tr", "k");
        LakeRangeRollupJob rangeReplayed = withoutRecord(rangeJob);
        assertNull(rangeReplayed.getSyncMvRecord());
        rangeReplayed.replay(rangeCopy);
        assertSame(rangeCopy.getSyncMvRecord(), rangeReplayed.getSyncMvRecord());
        range.setState(OlapTable.OlapTableState.NORMAL);

        SyncMvDefinitionRecord record = new SyncMvDefinitionRecord(SqlModeHelper.MODE_PIPES_AS_CONCAT,
                Map.of("mv_x", "BIGINT"));
        RollupJobV2 job = sharedNothingJob(record);
        assertSameRecord(record, this.<RollupJobV2>roundTrip(job).getSyncMvRecord(), "mv_x");
    }
}
