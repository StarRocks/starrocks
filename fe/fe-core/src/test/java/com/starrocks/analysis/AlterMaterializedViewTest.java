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

package com.starrocks.analysis;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.gson.JsonObject;
import com.starrocks.alter.AlterJobMgr;
import com.starrocks.alter.AlterMVJobExecutor;
import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.constraint.UniqueConstraint;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.MaterializedViewExceptions;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.persist.AlterMaterializedViewStatusLog;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.WALApplier;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.qe.ShowMaterializedViewStatus;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.MVActiveChecker;
import com.starrocks.scheduler.MVTaskRunProcessor;
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskManager;
import com.starrocks.scheduler.TaskRunManager;
import com.starrocks.scheduler.mv.MVRefreshSchemaChecker;
import com.starrocks.scheduler.persist.TaskRunStatus;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.AnalyzeTestUtil;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AddMVColumnClause;
import com.starrocks.sql.ast.AlterMaterializedViewStatusClause;
import com.starrocks.sql.ast.AlterMaterializedViewStmt;
import com.starrocks.sql.ast.AlterTableClause;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.RefreshSchemeClause;
import com.starrocks.sql.ast.ReorderColumnsClause;
import com.starrocks.sql.ast.SyncRefreshSchemeDesc;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MVTestBase;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.utframe.LockProbe;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertThrows;

public class AlterMaterializedViewTest extends MVTestBase  {
    private static GlobalStateMgr currentState;

    // Unparsable, rejected by the variable's own check, read-only, global-only.
    private static final List<Map.Entry<String, String>> SESSION_VALUES_A_REFRESH_SKIPS = List.of(
            Map.entry("enable_spill", "abc"), Map.entry("enable_spill", ""), Map.entry("enable_spill", "yes"),
            Map.entry("pipeline_dop", "abc"), Map.entry("pipeline_dop", ""), Map.entry("pipeline_dop", "1.5"),
            Map.entry("insert_max_filter_ratio", "2"), Map.entry("insert_max_filter_ratio", "-1"),
            Map.entry("version", "1.0"), Map.entry("query_cache_size", "1024"));

    @BeforeAll
    public static void beforeClass() throws Exception {
        AnalyzeTestUtil.init();
        connectContext = AnalyzeTestUtil.getConnectContext();
        UtFrameUtils.setDefaultConfigForAsyncMVTest(connectContext);
        starRocksAssert = AnalyzeTestUtil.getStarRocksAssert();
        currentState = GlobalStateMgr.getCurrentState();
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv1\n" +
                "                DISTRIBUTED BY HASH(v1) BUCKETS 10\n" +
                "                PROPERTIES(\n" +
                "                    \"replication_num\" = \"1\"\n" +
                "                )\n" +
                "                as  select v1, count(v2) as count_c2, sum(v3) as sum_c3\n" +
                "                from t0 group by v1;\n");
    }

    @BeforeEach
    public void before() throws Exception {
        super.before();
        connectContext.setThreadLocalInfo();
    }

    @Test
    public void testRename() throws Exception {
        MaterializedView mv1 = starRocksAssert.getMv("test", "mv1");
        String taskDefinition = mv1.getTaskDefinition();
        starRocksAssert.ddl("alter materialized view mv1 rename mv2;");
        MaterializedView mv2 = starRocksAssert.getMv("test", "mv2");
        Assertions.assertEquals("insert overwrite `mv2` " +
                "SELECT `test`.`t0`.`v1`, count(`test`.`t0`.`v2`) AS `count_c2`, sum(`test`.`t0`.`v3`) AS `sum_c3`\n" +
                "FROM `test`.`t0`\n" +
                "GROUP BY `test`.`t0`.`v1`", mv2.getTaskDefinition());

        starRocksAssert.ddl("alter materialized view mv2 rename mv1;");
        mv1 = starRocksAssert.getMv("test", "mv1");
        Assertions.assertEquals(taskDefinition, mv1.getTaskDefinition());
    }

    @Test
    public void testZstdCompressionColumnsRoundTripThroughMvDdl() throws Exception {
        // ALTER TABLE <mv> SET ("zstd_compression_columns" = ...) is accepted on a view and rewrites
        // its tablets, so the view's DDL has to carry the property AND the CREATE path has to consume
        // it -- an emitted DDL that CREATE MATERIALIZED VIEW rejects as an unknown property is worse
        // than not emitting it. A JSON column cannot be a key, so it is a value column (the only kind
        // this property accepts) without depending on how the view derives its key columns.
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv_zstd\n" +
                "                DISTRIBUTED BY HASH(tc) BUCKETS 1\n" +
                "                PROPERTIES(\"replication_num\" = \"1\",\n" +
                "                           \"" + PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS
                + "\" = \"j:256k\")\n" +
                "                as select tc, parse_json(ta) as j from tall;\n");
        try {
            MaterializedView mv = starRocksAssert.getMv("test", "mv_zstd");
            Column column = mv.getColumn("j");
            Assertions.assertNotNull(column);
            Assertions.assertFalse(column.isKey(), "j must be a value column for this test");
            Assertions.assertEquals(Sets.newHashSet("j"), mv.getZstdCompressionColumnNames());
            Assertions.assertEquals(ImmutableMap.of(column.getColumnId(), 262144),
                    mv.getZstdCompressionPageSizes());

            String ddl = mv.getMaterializedViewDdlStmt(false);
            Assertions.assertTrue(ddl.contains("\"" + PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS
                    + "\" = \"j:262144\""), ddl);

            // And that emitted DDL runs again, which is the whole point of echoing it.
            starRocksAssert.withMaterializedView(ddl.replace("mv_zstd", "mv_zstd_replay"));
            try {
                MaterializedView replayed = starRocksAssert.getMv("test", "mv_zstd_replay");
                Assertions.assertEquals(Sets.newHashSet("j"), replayed.getZstdCompressionColumnNames());
                Assertions.assertEquals(ImmutableMap.of(replayed.getColumn("j").getColumnId(), 262144),
                        replayed.getZstdCompressionPageSizes());
            } finally {
                starRocksAssert.dropMaterializedView("mv_zstd_replay");
            }
        } finally {
            starRocksAssert.dropMaterializedView("mv_zstd");
        }
    }

    @Test
    public void testRenameSameName() {
        assertThrows(AnalysisException.class, () -> {
            String alterMvSql = "alter materialized view mv1 rename mv1;";
            UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
        });
    }

    @Test
    public void testAlterSyncRefresh() {
        assertThrows(AnalysisException.class, () -> {
            String alterMvSql = "alter materialized view mv1 refresh sync";
            AlterMaterializedViewStmt alterMvStmt =
                    (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
            RefreshSchemeClause refreshSchemeClause = (RefreshSchemeClause) alterMvStmt.getAlterTableClause();
            Assertions.assertInstanceOf(SyncRefreshSchemeDesc.class, refreshSchemeClause);
        });
    }

    @Test
    public void testAlterRefreshScheme() throws Exception {
        List<String> refreshSchemes = Lists.newArrayList(
                "ASYNC START(\"2022-05-23 00:00:00\") EVERY(INTERVAL 1 HOUR)",
                "ASYNC",
                "ASYNC START(\"2022-05-23 01:02:03\") EVERY(INTERVAL 1 DAY)",
                "ASYNC EVERY(INTERVAL 1 DAY)",
                "ASYNC",
                "MANUAL",
                "ASYNC EVERY(INTERVAL 1 DAY)",
                "MANUAL",
                "ASYNC START(\"2022-05-23 01:02:03\") EVERY(INTERVAL 1 DAY)"
        );

        String mvName = "mv1";
        MaterializedView mv = starRocksAssert.getMv("test", mvName);
        String taskDefinition = mv.getTaskDefinition();
        for (String refresh : refreshSchemes) {
            // Inputs stay spelled ASYNC on purpose: this asserts the legacy synonym still
            // parses on the ALTER path.
            String sql = String.format("alter materialized view %s refresh %s", mvName, refresh);
            starRocksAssert.ddl(sql);

            mv = starRocksAssert.getMv("test", mvName);
            String showCreateStmt = mv.getMaterializedViewDdlStmt(false);
            // SHOW CREATE always renders the preferred keyword: SCHEDULE for the EVERY form,
            // ON_CHANGE for bare ASYNC.
            String expected = refresh.startsWith("ASYNC")
                    ? refresh.replaceFirst("^ASYNC", refresh.contains("EVERY") ? "SCHEDULE" : "ON_CHANGE")
                    : refresh;
            Assertions.assertTrue(showCreateStmt.contains(expected),
                    String.format("alter to %s \nbut got \n%s", refresh, showCreateStmt));
            if (!refresh.contains("EVERY")) {
                Assertions.assertFalse(showCreateStmt.contains("START(") || showCreateStmt.contains("EVERY("),
                        String.format("alter to %s \nbut got \n%s", refresh, showCreateStmt));
            }
            Assertions.assertEquals(taskDefinition, mv.getTaskDefinition());
        }
    }

    @Test
    public void testAlterRejectsSessionPropertyValuesARefreshCannotApply() throws Exception {
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv_session_value DISTRIBUTED BY HASH(v1) "
                + "BUCKETS 1 REFRESH DEFERRED MANUAL PROPERTIES ('replication_num' = '1', 'session.enable_spill' = 'false') "
                + "AS SELECT v1, v2 FROM t0");
        try {
            Map<String, String> properties = starRocksAssert.getMv("test", "mv_session_value")
                    .getTableProperty().getProperties();
            Map<String, String> storedProperties = Maps.newHashMap(properties);
            for (Map.Entry<String, String> rejected : SESSION_VALUES_A_REFRESH_SKIPS) {
                Exception e = assertThrows(SemanticException.class, () -> starRocksAssert.alterMvProperties(
                        String.format("ALTER MATERIALIZED VIEW mv_session_value SET ('session.%s' = '%s')",
                                rejected.getKey(), rejected.getValue())));
                assertRejectsSessionValue(e, rejected);
                Assertions.assertEquals(storedProperties, properties);
            }

            for (String value : List.of("true", "FALSE", "On", "off", "1", "0")) {
                starRocksAssert.alterMvProperties(
                        "ALTER MATERIALIZED VIEW mv_session_value SET ('session.enable_spill' = '" + value + "')");
                Assertions.assertEquals(value, properties.get("session.enable_spill"));
            }
            starRocksAssert.alterMvProperties("ALTER MATERIALIZED VIEW mv_session_value SET ('session.pipeline_dop' = '4')");
            Assertions.assertEquals("4", properties.get("session.pipeline_dop"));
            starRocksAssert.alterMvProperties(
                    "ALTER MATERIALIZED VIEW mv_session_value SET ('session.insert_max_filter_ratio' = '0.5')");
            Assertions.assertEquals("0.5", properties.get("session.insert_max_filter_ratio"));
            for (String value : List.of("not_an_mv", "")) {
                starRocksAssert.alterMvProperties(
                        "ALTER MATERIALIZED VIEW mv_session_value SET ('session.query_excluding_mv_names' = '" + value + "')");
                Assertions.assertEquals(value, properties.get("session.query_excluding_mv_names"));
            }
        } finally {
            starRocksAssert.dropMaterializedView("mv_session_value");
        }
    }

    @Test
    public void testAlterRejectsNotInSubqueryIgnoreNull() throws Exception {
        for (boolean ignoreNull : List.of(true, false)) {
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv_not_in DISTRIBUTED BY HASH(v1) "
                    + "BUCKETS 1 REFRESH DEFERRED MANUAL PROPERTIES ('replication_num' = '1'"
                    + (ignoreNull ? ", 'session.enable_not_in_subquery_ignore_null' = 'true'" : "")
                    + ") AS SELECT v1, v2 FROM t0 WHERE v1 NOT IN (SELECT v2 FROM t0)");
            try {
                MaterializedView mv = starRocksAssert.getMv("test", "mv_not_in");
                Assertions.assertEquals(ignoreNull, mv.isNotInSubqueryIgnoreNull());
                Map<String, String> storedProperties = Maps.newHashMap(mv.getTableProperty().getProperties());
                for (String name : List.of("enable_not_in_subquery_ignore_null", "ENABLE_not_in_subquery_ignore_null")) {
                    String alter = "ALTER MATERIALIZED VIEW mv_not_in SET ('session." + name + "' = '%s')";
                    Exception e = assertThrows(SemanticException.class,
                            () -> starRocksAssert.alterMvProperties(String.format(alter, !ignoreNull)));
                    Assertions.assertTrue(e.getMessage().contains("changes the rows of the materialized view"),
                            e.getMessage());
                    Assertions.assertEquals(storedProperties, mv.getTableProperty().getProperties());
                }
                // the same value
                starRocksAssert.alterMvProperties("ALTER MATERIALIZED VIEW mv_not_in SET "
                        + "('session.enable_not_in_subquery_ignore_null' = '" + (ignoreNull ? "on" : "off") + "')");
                Assertions.assertEquals(ignoreNull, mv.isNotInSubqueryIgnoreNull());
            } finally {
                starRocksAssert.dropMaterializedView("mv_not_in");
            }
        }
    }

    @Test
    public void testCreateRejectsSessionPropertyValuesARefreshCannotApply() throws Exception {
        String create = "CREATE MATERIALIZED VIEW mv_session_value DISTRIBUTED BY HASH(v1) BUCKETS 1 "
                + "REFRESH DEFERRED MANUAL PROPERTIES ('replication_num' = '1', %s) AS SELECT v1, v2 FROM t0";
        for (Map.Entry<String, String> rejected : SESSION_VALUES_A_REFRESH_SKIPS) {
            Exception e = assertThrows(Exception.class, () -> starRocksAssert.withMaterializedView(String.format(create,
                    String.format("'session.%s' = '%s'", rejected.getKey(), rejected.getValue()))));
            assertRejectsSessionValue(e, rejected);
            Assertions.assertNull(GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable("test", "mv_session_value"));
        }

        starRocksAssert.withMaterializedView(String.format(create, "'session.enable_spill' = 'ON', "
                + "'session.pipeline_dop' = '2', 'session.insert_max_filter_ratio' = '0.5', "
                + "'session.query_excluding_mv_names' = ''"));
        try {
            Map<String, String> properties = starRocksAssert.getMv("test", "mv_session_value")
                    .getTableProperty().getProperties();
            Assertions.assertEquals("ON", properties.get("session.enable_spill"));
            Assertions.assertEquals("2", properties.get("session.pipeline_dop"));
            Assertions.assertEquals("0.5", properties.get("session.insert_max_filter_ratio"));
            Assertions.assertEquals("", properties.get("session.query_excluding_mv_names"));
        } finally {
            starRocksAssert.dropMaterializedView("mv_session_value");
        }
    }

    private static void assertRejectsSessionValue(Exception e, Map.Entry<String, String> rejected) {
        String expected = String.format("Invalid value '%s' for materialized view property 'session.%s'",
                rejected.getValue(), rejected.getKey());
        Assertions.assertTrue(e.getMessage().contains(expected), e.getMessage());
    }

    @Test
    public void testAlterMVProperties() throws Exception {
        {
            String alterMvSql = "alter materialized view mv1 set (\"session.query_timeout\" = \"10000\")";
            AlterMaterializedViewStmt stmt =
                    (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
            currentState.getLocalMetastore().alterMaterializedView(stmt);
        }
        {
            String alterMvSql = "alter materialized view mv1 set (\"session.not_exists\" = \"10000\")";
            AlterMaterializedViewStmt stmt =
                    (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
            Exception e = Assertions.assertThrows(SemanticException.class,
                    () -> currentState.getLocalMetastore().alterMaterializedView(stmt));
            Assertions.assertEquals("Getting analyzing error. Detail message: " +
                    "Unknown system variable 'not_exists', the most similar variables are " +
                    "{'init_connect', 'connector_max_split_size', 'tx_isolation'}.", e.getMessage());
        }

        {
            String alterMvSql = "alter materialized view mv1 set (\"query_timeout\" = \"10000\")";
            AlterMaterializedViewStmt stmt =
                    (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
            Assertions.assertThrows(SemanticException.class, () -> currentState.getLocalMetastore().alterMaterializedView(stmt));
        }

        {
            String alterMvSql = "alter materialized view mv1 set (\"file_bundling\" = \"true\")";
            Exception e = Assertions.assertThrows(AnalysisException.class,
                    () -> UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext));
            Assertions.assertTrue(e.getMessage().contains("only support cloud native table or materialized view"),
                    e.getMessage());
        }
    }

    @Test
    public void testAlterMVAddColumnWithDefaultValue() throws Exception {
        String alterMvSql = "alter materialized view mv1 add column v1_default as v1 default 10";
        AlterMaterializedViewStmt stmt =
                (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
        AddMVColumnClause clause = (AddMVColumnClause) stmt.getAlterTableClause();
        ColumnDef.DefaultValueDef defaultValueDef = clause.getDefaultValueDef();
        Assertions.assertTrue(defaultValueDef.isSet);
        Assertions.assertTrue(defaultValueDef.expr.isConstant());
        IntLiteral intLiteral = (IntLiteral) defaultValueDef.expr;
        Assertions.assertEquals(10, intLiteral.getValue());
    }

    @Test
    public void testAlterMvOrderByParses() throws Exception {
        String alterMvSql = "alter materialized view mv1 order by (k2, k1)";
        // Parse-only (no analysis): this asserts the grammar/AST wiring produces a ReorderColumnsClause.
        // The analyze path (which requires a shared-data range-distributed MV) is covered end-to-end by
        // AlterMvOrderByAnalyzerTest; analyzing mv1 here would be correctly rejected by that gate.
        AlterMaterializedViewStmt stmt = (AlterMaterializedViewStmt)
                SqlParser.parse(alterMvSql, connectContext.getSessionVariable().getSqlMode()).get(0);
        AlterTableClause clause = stmt.getAlterTableClause();
        Assertions.assertTrue(clause instanceof ReorderColumnsClause);
        Assertions.assertEquals(List.of("k2", "k1"), ((ReorderColumnsClause) clause).getColumnsByPos());
    }

    // TODO: consider to support alterjob for mv
    @Test
    public void testAlterMVColocateGroup() throws Exception {
        String alterMvSql = "alter materialized view mv1 set (\"colocate_with\" = \"group1\")";
        AlterMaterializedViewStmt stmt =
                (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
        Assertions.assertThrows(SemanticException.class, () -> currentState.getLocalMetastore().alterMaterializedView(stmt));
    }

    @Test
    public void testAlterMVRewriteStalenessProperties() throws Exception {
        {
            String alterMvSql = "alter materialized view mv1 set (\"mv_rewrite_staleness_second\" = \"60\")";
            AlterMaterializedViewStmt stmt =
                    (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
            currentState.getLocalMetastore().alterMaterializedView(stmt);
        }

        {
            String alterMvSql = "alter materialized view mv1 set (\"mv_rewrite_staleness_second\" = \"abc\")";
            AlterMaterializedViewStmt stmt =
                    (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
            Assertions.assertThrows(SemanticException.class, () -> currentState.getLocalMetastore().alterMaterializedView(stmt));
        }
    }


    @Test
    public void testInactiveMV() throws Exception {
        starRocksAssert
                .withTable("CREATE TABLE IF NOT EXISTS par_tbl1\n" +
                        "(\n" +
                        "    datekey DATETIME,\n" +
                        "    item_id STRING,\n" +
                        "    v1      INT\n" +
                        ")PRIMARY KEY (`datekey`,`item_id`)\n" +
                        "    PARTITION BY date_trunc('day', `datekey`);");
        executeInsertSql(connectContext, "INSERT INTO par_tbl1 values ('2025-01-01', '1', 1);");
        executeInsertSql(connectContext, "INSERT INTO par_tbl1 values ('2025-01-02', '1', 1);");

        starRocksAssert
                .withTable("CREATE TABLE IF NOT EXISTS par_tbl2\n" +
                        "(\n" +
                        "    datekey DATETIME,\n" +
                        "    item_id STRING,\n" +
                        "    v1      INT\n" +
                        ")PRIMARY KEY (`datekey`,`item_id`)\n" +
                        "    PARTITION BY date_trunc('day', `datekey`);");
        executeInsertSql(connectContext, "INSERT INTO par_tbl2 values ('2025-01-01', '1', 2);");
        executeInsertSql(connectContext, "INSERT INTO par_tbl2 values ('2025-01-02', '1', 1);");

        starRocksAssert
                .withTable("CREATE TABLE IF NOT EXISTS dim_data\n" +
                        "(\n" +
                        "    item_id STRING,\n" +
                        "    v1 INT\n" +
                        ")PRIMARY KEY (`item_id`);");
        executeInsertSql(connectContext, "INSERT INTO dim_data values ('1', 4);");

        starRocksAssert
                .withMaterializedView("CREATE\n" +
                        "MATERIALIZED VIEW mv_dim_data1\n" +
                        "REFRESH ASYNC EVERY(INTERVAL 60 MINUTE)\n" +
                        "AS\n" +
                        "select *\n" +
                        "from dim_data;");

        starRocksAssert
                .withMaterializedView("CREATE\n" +
                        "MATERIALIZED VIEW mv_test1\n" +
                        "REFRESH ASYNC EVERY(INTERVAL 60 MINUTE)\n" +
                        "PARTITION BY p_time\n" +
                        "PROPERTIES (\n" +
                        "\"excluded_trigger_tables\" = \"mv_dim_data1\",\n" +
                        "\"excluded_refresh_tables\" = \"mv_dim_data1\",\n" +
                        "\"partition_refresh_number\" = \"1\"\n" +
                        ")\n" +
                        "AS\n" +
                        "select date_trunc(\"day\", a.datekey) as p_time, sum(a.v1) + sum(b.v1) as v1\n" +
                        "from par_tbl1 a\n" +
                        "         left join par_tbl2 b on a.datekey = b.datekey and a.item_id = b.item_id\n" +
                        "         left join mv_dim_data1 d on a.item_id = d.item_id\n" +
                        "group by date_trunc(\"day\", a.datekey), a.item_id;");

        starRocksAssert.refreshMV("refresh materialized view mv_test1 with sync mode;");
        MaterializedView mv = (MaterializedView) starRocksAssert.getTable(connectContext.getDatabase(), "mv_test1");
        Assertions.assertTrue(starRocksAssert.waitRefreshFinished(mv.getId()));

        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
        Task task = taskManager.getTask(mv);
        Assertions.assertNotNull(task);
        Assertions.assertEquals(0, task.getConsecutiveFailCount());

        Map<Long, Map<String, MaterializedView.BasePartitionInfo>> baseTableVisibleVersionMap =
                mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableVisibleVersionMap();
        Assertions.assertTrue(!baseTableVisibleVersionMap.isEmpty());

        String alterMvSql = "alter materialized view mv_test1 INACTIVE";
        AlterMaterializedViewStmt stmt =
                (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
        currentState.getLocalMetastore().alterMaterializedView(stmt);
        Assertions.assertFalse(mv.isActive());
        Assertions.assertEquals(Constants.TaskState.PAUSE, task.getState());
        Assertions.assertEquals(0, task.getConsecutiveFailCount());

        alterMvSql = "alter materialized view mv_test1 ACTIVE";
        stmt = (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
        currentState.getLocalMetastore().alterMaterializedView(stmt);
        Assertions.assertTrue(starRocksAssert.waitRefreshFinished(mv.getId()));
        Assertions.assertTrue(mv.isActive());
        baseTableVisibleVersionMap =
                mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableVisibleVersionMap();
        Assertions.assertTrue(!baseTableVisibleVersionMap.isEmpty());
        Assertions.assertNotEquals(Constants.TaskState.PAUSE, task.getState());

        alterMvSql = "alter materialized view mv_test1 INACTIVE";
        stmt = (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
        currentState.getLocalMetastore().alterMaterializedView(stmt);
        Assertions.assertFalse(mv.isActive());

        alterMvSql = "alter materialized view mv_test1 ACTIVE";
        stmt = (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
        currentState.getLocalMetastore().alterMaterializedView(stmt);
        Assertions.assertTrue(starRocksAssert.waitRefreshFinished(mv.getId()));
        Assertions.assertTrue(mv.isActive());
        // Don't refresh base table version map
        baseTableVisibleVersionMap = mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableVisibleVersionMap();
        Assertions.assertTrue(!baseTableVisibleVersionMap.isEmpty());

        // inactive mv when base table's schema changed
        Database db = starRocksAssert.getDb(connectContext.getDatabase());
        Table parTbl1 = starRocksAssert.getTable(connectContext.getDatabase(), "par_tbl1");
        List<AlterMaterializedViewStatusLog> journaled = Lists.newArrayList();
        new MockUp<EditLog>() {
            @Mock
            public void logAlterMvStatus(Invocation invocation, AlterMaterializedViewStatusLog log,
                                         WALApplier walApplier) {
                journaled.add(log);
                invocation.proceed();
            }
        };
        long resetEpochBefore = mv.getVersionMapResetEpoch();
        AlterMVJobExecutor.inactiveRelatedMaterializedViewsRecursive((OlapTable) parTbl1, Set.of("item_id"));
        baseTableVisibleVersionMap = mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableVisibleVersionMap();
        Assertions.assertTrue(baseTableVisibleVersionMap.isEmpty());
        // Bumped before the journal write and again after the clear, so a refresh run starting in between notices.
        Assertions.assertEquals(resetEpochBefore + 2, mv.getVersionMapResetEpoch());

        // The clear travels with the INACTIVE entry, so a follower replaying it clears its maps too.
        AlterMaterializedViewStatusLog inactiveLog = journaled.stream()
                .filter(log -> log.getTableId() == mv.getId())
                .findFirst()
                .orElseThrow(() -> new AssertionError("the inactivation was not journaled"));
        Assertions.assertTrue(inactiveLog.isClearVersionMap());
        mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableVisibleVersionMap()
                .put(parTbl1.getId(), Maps.newHashMap());
        mv.getRefreshScheme().setLastFreshnessConfirmedAt(1000L);
        currentState.getAlterJobMgr().replayAlterMaterializedViewStatus(inactiveLog);
        Assertions.assertTrue(mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableVisibleVersionMap().isEmpty());
        Assertions.assertEquals(0L, mv.getRefreshScheme().getLastFreshnessConfirmedAt());

        // The MV is inactive now. Clearing it again is journaled too, but without preparing a status transition:
        // that takes the task run lock, and failing to take it must not fail the DDL that triggered the clear.
        Assertions.assertFalse(mv.isActive());
        new MockUp<AlterJobMgr>() {
            @Mock
            public AlterJobMgr.AlterMaterializedViewStatusContext prepareAlterMaterializedViewStatus(
                    MaterializedView materializedView, String status, String reason, boolean isReplay) {
                throw new SemanticException("Failed to acquire task run lock when altering mv status:"
                        + materializedView.getName());
            }
        };
        mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableVisibleVersionMap()
                .put(parTbl1.getId(), Maps.newHashMap());
        journaled.clear();
        AlterMVJobExecutor.inactiveRelatedMaterializedViewsRecursive((OlapTable) parTbl1, Set.of("item_id"));
        Assertions.assertTrue(mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableVisibleVersionMap().isEmpty());
        Assertions.assertTrue(journaled.stream().anyMatch(log -> log.getTableId() == mv.getId() && log.isClearVersionMap()));
        Assertions.assertEquals(0, mv.getVersionMapResetEpoch() % 2, "the reset epoch was left odd");
    }

    @Test
    public void testAlterActiveReportsTheMVWhenItsDefinitionNoLongerAnalyzes() throws Exception {
        final String mvName = "mv_on_view_unresolved";
        starRocksAssert.withView("CREATE VIEW view_unresolved as select v1, sum(v2) as k2 from t0 group by v1");
        try {
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW " + mvName + "\n" +
                    "DISTRIBUTED BY HASH(v1) BUCKETS 10\n" +
                    "REFRESH DEFERRED MANUAL\n" +
                    "PROPERTIES('replication_num' = '1')\n" +
                    "as select v1, k2 from view_unresolved");
            MaterializedView mv = (MaterializedView) starRocksAssert.getTable(connectContext.getDatabase(), mvName);

            // k2 is gone from the view, so the definition no longer analyzes
            connectContext.executeSql("alter view view_unresolved as select v1, sum(v2) as k3 from t0 group by v1");
            Assertions.assertFalse(mv.isActive());

            // DDLStmtExecutor reports the message of the cause of a RuntimeException, so the failure must not
            // carry the analysis error as its cause, or the MV and its definition are lost from the message.
            Exception e = Assertions.assertThrows(Exception.class,
                    () -> starRocksAssert.ddl(String.format("alter materialized view %s active", mvName)));
            Assertions.assertTrue(e.getMessage().contains("Can not active materialized view [" + mvName + "]"),
                    e.getMessage());
            Assertions.assertTrue(e.getMessage().contains("cannot be resolved"), e.getMessage());
            Assertions.assertFalse(mv.isActive());
        } finally {
            starRocksAssert.dropMaterializedView(mvName);
            starRocksAssert.dropView("view_unresolved");
        }
    }

    @Test
    public void testAlterMVOnView() throws Exception {
        final String mvName = "mv_on_view_1";
        starRocksAssert.withView("CREATE VIEW view1 as select v1, sum(v2) as k2 from t0 group by v1");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW " + mvName +
                "                DISTRIBUTED BY HASH(v1) BUCKETS 10\n" +
                "                REFRESH DEFERRED ON_CHANGE\n" +
                "                PROPERTIES(\n" +
                "                    \"replication_num\" = \"1\"\n" +
                "                )\n" +
                "                as select v1, k2 from view1");

        MaterializedView mv = (MaterializedView) starRocksAssert.getTable(connectContext.getDatabase(), mvName);
        List<String> columns = mv.getColumns().stream().map(Column::getName).sorted().collect(Collectors.toList());
        Assertions.assertEquals(ImmutableList.of("k2", "v1"), columns);

        // alter the view to a different type, cause MV inactive
        connectContext.executeSql("alter view view1 as select v1, avg(v2) as k2 from t0 group by v1");
        Assertions.assertFalse(mv.isActive());
        Assertions.assertEquals("base-view changed: view1", mv.getInactiveReason());

        // try to active the mv
        connectContext.executeSql(String.format("alter materialized view %s active", mvName));
        Assertions.assertFalse(mv.isActive());
        Assertions.assertEquals("column schema not compatible: (`k2` bigint(20) NULL COMMENT \"\") " +
                "and (`k2` double NULL COMMENT \"\")", mv.getInactiveReason());

        // use a illegal view schema, should active the mv correctly
        connectContext.executeSql("alter view view1 as select v1, max(v2) as k2 from t0 group by v1");
        connectContext.executeSql(String.format("alter materialized view %s active", mvName));
        Assertions.assertTrue(mv.isActive());
        Assertions.assertNull(mv.getInactiveReason());
    }

    /**
     * Reload procedure should work for hierarchical MV
     */
    @Test
    public void testMVOnMVReload() throws Exception {
        MVActiveChecker checker = GlobalStateMgr.getCurrentState().getMvActiveChecker();
        checker.setStop();

        String createBaseTable = "create table treload_1 (c1 int) distributed by hash(c1) " +
                "properties('replication_num'='1')";
        starRocksAssert.withTable(createBaseTable);
        starRocksAssert.withMaterializedView("create materialized view mvreload_1 refresh async " +
                "as select * from treload_1");
        starRocksAssert.withMaterializedView("create materialized view mvreload_2 refresh async " +
                "as select * from treload_1");
        starRocksAssert.withMaterializedView("create materialized view mvreload_3 refresh async " +
                "as select a.c1, b.c1 as bc1 from mvreload_1 a join mvreload_2 b");

        // drop base table would inactive all related MV
        starRocksAssert.dropTable("treload_1");
        starRocksAssert.refreshMV("refresh materialized view mvreload_3");
        Assertions.assertFalse(starRocksAssert.getMv("test", "mvreload_1").isActive());
        Assertions.assertFalse(starRocksAssert.getMv("test", "mvreload_2").isActive());
        Assertions.assertFalse(starRocksAssert.getMv("test", "mvreload_3").isActive());

        // create the table and run the AutoActive
        starRocksAssert.withTable(createBaseTable);
        checker.runForTest(true);
        checker.runForTest(true);
        Assertions.assertTrue(starRocksAssert.getMv("test", "mvreload_1").isActive());
        Assertions.assertTrue(starRocksAssert.getMv("test", "mvreload_2").isActive());
        Assertions.assertTrue(starRocksAssert.getMv("test", "mvreload_3").isActive());

        // create the table and refresh
        starRocksAssert.dropTable("treload_1");
        starRocksAssert.withTable(createBaseTable);
        checker.runForTest(true);
        checker.runForTest(true);
        starRocksAssert.refreshMV("refresh materialized view mvreload_1");
        starRocksAssert.refreshMV("refresh materialized view mvreload_2");
        starRocksAssert.refreshMV("refresh materialized view mvreload_3");
        Assertions.assertTrue(starRocksAssert.getMv("test", "mvreload_1").isActive());
        Assertions.assertTrue(starRocksAssert.getMv("test", "mvreload_2").isActive());
        Assertions.assertTrue(starRocksAssert.getMv("test", "mvreload_3").isActive());

        // create the table and manually active, top-down active
        starRocksAssert.dropTable("treload_1");
        starRocksAssert.withTable(createBaseTable);
        starRocksAssert.ddl("alter materialized view mvreload_1 active");
        starRocksAssert.ddl("alter materialized view mvreload_2 active");
        starRocksAssert.ddl("alter materialized view mvreload_3 active");
        Assertions.assertTrue(starRocksAssert.getMv("test", "mvreload_1").isActive());
        Assertions.assertTrue(starRocksAssert.getMv("test", "mvreload_2").isActive());
        Assertions.assertTrue(starRocksAssert.getMv("test", "mvreload_3").isActive());

        // cleanup
        starRocksAssert.dropTable("treload_1");
        starRocksAssert.dropMaterializedView("mvreload_1");
        starRocksAssert.dropMaterializedView("mvreload_2");
        starRocksAssert.dropMaterializedView("mvreload_3");
        checker.start();
    }

    @Test
    public void testAlterMVOnViewComment() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `tb_order` (\n" +
                "                                 `order_id` bigint(20) NULL COMMENT \"order_id\",\n" +
                "                                 `order_amt` double NULL COMMENT \"order_amt\",\n" +
                "                                 `order_date` date NULL COMMENT \"order_date\",\n" +
                "                                 `description` varchar(255) NULL COMMENT \"description\",\n" +
                "                                 `buyer_id` bigint(20) NULL COMMENT \"buyer_id\",\n" +
                "                                 `seller_id` bigint(20) NULL COMMENT \"seller_id\",\n" +
                "                                 `product_id` bigint(20) NULL COMMENT \"product_id\",\n" +
                "                                 `express_id` bigint(20) NULL COMMENT \"express_id\",\n" +
                "                                 `region_id` bigint(20) NULL COMMENT \"region_id\"\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`order_id`)\n" +
                "DISTRIBUTED BY HASH(`order_id`)\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\",\n" +
                "\"enable_persistent_index\" = \"true\",\n" +
                "\"replicated_storage\" = \"true\",\n" +
                "\"compression\" = \"LZ4\"\n" +
                ")");
        starRocksAssert.withView("create or replace view pb_view as " +
                "select order_id,order_amt,order_date,description,buyer_id,seller_id,product_id,express_id,region_id\n" +
                "                                       from `tb_order`");
        starRocksAssert.withMaterializedView("create Materialized View mv_pb_view\n" +
                "REFRESH DEFERRED MANUAL\n" +
                "as select order_id,order_amt,order_date,description,buyer_id,seller_id,product_id,express_id,region_id\n" +
                "   from pb_view");

        // replace with exactly same
        starRocksAssert.withView("create or replace view pb_view as " +
                "select order_id,order_amt,order_date,description,buyer_id,seller_id,product_id,express_id,region_id\n" +
                "                                       from `tb_order`");
        starRocksAssert.ddl("ALTER MATERIALIZED VIEW mv_pb_view ACTIVE;");

        MaterializedView mv = starRocksAssert.getMv("test", "mv_pb_view");
        Map<String, String> columnMap =
                mv.getColumns().stream().collect(Collectors.toMap(Column::getName, Column::getComment));
        Assertions.assertEquals(Map.of("order_id", "",
                "order_amt", "",
                "order_date", "",
                "description", "",
                "buyer_id", "",
                "seller_id", "",
                "product_id", "",
                "express_id", "",
                "region_id", ""), columnMap);
    }

    @Test
    public void testActiveChecker() throws Exception {
        MVActiveChecker checker = GlobalStateMgr.getCurrentState().getMvActiveChecker();
        checker.setStop();

        String baseTableName = "base_tbl_active";
        String createTableSql =
                "create table " + baseTableName + " ( k1 int, k2 int) properties('replication_num'='1')";
        starRocksAssert.withTable(createTableSql);
        starRocksAssert.withMaterializedView("create materialized view mv_active " +
                " refresh manual as select * from base_tbl_active");
        MaterializedView mv = (MaterializedView) starRocksAssert.getTable(connectContext.getDatabase(), "mv_active");
        Assertions.assertTrue(mv.isActive());

        // drop the base table and try to activate it
        starRocksAssert.dropTable(baseTableName);
        Assertions.assertFalse(mv.isActive());
        Assertions.assertEquals("base-table dropped: base_tbl_active", mv.getInactiveReason());
        checker.runForTest(true);
        Assertions.assertFalse(mv.isActive());
        Assertions.assertTrue(mv.getInactiveReason().contains("base-table dropped: base_tbl_active"));

        // create the table again, and activate it
        connectContext.setThreadLocalInfo();
        starRocksAssert.withTable(createTableSql);
        checker.runForTest(true);
        Assertions.assertTrue(mv.isActive());

        // activate before refresh
        connectContext.setThreadLocalInfo();
        starRocksAssert.dropTable(baseTableName);
        starRocksAssert.withTable(createTableSql);
        Assertions.assertFalse(mv.isActive());
        starRocksAssert.getCtx().executeSql("refresh materialized view " + mv.getName() + " with sync mode");
        Assertions.assertTrue(mv.isActive());

        // manually set to inactive
        mv.setInactiveAndReason(AlterJobMgr.MANUAL_INACTIVE_MV_REASON);
        Assertions.assertFalse(mv.isActive());
        checker.runForTest(true);
        Assertions.assertFalse(mv.isActive());
        Assertions.assertEquals(AlterJobMgr.MANUAL_INACTIVE_MV_REASON, mv.getInactiveReason());
        // manual active
        starRocksAssert.getCtx().executeSql("refresh materialized view " + mv.getName() + " with sync mode");
        Assertions.assertFalse(mv.isActive());
        Assertions.assertEquals(AlterJobMgr.MANUAL_INACTIVE_MV_REASON, mv.getInactiveReason());

        checker.start();
        starRocksAssert.dropTable(baseTableName);
        starRocksAssert.dropMaterializedView(mv.getName());
    }

    @Test
    public void testActiveGracePeriod() throws Exception {
        MVActiveChecker checker = GlobalStateMgr.getCurrentState().getMvActiveChecker();
        checker.setStop();

        String mvName = "mv_active";
        String baseTableName = "base_tbl_active";
        String createTableSql =
                "create table " + baseTableName + " ( k1 int, k2 int) properties('replication_num'='1')";
        starRocksAssert.withTable(createTableSql);
        starRocksAssert.withMaterializedView("create materialized view mv_active " +
                " refresh manual as select * from base_tbl_active");
        MaterializedView mv = (MaterializedView) starRocksAssert.getTable(connectContext.getDatabase(), "mv_active");
        Assertions.assertTrue(mv.isActive());

        // drop the base table and try to activate it
        starRocksAssert.dropTable(baseTableName);
        Assertions.assertFalse(mv.isActive());
        Assertions.assertEquals("base-table dropped: base_tbl_active", mv.getInactiveReason());
        checker.runForTest(false);
        for (int i = 0; i < 10; i++) {
            checker.runForTest(false);
            Assertions.assertFalse(mv.isActive());
        }

        // create the table, but in grace period, could not activate it
        connectContext.setThreadLocalInfo();
        starRocksAssert.withTable(createTableSql);
        for (int i = 0; i < 10; i++) {
            checker.runForTest(false);
            Assertions.assertFalse(mv.isActive());
        }

        // foreground active
        starRocksAssert.refreshMV("refresh materialized view " + mvName + " with sync mode");
        Assertions.assertTrue(mv.isActive());

        // clear the grace period and active it again
        starRocksAssert.dropTable(baseTableName);
        starRocksAssert.withTable(createTableSql);
        checker.runForTest(true);
        Assertions.assertTrue(mv.isActive());

        checker.start();
        starRocksAssert.dropTable(baseTableName);
    }

    private static void assertTracks(MaterializedView mv, Table baseTable) {
        Assertions.assertEquals(baseTable.getId(), mv.getBaseTableInfos().get(0).getTableId());
        Assertions.assertEquals(Set.of(baseTable.getId()),
                mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableVisibleVersionMap().keySet());
    }

    @Test
    public void testSwapInactivatesMvsWhenAutomaticInactiveIsDisabled() throws Exception {
        boolean automaticInactive = Config.enable_mv_automatic_inactive_by_base_table_changes;
        Config.enable_mv_automatic_inactive_by_base_table_changes = false;
        try {
            starRocksAssert.withTable("create table swap_base (k1 int, k2 int) properties('replication_num'='1')");
            starRocksAssert.withTable("create table swap_other (k1 int, k2 int) properties('replication_num'='1')");
            starRocksAssert.withRefreshedMaterializedView("create materialized view mv_on_swap_base " +
                    "refresh deferred manual as select * from swap_base");
            MaterializedView mv = starRocksAssert.getMv("test", "mv_on_swap_base");

            starRocksAssert.ddl("alter table swap_base swap with swap_other");
            Assertions.assertFalse(mv.isActive());
            Assertions.assertEquals("base-table swapped: swap_base", mv.getInactiveReason());

            starRocksAssert.refreshMV("refresh materialized view mv_on_swap_base with sync mode");
            Assertions.assertTrue(mv.isActive(), mv.getInactiveReason());
            assertTracks(mv, starRocksAssert.getTable("test", "swap_base"));
        } finally {
            Config.enable_mv_automatic_inactive_by_base_table_changes = automaticInactive;
        }
    }

    @Test
    public void testRenameInactivatesMvsWhenAutomaticInactiveIsDisabled() throws Exception {
        boolean automaticInactive = Config.enable_mv_automatic_inactive_by_base_table_changes;
        Config.enable_mv_automatic_inactive_by_base_table_changes = false;
        String createTableSql = "create table rename_base (k1 int, k2 int) properties('replication_num'='1')";
        try {
            starRocksAssert.withTable(createTableSql);
            starRocksAssert.withRefreshedMaterializedView("create materialized view mv_on_rename_base " +
                    "refresh deferred manual as select * from rename_base");
            MaterializedView mv = starRocksAssert.getMv("test", "mv_on_rename_base");

            starRocksAssert.ddl("alter table rename_base rename rename_base_old");
            Assertions.assertFalse(mv.isActive());
            Assertions.assertEquals("base-table renamed: rename_base", mv.getInactiveReason());

            starRocksAssert.withTable(createTableSql);
            starRocksAssert.refreshMV("refresh materialized view mv_on_rename_base with sync mode");
            Assertions.assertTrue(mv.isActive(), mv.getInactiveReason());
            assertTracks(mv, starRocksAssert.getTable("test", "rename_base"));
        } finally {
            Config.enable_mv_automatic_inactive_by_base_table_changes = automaticInactive;
        }
    }

    @Test
    public void testRenameBaseMvInactivatesMvsOnIt() throws Exception {
        String createBaseMvSql = "create materialized view renamed_base_mv refresh deferred manual " +
                "as select k1, k2 from rename_mv_base";
        starRocksAssert.withTable("create table rename_mv_base (k1 int, k2 int) properties('replication_num'='1')");
        starRocksAssert.withRefreshedMaterializedView(createBaseMvSql);
        starRocksAssert.withRefreshedMaterializedView("create materialized view mv_on_renamed_mv " +
                "refresh deferred manual as select * from renamed_base_mv");
        MaterializedView mv = starRocksAssert.getMv("test", "mv_on_renamed_mv");

        starRocksAssert.ddl("alter materialized view renamed_base_mv rename renamed_base_mv_old");
        Assertions.assertFalse(mv.isActive());
        Assertions.assertEquals("base-table renamed: renamed_base_mv", mv.getInactiveReason());

        starRocksAssert.withRefreshedMaterializedView(createBaseMvSql);
        starRocksAssert.refreshMV("refresh materialized view mv_on_renamed_mv with sync mode");
        Assertions.assertTrue(mv.isActive(), mv.getInactiveReason());
        assertTracks(mv, starRocksAssert.getTable("test", "renamed_base_mv"));
    }

    @Test
    public void testActivateAViewWhoseNamesNeedQuoting() throws Exception {
        String dbName = "db-active-quoted";
        starRocksAssert.withDatabase(dbName).useDatabase(dbName);
        try {
            starRocksAssert.withTable("create table base_tbl_quoted (k1 int, k2 int) properties('replication_num'='1')");
            starRocksAssert.withMaterializedView("create materialized view `mv-active-quoted` " +
                    "refresh manual as select * from base_tbl_quoted");
            MaterializedView mv = starRocksAssert.getMv(dbName, "mv-active-quoted");
            AlterMVJobExecutor.inactiveMvAndLog(mv, AlterJobMgr.MANUAL_INACTIVE_MV_REASON);

            Assertions.assertTrue(MVActiveChecker.activate(mv), mv.getInactiveReason());
            Assertions.assertTrue(mv.isActive());
        } finally {
            starRocksAssert.useDatabase("test");
            starRocksAssert.dropDatabase("`" + dbName + "`");
        }
    }

    @Test
    public void testActiveCheckerBackoff() {
        MVActiveChecker.MvActiveInfo activeInfo = MVActiveChecker.MvActiveInfo.firstFailure();
        Assertions.assertTrue(activeInfo.isInGracePeriod());

        LocalDateTime start = LocalDateTime.now(TimeUtils.getSystemTimeZone().toZoneId());
        for (int i = 0; i < 10; i++) {
            activeInfo.next();
        }
        Assertions.assertTrue(activeInfo.isInGracePeriod());
        Duration d = Duration.between(start, activeInfo.getNextActive());
        Assertions.assertEquals(d.toMinutes(), MVActiveChecker.MvActiveInfo.MAX_BACKOFF_MINUTES);
    }

    @Test
    public void testAlterBaseTableWithOptimizePartition() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_t1 (\n" +
                "  k1 int,\n" +
                "  k2 date,\n" +
                "  k3 string\n" +
                "  )\n" +
                "  DUPLICATE KEY(k1)\n" +
                "  PARTITION BY date_trunc(\"day\", k2);");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW test_mv1 \n" +
                " partition by (date_trunc(\"day\", k2))\n" +
                " REFRESH MANUAL\n" +
                " AS select sum(k1), k2 from base_t1 group by k2;");
        MaterializedView mv = (MaterializedView) starRocksAssert.getTable(connectContext.getDatabase(), "test_mv1");
        Assertions.assertTrue(mv.isActive());
        String sql = "alter table base_t1 partition by date_trunc(\"month\", k2);";
        starRocksAssert.ddl(sql);
        mv = (MaterializedView) starRocksAssert.getTable(connectContext.getDatabase(), "test_mv1");
        Assertions.assertFalse(mv.isActive());
        Assertions.assertTrue(mv.getInactiveReason().contains("base-table optimized:"));
    }

    @Test
    public void testAlterBaseTableWithOptimizeBucketOnly() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_t_bucket (\n" +
                "  k1 int,\n" +
                "  k2 date,\n" +
                "  k3 string\n" +
                "  )\n" +
                "  DUPLICATE KEY(k1)\n" +
                "  PARTITION BY RANGE(k2) (\n" +
                "    PARTITION p1 VALUES [('2020-06-01'), ('2020-07-01')),\n" +
                "    PARTITION p2 VALUES [('2020-07-01'), ('2020-08-01'))\n" +
                "  )\n" +
                "  DISTRIBUTED BY HASH(k1) BUCKETS 3\n" +
                "  PROPERTIES(\"replication_num\" = \"1\");");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW test_mv_bucket \n" +
                " REFRESH MANUAL\n" +
                " AS select sum(k1), k2 from base_t_bucket group by k2;");
        MaterializedView mv = (MaterializedView) starRocksAssert.getTable(connectContext.getDatabase(), "test_mv_bucket");
        Assertions.assertTrue(mv.isActive());

        starRocksAssert.ddl("alter table base_t_bucket PARTITION(p1) DISTRIBUTED BY HASH(k1) BUCKETS 1;");

        mv = (MaterializedView) starRocksAssert.getTable(connectContext.getDatabase(), "test_mv_bucket");
        Assertions.assertTrue(mv.isActive());
    }

    @Test
    public void testAlterBaseTableWithOptimizeBucketOnlyUsesTargetPartitionBuckets() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_t_bucket_target_partition (\n" +
                "  k1 int,\n" +
                "  k2 date,\n" +
                "  k3 string\n" +
                "  )\n" +
                "  DUPLICATE KEY(k1)\n" +
                "  PARTITION BY RANGE(k2) (\n" +
                "    PARTITION p1 VALUES [('2020-06-01'), ('2020-07-01')),\n" +
                "    PARTITION p2 VALUES [('2020-07-01'), ('2020-08-01'))\n" +
                "  )\n" +
                "  DISTRIBUTED BY HASH(k1) BUCKETS 3\n" +
                "  PROPERTIES(\"replication_num\" = \"1\");");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW test_mv_bucket_target_partition \n" +
                " REFRESH MANUAL\n" +
                " AS select sum(k1), k2 from base_t_bucket_target_partition group by k2;");
        MaterializedView mv = (MaterializedView) starRocksAssert.getTable(
                connectContext.getDatabase(), "test_mv_bucket_target_partition");
        Assertions.assertTrue(mv.isActive());

        OlapTable table = (OlapTable) starRocksAssert.getTable(
                connectContext.getDatabase(), "base_t_bucket_target_partition");
        Column k1 = table.getColumn("k1");
        table.getPartition("p1").setDistributionInfo(new HashDistributionInfo(1, Lists.newArrayList(k1)));
        Assertions.assertEquals(3, table.getDefaultDistributionInfo().getBucketNum());
        Assertions.assertEquals(1, table.getPartition("p1").getDistributionInfo().getBucketNum());

        starRocksAssert.ddl("alter table base_t_bucket_target_partition PARTITION(p1) " +
                "DISTRIBUTED BY HASH(k1) BUCKETS 3;");

        mv = (MaterializedView) starRocksAssert.getTable(
                connectContext.getDatabase(), "test_mv_bucket_target_partition");
        Assertions.assertTrue(mv.isActive());
    }

    @Test
    public void testAlterBaseTableWithOptimizeBucketAndSortKey() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_t_bucket_sort (\n" +
                "  k1 int,\n" +
                "  k2 date,\n" +
                "  k3 string\n" +
                "  )\n" +
                "  DUPLICATE KEY(k1)\n" +
                "  PARTITION BY RANGE(k2) (\n" +
                "    PARTITION p1 VALUES [('2020-06-01'), ('2020-07-01')),\n" +
                "    PARTITION p2 VALUES [('2020-07-01'), ('2020-08-01'))\n" +
                "  )\n" +
                "  DISTRIBUTED BY HASH(k1) BUCKETS 3\n" +
                "  PROPERTIES(\"replication_num\" = \"1\");");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW test_mv_bucket_sort \n" +
                " REFRESH MANUAL\n" +
                " AS select sum(k1), k2 from base_t_bucket_sort group by k2;");
        MaterializedView mv = (MaterializedView) starRocksAssert.getTable(
                connectContext.getDatabase(), "test_mv_bucket_sort");
        Assertions.assertTrue(mv.isActive());

        // Changing sort key along with bucket count is NOT a bucket-only optimize, MV should be inactivated.
        starRocksAssert.ddl("alter table base_t_bucket_sort ORDER BY (k2, k1) " +
                "DISTRIBUTED BY HASH(k1) BUCKETS 1;");

        mv = (MaterializedView) starRocksAssert.getTable(connectContext.getDatabase(), "test_mv_bucket_sort");
        Assertions.assertFalse(mv.isActive());
        Assertions.assertTrue(mv.getInactiveReason().contains("base-table optimized:"));
    }

    @Test
    public void testMaterializedViewRename() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_t1 (\n" +
                "  k1 int,\n" +
                "  k2 date,\n" +
                "  k3 string\n" +
                "  )\n" +
                "  DUPLICATE KEY(k1)\n" +
                "  PARTITION BY date_trunc(\"day\", k2);");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW test_mv1 \n" +
                " partition by (date_trunc(\"day\", k2))\n" +
                " REFRESH MANUAL\n" +
                " AS select sum(k1), k2 from base_t1 group by k2;");
        MaterializedView mv = (MaterializedView) starRocksAssert.getTable(connectContext.getDatabase(), "test_mv1");
        Assertions.assertTrue(mv.isActive());
        executeInsertSql(connectContext, "INSERT INTO base_t1 VALUES (1,'2020-06-02','BJ'),(3,'2020-06-02','SZ'),(2," +
                "'2020-07-02','SH');");
        String sql = "ALTER MATERIALIZED VIEW test_mv1 rename test_mv2;";
        starRocksAssert.ddl(sql);
        mv = (MaterializedView) starRocksAssert.getTable(connectContext.getDatabase(), "test_mv2");
        Assertions.assertTrue(mv.isActive());
        starRocksAssert.query("select * from test_mv2");
        starRocksAssert.refreshMV("REFRESH MATERIALIZED VIEW test_mv2 with sync mode;");
    }

    @Test
    public void testMultiPartitionColumnsMaterializedVieSwap() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_t1 (\n" +
                "                    k1 int,\n" +
                "                    k2 date,\n" +
                "                    k3 string\n" +
                "                )\n" +
                "                DUPLICATE KEY(k1)\n" +
                "                PARTITION BY date_trunc(\"day\", k2), k3;");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW test_mv1\n" +
                "                partition by (date_trunc(\"day\", k2), k3)\n" +
                "                REFRESH MANUAL\n" +
                "                AS select sum(k1), k2, k3 from base_t1 group by k2, k3;");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW test_mv2\n" +
                "                partition by (date_trunc(\"day\", k2), k3)\n" +
                "                REFRESH MANUAL\n" +
                "                AS select avg(k1), k2, k3 from base_t1 group by k2, k3;");
        executeInsertSql(connectContext, "INSERT INTO base_t1 VALUES (1,'2020-06-02','BJ'),(3,'2020-06-02','SZ'),(2," +
                "'2020-07-02','SH');");
        String sql = "ALTER MATERIALIZED VIEW test_mv1 SWAP WITH test_mv2;";
        starRocksAssert.ddl(sql);
        MaterializedView mv1 = (MaterializedView) starRocksAssert.getTable(connectContext.getDatabase(), "test_mv1");
        Assertions.assertTrue(mv1.isActive());

        MaterializedView mv2 = (MaterializedView) starRocksAssert.getTable(connectContext.getDatabase(), "test_mv2");
        Assertions.assertTrue(mv2.isActive());
        starRocksAssert.query("select * from test_mv2");
        starRocksAssert.refreshMV("REFRESH MATERIALIZED VIEW test_mv2 with sync mode;");
    }

    @Test
    public void testAlterMVEnableQueryRewriteProperty() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_t1 (\n" +
                "                    k1 int,\n" +
                "                    k2 date,\n" +
                "                    k3 string\n" +
                "                )\n" +
                "                DUPLICATE KEY(k1)\n" +
                "                PARTITION BY date_trunc(\"day\", k2), k3;");
        starRocksAssert.withRefreshedMaterializedView("CREATE MATERIALIZED VIEW test_mv1\n" +
                "                partition by (date_trunc(\"day\", k2), k3)\n" +
                "                REFRESH MANUAL\n" +
                "                AS select sum(k1), k2, k3 from base_t1 group by k2, k3;");

        String query = "select k2, k3, sum(k1) from base_t1 group by k2, k3 order by k2, k3;";
        starRocksAssert.query(query).explainContains("test_mv1");

        {
            String alterMvSql = "alter materialized view test_mv1 set (\"enable_query_rewrite\" = \"false\")";
            AlterMaterializedViewStmt stmt =
                    (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
            currentState.getLocalMetastore().alterMaterializedView(stmt);
            starRocksAssert.query(query).explainWithout("test_mv1");
        }

        {
            String alterMvSql = "alter materialized view test_mv1 set (\"enable_query_rewrite\" = \"true\")";
            AlterMaterializedViewStmt stmt =
                    (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
            currentState.getLocalMetastore().alterMaterializedView(stmt);
            starRocksAssert.query(query).explainContains("test_mv1");
        }
    }

    @Test
    public void testMVPausedWithConsecutiveFailCount1() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_t1 (\n" +
                "   k1 int,\n" +
                "   k2 date,\n" +
                "   k3 string\n" +
                ")\n" +
                "DUPLICATE KEY(k1);");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW test_refresh_fail_mv1\n" +
                "REFRESH MANUAL\n" +
                "AS select sum(k1), k2, k3 from base_t1 group by k2, k3;");
        executeInsertSql("insert into base_t1 values(1, '2020-06-02','BJ'),(3,'2020-06-02','SZ'),(2,'2020-07-02','SH');");
        MaterializedView mv = getMv("test_refresh_fail_mv1");
        Config.max_task_consecutive_fail_count = 3;
        for (int i = 0; i < Config.max_task_consecutive_fail_count; i++) {
            new MockUp<MVTaskRunProcessor>() {
                @Mock
                public void executePlan(ExecPlan execPlan, InsertStmt insertStmt) throws Exception {
                    throw new RuntimeException("Mocked exception");
                }
            };
            try {
                refreshMV("test", mv);
            } catch (Exception e) {
                // do nothing
            }
        }
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
        Task task = taskManager.getTask(mv);
        Assertions.assertEquals(Config.max_task_consecutive_fail_count, task.getConsecutiveFailCount());
        Assertions.assertEquals(Constants.TaskState.PAUSE, task.getState());

        Map<String, List<TaskRunStatus>> taskNameJobStatusMap =
                taskManager.listMVRefreshedTaskRunStatus(DB_NAME, Set.of("test_refresh_fail_mv1"));
        List<TaskRunStatus> taskRunStatuses = taskNameJobStatusMap.getOrDefault(mv.getName(), Lists.newArrayList());
        ShowMaterializedViewStatus mvStatus = ShowMaterializedViewStatus.of("test", mv, taskRunStatuses);
        Assertions.assertFalse(mv.isActive());
        Config.max_task_consecutive_fail_count = 10;
    }

    @Test
    public void testMVPausedWithConsecutiveFailCount2() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_t1 (\n" +
                "   k1 int,\n" +
                "   k2 date,\n" +
                "   k3 string\n" +
                ")\n" +
                "DUPLICATE KEY(k1);");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW test_refresh_fail_mv2\n" +
                "REFRESH MANUAL\n" +
                "AS select sum(k1), k2, k3 from base_t1 group by k2, k3;");
        executeInsertSql("insert into base_t1 values(1, '2020-06-02','BJ'),(3,'2020-06-02','SZ'),(2,'2020-07-02','SH');");
        MaterializedView mv = getMv("test_refresh_fail_mv2");
        Config.max_task_consecutive_fail_count = 3;
        for (int i = 0; i < Config.max_task_consecutive_fail_count - 1; i++) {
            new MockUp<MVTaskRunProcessor>() {
                @Mock
                public void executePlan(ExecPlan execPlan, InsertStmt insertStmt) throws Exception {
                    throw new RuntimeException("Mocked exception");
                }
            };
            try {
                refreshMV("test", mv);
            } catch (Exception e) {
                // do nothing
            }
        }
        // refresh success
        new MockUp<MVTaskRunProcessor>() {
            @Mock
            public void executePlan(ExecPlan execPlan, InsertStmt insertStmt) throws Exception {
                // do nothing
            }
        };
        refreshMV("test", mv);
        Task task = GlobalStateMgr.getCurrentState().getTaskManager().getTask(mv);
        Assertions.assertEquals(0, task.getConsecutiveFailCount());
        Assertions.assertNotEquals(Constants.TaskState.PAUSE, task.getState());
        Assertions.assertTrue(mv.isActive());
        Config.max_task_consecutive_fail_count = 10;
    }

    @Test
    public void testMvInactivatedOnIncrementalBreaking() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_brk_t1 (\n" +
                "   k1 int,\n" +
                "   k2 date,\n" +
                "   k3 string\n" +
                ")\n" +
                "DUPLICATE KEY(k1);");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW test_brk_mv1\n" +
                "REFRESH MANUAL\n" +
                "AS select sum(k1), k2, k3 from base_brk_t1 group by k2, k3;");
        executeInsertSql("insert into base_brk_t1 values(1, '2020-06-02','BJ'),(3,'2020-06-02','SZ');");
        MaterializedView mv = getMv("test_brk_mv1");

        // Breaking failure must inactivate the MV yet leave the running refresh (and its error) intact.
        new MockUp<MVTaskRunProcessor>() {
            @Mock
            public void executePlan(ExecPlan execPlan, InsertStmt insertStmt) throws Exception {
                throw new RuntimeException("INCREMENTAL materialized views "
                        + MaterializedViewExceptions.FE_NON_APPEND_ONLY_MARKER);
            }
        };
        Exception thrown = null;
        try {
            refreshMV("test", mv);
        } catch (Exception e) {
            thrown = e;
        }

        Assertions.assertNotNull(thrown, "the breaking error must propagate, not be swallowed");
        Task task = GlobalStateMgr.getCurrentState().getTaskManager().getTask(mv);
        Assertions.assertEquals(1, task.getConsecutiveFailCount());
        Assertions.assertEquals(Constants.TaskState.PAUSE, task.getState());
        Assertions.assertFalse(mv.isActive());
        Assertions.assertTrue(mv.getInactiveReason().contains("incremental refresh broken"),
                "inactive reason: " + mv.getInactiveReason());
    }

    /**
     * ALTER MATERIALIZED VIEW must resolve before it locks.
     *
     * <p>Constraint analysis reaches MetadataMgr for every table the constraint names, which is a
     * connector round trip when that table lives in an external catalog, and the dispatcher holds
     * the MV's write lock for the whole statement -- so a slow metastore would hold up every reader
     * of the MV and every transaction publishing into it. Pinned on the property itself (no FE
     * metadata lock is held while the analysis runs) rather than on where the call sits in the
     * source, so it keeps holding if the code moves.
     */
    @Test
    public void testAlterMvAnalyzesConstraintsBeforeTakingTheLock() throws Exception {
        LockProbe probe = LockProbe.onAnyThread();
        new MockUp<PropertyAnalyzer>() {
            @Mock
            public List<UniqueConstraint> analyzeUniqueConstraint(Invocation invocation,
                                                                  Map<String, String> properties,
                                                                  Database db, Table table) {
                probe.record("analyzeUniqueConstraint");
                return invocation.proceed(properties, db, table);
            }
        };

        String alterMvSql = "alter materialized view mv1 set (\"unique_constraints\" = \"v1\")";
        AlterMaterializedViewStmt stmt =
                (AlterMaterializedViewStmt) UtFrameUtils.parseStmtWithNewParser(alterMvSql, connectContext);
        currentState.getLocalMetastore().alterMaterializedView(stmt);

        probe.assertReachedOutsideTheLock("analyzeUniqueConstraint",
                "constraint analysis resolves tables through MetadataMgr and must not run under the MV's lock");
    }

    private static List<AlterMaterializedViewStatusLog> captureMvStatusJournal() {
        List<AlterMaterializedViewStatusLog> journaled = Lists.newArrayList();
        new MockUp<EditLog>() {
            @Mock
            public void logAlterMvStatus(Invocation invocation, AlterMaterializedViewStatusLog log,
                                         WALApplier walApplier) {
                journaled.add(log);
                invocation.proceed();
            }
        };
        return journaled;
    }

    private static AlterMaterializedViewStatusLog journaledInactivation(List<AlterMaterializedViewStatusLog> journaled,
                                                                        MaterializedView mv) {
        return journaled.stream()
                .filter(log -> log.getTableId() == mv.getId()
                        && AlterMaterializedViewStatusClause.INACTIVE.equalsIgnoreCase(log.getStatus()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("the inactivation of " + mv.getName() + " was not journaled"));
    }

    private static void putStaleVersion(MaterializedView mv, Table base) {
        Map<String, MaterializedView.BasePartitionInfo> stale = Maps.newHashMap();
        stale.put(base.getName(), new MaterializedView.BasePartitionInfo(1L, 1L, 1L));
        mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableVisibleVersionMap().put(base.getId(), stale);
    }

    private static boolean hasVersionMap(MaterializedView mv) {
        return !mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableVisibleVersionMap().isEmpty();
    }

    /**
     * Killing the running refresh of an MV needs the task run lock. The view change is journaled before its MVs are
     * inactivated, so failing to take that lock must not stop the inactivation: every MV, the second one and the one
     * above the first included, is still inactivated and journaled.
     */
    @Test
    public void testInactivationGoesOnWhenTaskRunLockIsBusy() throws Exception {
        starRocksAssert.withTable("CREATE TABLE busy_lock_base (k1 int, v1 int)\n" +
                "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1\n" +
                "PROPERTIES ('replication_num' = '1');");
        starRocksAssert.withView("CREATE VIEW busy_lock_view AS SELECT k1, v1 FROM busy_lock_base");
        String mvProps = "DISTRIBUTED BY HASH(k1) BUCKETS 1\nREFRESH DEFERRED MANUAL\n" +
                "PROPERTIES ('replication_num' = '1')\n";
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW busy_lock_mv1\n" + mvProps +
                "AS SELECT k1, v1 FROM busy_lock_view;");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW busy_lock_mv2\n" + mvProps +
                "AS SELECT k1, v1 FROM busy_lock_view;");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW busy_lock_mv3\n" + mvProps +
                "AS SELECT k1, v1 FROM busy_lock_mv1;");
        try {
            List<MaterializedView> mvs = Lists.newArrayList(starRocksAssert.getMv("test", "busy_lock_mv1"),
                    starRocksAssert.getMv("test", "busy_lock_mv2"), starRocksAssert.getMv("test", "busy_lock_mv3"));
            Table base = starRocksAssert.getTable("test", "busy_lock_base");
            for (MaterializedView mv : mvs) {
                Assertions.assertTrue(mv.isActive());
                putStaleVersion(mv, base);
            }
            AtomicBoolean busyLock = new AtomicBoolean(true);
            AtomicInteger lockAttempts = new AtomicInteger();
            new MockUp<TaskRunManager>() {
                @Mock
                public boolean tryTaskRunLock(Invocation invocation) {
                    if (busyLock.get()) {
                        lockAttempts.incrementAndGet();
                        return false;
                    }
                    return invocation.proceed();
                }
            };
            List<AlterMaterializedViewStatusLog> journaled = captureMvStatusJournal();

            starRocksAssert.ddl("ALTER VIEW busy_lock_view AS SELECT k1, v1 + 1 AS v1 FROM busy_lock_base");
            busyLock.set(false);
            // Each wait for the lock can take seconds, under the lock of the view or table that changed: one per MV.
            Assertions.assertTrue(lockAttempts.get() <= mvs.size(), "task run lock attempts: " + lockAttempts.get());

            for (MaterializedView mv : mvs) {
                Assertions.assertFalse(mv.isActive(), mv.getName() + " is still active");
                Assertions.assertFalse(hasVersionMap(mv), mv.getName() + " kept its version map");
                Assertions.assertTrue(journaledInactivation(journaled, mv).isClearVersionMap());
                Assertions.assertEquals(Constants.TaskState.PAUSE,
                        GlobalStateMgr.getCurrentState().getTaskManager().getTask(mv).getState());
            }
        } finally {
            starRocksAssert.dropMaterializedView("busy_lock_mv3");
            starRocksAssert.dropMaterializedView("busy_lock_mv2");
            starRocksAssert.dropMaterializedView("busy_lock_mv1");
            starRocksAssert.dropView("busy_lock_view");
            starRocksAssert.dropTable("busy_lock_base");
        }
    }

    /**
     * The inactivation of the MVs on a base table runs after the base table change is journaled, possibly in the
     * applier of its journal entry: one MV failing must neither stop the others nor reach the caller.
     */
    @Test
    public void testOneFailedInactivationDoesNotStopTheOthers() throws Exception {
        starRocksAssert.withTable("CREATE TABLE one_fail_base (k1 int, v1 int)\n" +
                "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1\n" +
                "PROPERTIES ('replication_num' = '1');");
        String mvProps = "DISTRIBUTED BY HASH(k1) BUCKETS 1\nREFRESH DEFERRED MANUAL\n" +
                "PROPERTIES ('replication_num' = '1')\n";
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW one_fail_mv1\n" + mvProps +
                "AS SELECT k1, v1 FROM one_fail_base;");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW one_fail_mv2\n" + mvProps +
                "AS SELECT k1, v1 FROM one_fail_base;");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW one_fail_above\n" + mvProps +
                "AS SELECT k1, v1 FROM one_fail_mv1;");
        try {
            MaterializedView mv1 = starRocksAssert.getMv("test", "one_fail_mv1");
            MaterializedView mv2 = starRocksAssert.getMv("test", "one_fail_mv2");
            MaterializedView above = starRocksAssert.getMv("test", "one_fail_above");
            OlapTable base = (OlapTable) starRocksAssert.getTable("test", "one_fail_base");
            AtomicBoolean failingMv1 = new AtomicBoolean(true);
            new MockUp<AlterJobMgr>() {
                @Mock
                public AlterJobMgr.AlterMaterializedViewStatusContext prepareAlterMaterializedViewStatus(
                        Invocation invocation, MaterializedView materializedView, String status, String reason,
                        boolean isReplay) {
                    if (failingMv1.get() && materializedView.getId() == mv1.getId()) {
                        throw new SemanticException("injected failure");
                    }
                    return invocation.proceed(materializedView, status, reason, isReplay);
                }
            };
            List<AlterMaterializedViewStatusLog> journaled = captureMvStatusJournal();

            AlterMVJobExecutor.inactiveRelatedMaterializedViewsRecursive(base, Set.of("v1"));
            failingMv1.set(false);

            Assertions.assertFalse(mv2.isActive());
            Assertions.assertTrue(journaledInactivation(journaled, mv2).isClearVersionMap());
            // The MV above the one that failed reads data derived from the changed base table too.
            Assertions.assertFalse(above.isActive(), "the MV above the failed one is still active");
            Assertions.assertTrue(journaledInactivation(journaled, above).isClearVersionMap());
            Assertions.assertEquals(0, mv1.getVersionMapResetEpoch() % 2, "the reset epoch was left odd");
        } finally {
            starRocksAssert.dropMaterializedView("one_fail_above");
            starRocksAssert.dropMaterializedView("one_fail_mv2");
            starRocksAssert.dropMaterializedView("one_fail_mv1");
            starRocksAssert.dropTable("one_fail_base");
        }
    }

    /**
     * Replaying an INACTIVE entry that clears the version map clears it before anything that can fail, and does not
     * need the task run lock: a replaying FE runs no refresh to kill.
     */
    @Test
    public void testReplayInactivationClearsEvenIfTheTransitionFails() throws Exception {
        starRocksAssert.withTable("CREATE TABLE replay_clear_base (k1 int, v1 int)\n" +
                "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1\n" +
                "PROPERTIES ('replication_num' = '1');");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW replay_clear_mv\n" +
                "DISTRIBUTED BY HASH(k1) BUCKETS 1\nREFRESH DEFERRED MANUAL\n" +
                "PROPERTIES ('replication_num' = '1')\n" +
                "AS SELECT k1, v1 FROM replay_clear_base;");
        try {
            MaterializedView mv = starRocksAssert.getMv("test", "replay_clear_mv");
            Table base = starRocksAssert.getTable("test", "replay_clear_base");
            AlterMaterializedViewStatusLog log = new AlterMaterializedViewStatusLog(mv.getDbId(), mv.getId(),
                    AlterMaterializedViewStatusClause.INACTIVE,
                    MaterializedViewExceptions.inactiveReasonForColumnChanged(Set.of("v1")));
            log.setClearVersionMap(true);

            // The task run lock is never taken on replay.
            AtomicBoolean noTaskRunLock = new AtomicBoolean(true);
            new MockUp<TaskRunManager>() {
                @Mock
                public boolean tryTaskRunLock(Invocation invocation) {
                    if (noTaskRunLock.get()) {
                        throw new AssertionError("replay took the task run lock");
                    }
                    return invocation.proceed();
                }
            };
            putStaleVersion(mv, base);
            currentState.getAlterJobMgr().replayAlterMaterializedViewStatus(log);
            noTaskRunLock.set(false);
            Assertions.assertFalse(mv.isActive());
            Assertions.assertFalse(hasVersionMap(mv));

            // A transition that fails still leaves the version map cleared.
            mv.setActive();
            putStaleVersion(mv, base);
            AtomicBoolean failingPrepare = new AtomicBoolean(true);
            new MockUp<AlterJobMgr>() {
                @Mock
                public AlterJobMgr.AlterMaterializedViewStatusContext prepareAlterMaterializedViewStatus(
                        Invocation invocation, MaterializedView materializedView, String status, String reason,
                        boolean isReplay) {
                    if (failingPrepare.get()) {
                        throw new SemanticException("injected failure");
                    }
                    return invocation.proceed(materializedView, status, reason, isReplay);
                }
            };
            currentState.getAlterJobMgr().replayAlterMaterializedViewStatus(log);
            failingPrepare.set(false);
            Assertions.assertFalse(mv.isActive());
            Assertions.assertFalse(hasVersionMap(mv));
        } finally {
            starRocksAssert.dropMaterializedView("replay_clear_mv");
            starRocksAssert.dropTable("replay_clear_base");
        }
    }

    private static AlterMaterializedViewStatusLog withoutClearVersionMap(AlterMaterializedViewStatusLog log) {
        JsonObject json = GsonUtils.GSON.toJsonTree(log).getAsJsonObject();
        Assertions.assertTrue(json.has("clearVersionMap"), "the current version must write clearVersionMap");
        json.remove("clearVersionMap");
        return GsonUtils.GSON.fromJson(json, AlterMaterializedViewStatusLog.class);
    }

    /**
     * INACTIVE entries written before the version map clear was journaled carry no clear flag, although that leader
     * had cleared the map in memory on every inactivation but a manual one: replay does the same.
     */
    @Test
    public void testVersionMapClearOfOldInactiveEntries() throws Exception {
        starRocksAssert.withTable("CREATE TABLE old_format_base (k1 int, v1 int)\n" +
                "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1\n" +
                "PROPERTIES ('replication_num' = '1');");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW old_format_mv\n" +
                "DISTRIBUTED BY HASH(k1) BUCKETS 1\nREFRESH DEFERRED MANUAL\n" +
                "PROPERTIES ('replication_num' = '1')\n" +
                "AS SELECT k1, v1 FROM old_format_base;");
        try {
            MaterializedView mv = starRocksAssert.getMv("test", "old_format_mv");
            Table base = starRocksAssert.getTable("test", "old_format_base");
            String columnChanged = MaterializedViewExceptions.inactiveReasonForColumnChanged(Set.of("v1"));

            // An old automatic INACTIVE entry clears on replay.
            AlterMaterializedViewStatusLog oldAutomatic = withoutClearVersionMap(new AlterMaterializedViewStatusLog(
                    mv.getDbId(), mv.getId(), AlterMaterializedViewStatusClause.INACTIVE, columnChanged));
            Assertions.assertTrue(oldAutomatic.isClearVersionMapUnset());
            putStaleVersion(mv, base);
            currentState.getAlterJobMgr().replayAlterMaterializedViewStatus(oldAutomatic);
            Assertions.assertFalse(mv.isActive());
            Assertions.assertFalse(hasVersionMap(mv));

            // An old manual one does not.
            for (String reason : List.of(AlterJobMgr.MANUAL_INACTIVE_MV_REASON, "")) {
                mv.setActive();
                putStaleVersion(mv, base);
                AlterMaterializedViewStatusLog oldManual = withoutClearVersionMap(new AlterMaterializedViewStatusLog(
                        mv.getDbId(), mv.getId(), AlterMaterializedViewStatusClause.INACTIVE, reason));
                currentState.getAlterJobMgr().replayAlterMaterializedViewStatus(oldManual);
                Assertions.assertFalse(mv.isActive());
                Assertions.assertTrue(hasVersionMap(mv), "a manual inactivation kept the version map");
            }
        } finally {
            starRocksAssert.dropMaterializedView("old_format_mv");
            starRocksAssert.dropTable("old_format_base");
        }
    }

    /**
     * A replayed entry for an MV whose database is gone is skipped.
     */
    @Test
    public void testReplayStatusEntryOfADroppedDatabase() {
        AlterMaterializedViewStatusLog orphan = new AlterMaterializedViewStatusLog(Long.MAX_VALUE - 1, 1L,
                AlterMaterializedViewStatusClause.INACTIVE, "base table dropped");
        Assertions.assertDoesNotThrow(() -> currentState.getAlterJobMgr().replayAlterMaterializedViewStatus(orphan));
    }

    /**
     * A refresh that finds a base table of an external catalog gone inactivates its MV: the inactivation is
     * journaled, with the clear of the version map, so that followers and the next leader do not keep the MV active.
     * But the task is not suspended, so that the next refresh tries to activate the MV again.
     */
    @Test
    public void testRefreshPathInactivationIsJournaled() throws Exception {
        starRocksAssert.withTable("CREATE TABLE refresh_gone_base (k1 int, v1 int)\n" +
                "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1\n" +
                "PROPERTIES ('replication_num' = '1');");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW refresh_gone_mv\n" +
                "DISTRIBUTED BY HASH(k1) BUCKETS 1\nREFRESH DEFERRED MANUAL\n" +
                "PROPERTIES ('replication_num' = '1')\n" +
                "AS SELECT k1, v1 FROM refresh_gone_base;");
        try {
            MaterializedView mv = starRocksAssert.getMv("test", "refresh_gone_mv");
            Table base = starRocksAssert.getTable("test", "refresh_gone_base");
            putStaleVersion(mv, base);
            // Make the base table look like a dropped table of an external catalog.
            AtomicBoolean tableGone = new AtomicBoolean(true);
            new MockUp<MvUtils>() {
                @Mock
                public Optional<Table> getTable(Invocation invocation, BaseTableInfo baseTableInfo) {
                    return tableGone.get() ? Optional.empty() : invocation.proceed(baseTableInfo);
                }
            };
            new MockUp<CatalogMgr>() {
                @Mock
                public boolean isInternalCatalog(Invocation invocation, String name) {
                    return !tableGone.get() && (boolean) invocation.proceed(name);
                }
            };
            List<AlterMaterializedViewStatusLog> journaled = captureMvStatusJournal();

            MVRefreshSchemaChecker.checkExternalBaseSchemaCompat(mv);
            tableGone.set(false);

            Assertions.assertFalse(mv.isActive());
            Assertions.assertFalse(hasVersionMap(mv));
            AlterMaterializedViewStatusLog log = journaledInactivation(journaled, mv);
            Assertions.assertTrue(log.isClearVersionMap());
            Assertions.assertEquals(mv.getInactiveReason(), log.getReason());
            Assertions.assertEquals(0, mv.getVersionMapResetEpoch() % 2, "the reset epoch was left odd");
            // The task stays scheduled, here and on every FE that replays the entry, so that the next refresh
            // activates the MV again once the table is back: an ETL job dropping and creating it again is enough to
            // get here.
            Assertions.assertTrue(log.isKeepTaskScheduled());
            Task task = GlobalStateMgr.getCurrentState().getTaskManager().getTask(mv);
            Constants.TaskState state = task.getState();
            Assertions.assertNotEquals(Constants.TaskState.PAUSE, state);
            currentState.getAlterJobMgr().replayAlterMaterializedViewStatus(log);
            Assertions.assertEquals(state, task.getState(), "replaying the inactivation suspended the task");
            Assertions.assertFalse(mv.isActive());
            MVActiveChecker.tryToActivate(mv);
            // MVActiveChecker.tryToActivate removes the thread's context when it is done.
            connectContext.setThreadLocalInfo();
            Assertions.assertTrue(mv.isActive(), mv.getInactiveReason());
        } finally {
            starRocksAssert.dropMaterializedView("refresh_gone_mv");
            starRocksAssert.dropTable("refresh_gone_base");
        }
    }

    /**
     * A refresh that finds its base table gone may get there after its MV was dropped: it journals nothing then, and a
     * replayed entry for an MV whose database is gone is skipped.
     */
    @Test
    public void testRefreshPathInactivationOfADroppedMv() throws Exception {
        starRocksAssert.withTable("CREATE TABLE dropped_mv_base (k1 int, v1 int)\n" +
                "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1\n" +
                "PROPERTIES ('replication_num' = '1');");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW dropped_mv\n" +
                "DISTRIBUTED BY HASH(k1) BUCKETS 1\nREFRESH DEFERRED MANUAL\n" +
                "PROPERTIES ('replication_num' = '1')\n" +
                "AS SELECT k1, v1 FROM dropped_mv_base;");
        try {
            MaterializedView mv = starRocksAssert.getMv("test", "dropped_mv");
            starRocksAssert.dropMaterializedView("dropped_mv");
            List<AlterMaterializedViewStatusLog> journaled = captureMvStatusJournal();

            AlterMVJobExecutor.inactiveMvFromRefresh(mv,
                    MaterializedViewExceptions.inactiveReasonForBaseTableNotExists("dropped_mv_base"));
            Assertions.assertTrue(journaled.isEmpty(), journaled.toString());

            AlterMaterializedViewStatusLog orphan = new AlterMaterializedViewStatusLog(Long.MAX_VALUE - 1, mv.getId(),
                    AlterMaterializedViewStatusClause.INACTIVE, "base table dropped");
            currentState.getAlterJobMgr().replayAlterMaterializedViewStatus(orphan);
        } finally {
            starRocksAssert.dropTable("dropped_mv_base");
        }
    }
}
