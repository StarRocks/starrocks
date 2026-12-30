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

package com.starrocks.sql.plan;

import com.starrocks.analysis.Expr;
import com.starrocks.analysis.IntLiteral;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Type;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.hive.MockedHiveMetadata;
import com.starrocks.mysql.MysqlChannel;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ConnectProcessor;
import com.starrocks.qe.OriginStatement;
import com.starrocks.qe.PrepareStmtContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.sql.PrepareStmtPlanner;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.ExecuteStmt;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TExplainLevel;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Every EXECUTE has to look up the tables, views and files its statement names, as the same query sent on its own does.
 */
public class PreparedStatementNamesTest extends ConnectorPlanTestBase {
    private static final AtomicInteger NEXT_STMT_ID = new AtomicInteger();

    @BeforeAll
    public static void beforeClass() throws Exception {
        ConnectorPlanTestBase.beforeClass();
        for (String table : List.of("names_a", "names_b", "names_c")) {
            starRocksAssert.withTable("CREATE TABLE " + table + " (id INT NOT NULL, v INT, s VARCHAR(20)) "
                    + "PRIMARY KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')");
        }
    }

    @BeforeEach
    public void createView() throws Exception {
        starRocksAssert.withView("CREATE VIEW names_v AS SELECT id, v, s FROM names_a");
    }

    @AfterEach
    public void dropView() throws Exception {
        starRocksAssert.dropView("names_v");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT v FROM names_v WHERE id = ?",
            "SELECT * FROM names_v x WHERE x.id = ?",
            "SELECT max(v) FROM names_v WHERE id >= ? GROUP BY s HAVING count(*) > 1 ORDER BY 1 LIMIT 3",
            "SELECT c.v, x.v FROM names_c c JOIN names_v x ON c.id = x.id WHERE c.id = ?",
            "SELECT c.v, x.v FROM names_v x LEFT JOIN names_c c USING (id) WHERE x.id = ?",
            "SELECT x.v FROM names_c c, names_v x, names_v y WHERE c.id = x.id AND x.id = y.id AND c.id = ?",
            "SELECT * FROM (SELECT id, sum(v) FROM names_v GROUP BY id) t WHERE id = ?",
            "WITH w AS (SELECT id, v FROM names_v) SELECT x.v, y.v FROM w x JOIN w y ON x.id = y.id WHERE x.id = ?",
            "WITH w AS (SELECT * FROM names_v), u AS (SELECT * FROM w) SELECT u.v FROM u JOIN w USING (id) WHERE id = ?",
            "WITH w (a, b, c) AS (SELECT * FROM names_v) SELECT b FROM w WHERE a = ?",
            "WITH w AS (SELECT * FROM names_v) (SELECT v FROM w WHERE id = ?) LIMIT 1",
            "WITH w AS (SELECT * FROM names_v) SELECT v FROM w WHERE id = ? UNION ALL SELECT id FROM w",
            "SELECT v FROM names_c WHERE v IN (WITH w AS (SELECT * FROM names_v) SELECT x.v FROM w x, w y WHERE x.id > ?)",
            "SELECT id FROM names_c WHERE id = ? UNION ALL SELECT id FROM names_v",
            "SELECT v FROM names_c WHERE v IN (SELECT v FROM names_v WHERE id > ?)",
            "SELECT v FROM names_c WHERE EXISTS (SELECT 1 FROM names_v WHERE names_v.id = names_c.id AND v > ?)",
            "SELECT id, (SELECT max(v) FROM names_v WHERE id > ?) FROM names_c",
            "SELECT id, count(*) FROM names_c GROUP BY id HAVING count(*) > (SELECT max(v) FROM names_v WHERE id > ?)"})
    public void testExecuteReadsTheCurrentBodyOfAView(String query) throws Exception {
        Prepared prepared = prepare(query);
        String onA = explain(prepared.execute(1));
        Assertions.assertTrue(onA.contains("TABLE: names_a"), onA);

        starRocksAssert.ddl("ALTER VIEW names_v AS SELECT id, v, s FROM names_b");
        for (int id = 2; id < 4; id++) {
            Assertions.assertEquals(explain(planAlone(query, id)), explain(prepared.execute(id)));
        }
        String onB = explain(prepared.execute(4));
        Assertions.assertTrue(onB.contains("TABLE: names_b") && !onB.contains("TABLE: names_a"), onB);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT w FROM names_outer WHERE id = ?",
            "SELECT * FROM names_v PIVOT (sum(v) FOR s IN ('x', 'y')) WHERE id = ?"})
    public void testExecuteReadsTheCurrentBodyOfAViewBelowAnotherRelation(String query) throws Exception {
        starRocksAssert.withView("CREATE VIEW names_outer AS SELECT id, v + 1 AS w FROM names_v");
        try {
            Prepared prepared = prepare(query);
            Assertions.assertTrue(explain(prepared.execute(1)).contains("TABLE: names_a"));
            starRocksAssert.ddl("ALTER VIEW names_v AS SELECT id, v, s FROM names_b");
            Assertions.assertTrue(explain(prepared.execute(1)).contains("TABLE: names_b"));
        } finally {
            starRocksAssert.dropView("names_outer");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT * FROM names_v WHERE id = ?",
            "SELECT * FROM (SELECT * FROM names_v) t WHERE id = ?",
            "WITH w AS (SELECT * FROM names_v) SELECT * FROM w WHERE id = ?",
            "WITH w AS (SELECT * FROM names_v), u AS (SELECT * FROM w) SELECT x.* FROM u x JOIN w y ON x.id = y.id "
                    + "WHERE x.id = ?"})
    public void testExecuteReturnsTheCurrentColumnsOfAView(String query) throws Exception {
        Prepared prepared = prepare(query);
        Assertions.assertEquals(List.of("id", "v", "s"), prepared.execute(1).getColNames());
        starRocksAssert.ddl("ALTER VIEW names_v AS SELECT id, s AS v, v AS n, 1 AS one FROM names_b");
        ExecPlan plan = prepared.execute(1);
        Assertions.assertEquals(List.of("id", "v", "n", "one"), plan.getColNames());
        Assertions.assertEquals(explain(planAlone(query, 1)), explain(plan));
    }

    // Analysis replaces an alias or an ordinal by the expression it stands for. What it stands for is up to the
    // columns of the view, a column goes before an alias of the same name for example.
    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT v + 1 AS x, x * 2 FROM names_v WHERE id = ?",
            "SELECT * FROM names_v WHERE id >= ? ORDER BY 2",
            "SELECT v AS x, count(*) FROM names_v WHERE id >= ? GROUP BY v HAVING x > 5",
            "SELECT v + 1 AS x, count(*) FROM names_v WHERE id >= ? GROUP BY x",
            "SELECT v + 1 AS x FROM names_v WHERE id >= ? ORDER BY x + 1",
            "SELECT * FROM names_c JOIN names_v USING (id, v) WHERE id >= ?"})
    public void testExecuteReadsTheStatementAsItWasWritten(String query) throws Exception {
        Prepared prepared = prepare(query);
        for (String columns : List.of("id, v, s", "id, s, v, 100 AS x", "s, v, id", "id, v, s")) {
            starRocksAssert.ddl("ALTER VIEW names_v AS SELECT " + columns + " FROM names_b");
            for (int i = 0; i < 2; i++) {
                Assertions.assertEquals(explainOrError(() -> planAlone(query, 1)),
                        explainOrError(() -> prepared.execute(1)), "names_v is " + columns);
            }
        }
    }

    @Test
    public void testExecuteFollowsANameFromATableToAView() throws Exception {
        String createTable = "CREATE TABLE names_x (id INT NOT NULL, v INT) PRIMARY KEY(id) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')";
        starRocksAssert.withTable(createTable);
        Prepared prepared = prepare("SELECT v FROM names_x WHERE id = ?");
        Assertions.assertSame(prepared.execute(1).getPhysicalPlan(), prepared.execute(2).getPhysicalPlan());
        for (int i = 0; i < 2; i++) {
            starRocksAssert.dropTable("names_x");
            starRocksAssert.withView("CREATE VIEW names_x AS SELECT id, v FROM names_b");
            Assertions.assertTrue(explain(prepared.execute(1)).contains("TABLE: names_b"));
            Assertions.assertTrue(explain(prepared.execute(2)).contains("TABLE: names_b"));
            starRocksAssert.dropView("names_x");
            starRocksAssert.withTable(createTable);
            Assertions.assertTrue(explain(prepared.execute(1)).contains("TABLE: names_x"));
        }
        starRocksAssert.dropTable("names_x");
    }

    @Test
    public void testExecuteKeepsTheSessionOfPrepare() throws Exception {
        String onView = "WITH w AS (SELECT * FROM names_v) SELECT w.s || 'x' FROM w, names_c c WHERE w.id = c.id AND w.id = ?";
        String onTable = "SELECT c.v, r_name FROM names_c c, hive0.tpch.region WHERE c.id = ?";
        long sqlMode = connectContext.getSessionVariable().getSqlMode();
        starRocksAssert.withDatabase("names_other");
        starRocksAssert.withView("CREATE VIEW names_other.names_v AS SELECT id, v, s FROM test.names_b");
        try {
            connectContext.getSessionVariable().setSqlMode(sqlMode | SqlModeHelper.MODE_PIPES_AS_CONCAT);
            String planOnView = explain(planAlone(onView, 1));
            Assertions.assertTrue(planOnView.contains("concat") && planOnView.contains("TABLE: names_a"), planOnView);
            String planOnTable = explain(planAlone(onTable, 1));
            Prepared preparedOnView = prepare(onView);
            Prepared preparedOnTable = prepare(onTable);

            connectContext.getSessionVariable().setSqlMode(sqlMode & ~SqlModeHelper.MODE_PIPES_AS_CONCAT);
            connectContext.setDatabase("names_other");
            Assertions.assertEquals(planOnView, explain(preparedOnView.execute(1)));
            Assertions.assertEquals(planOnTable, explain(preparedOnTable.execute(1)));
            connectContext.setCurrentCatalog("hive0");
            connectContext.setDatabase("tpch");
            Assertions.assertEquals(planOnView, explain(preparedOnView.execute(1)));
            Assertions.assertEquals(planOnTable, explain(preparedOnTable.execute(1)));
        } finally {
            connectContext.setCurrentCatalog(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME);
            connectContext.setDatabase("test");
            connectContext.getSessionVariable().setSqlMode(sqlMode);
            starRocksAssert.dropDatabase("names_other");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT * FROM names_v PIVOT (sum(v) FOR s IN ('x', 'y')) WHERE id = ?",
            "SELECT count(*) FROM names_v WHERE id > ? GROUP BY (SELECT max(v) FROM names_b)",
            "SELECT count(*) FROM names_v WHERE id > ? GROUP BY ROLLUP ((SELECT max(v) FROM names_b))",
            "SELECT count(*) FROM names_v WHERE id > ? GROUP BY CUBE ((SELECT max(v) FROM names_b))",
            "SELECT count(*) FROM names_v WHERE id > ? GROUP BY GROUPING SETS (((SELECT max(v) FROM names_b)), ())"})
    public void testExecuteKeepsNamesBelowPivotAndGroupByInPrepareDatabase(String query) throws Exception {
        starRocksAssert.withDatabase("names_other");
        try {
            starRocksAssert.withView("CREATE VIEW names_other.names_v AS SELECT id, v, s FROM test.names_c");
            starRocksAssert.withView("CREATE VIEW names_other.names_b AS SELECT id, v, s FROM test.names_c");
            String expected = explain(planAlone(query, 1));
            Prepared prepared = prepare(query);

            connectContext.setDatabase("names_other");
            for (int i = 0; i < 2; i++) {
                String actual = explain(prepared.execute(1));
                Assertions.assertEquals(expected, actual);
                Assertions.assertFalse(actual.contains("TABLE: names_c"), actual);
            }
        } finally {
            connectContext.setDatabase("test");
            starRocksAssert.dropDatabase("names_other");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "(SELECT max(v) FROM names_v)",
            "ROLLUP ((SELECT max(v) FROM names_v))",
            "CUBE ((SELECT max(v) FROM names_v))",
            "GROUPING SETS (((SELECT max(v) FROM names_v)), ())"})
    public void testExecuteReadsTheCurrentViewInGroupBySubquery(String grouping) throws Exception {
        String query = "SELECT count(*) FROM names_c WHERE id > ? GROUP BY " + grouping;
        Prepared prepared = prepare(query);
        Assertions.assertTrue(explain(prepared.execute(1)).contains("TABLE: names_a"));

        starRocksAssert.ddl("ALTER VIEW names_v AS SELECT id, v, s FROM names_b");
        String expected = explain(planAlone(query, 1));
        for (int i = 0; i < 2; i++) {
            String actual = explain(prepared.execute(1));
            Assertions.assertEquals(expected, actual);
            Assertions.assertTrue(actual.contains("TABLE: names_b") && !actual.contains("TABLE: names_a"), actual);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT id, v FROM names_a",
            "SELECT id, v FROM default_catalog.test.names_a",
            "SELECT id, v FROM names_v",
            "WITH w AS (SELECT * FROM names_a) SELECT id, (SELECT max(v) FROM w) AS v FROM names_c",
            "SELECT id, r_name AS v FROM names_a, hive0.tpch.region"})
    public void testAViewIsReadFromAnotherCatalog(String body) throws Exception {
        starRocksAssert.withView("CREATE VIEW names_x AS " + body);
        try {
            String query = "SELECT * FROM default_catalog.test.names_x WHERE id > ?";
            String expected = explain(planAlone(query, 1));
            Assertions.assertTrue(expected.contains("TABLE: names_a"), expected);
            connectContext.setCurrentCatalog("hive0");
            connectContext.setDatabase("tpch");
            Assertions.assertEquals(expected, explain(planAlone(query, 1)));
        } finally {
            connectContext.setCurrentCatalog(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME);
            connectContext.setDatabase("test");
            starRocksAssert.dropView("names_x");
        }
    }

    @Test
    public void testExecuteKeepsTheHintsOfTheStatement() throws Exception {
        Prepared prepared = prepareFromPacket("SELECT /*+ SET_VAR(query_timeout = 7) */ v FROM names_v WHERE id = ?", 0);
        PrepareStmtContext context = connectContext.getPreparedStmt(prepared.stmt().getName());
        for (int i = 0; i < 2; i++) {
            prepared.execute(1);
            Assertions.assertEquals(prepared.stmt().getInnerStmt().getAllQueryScopeHints().get(0).getValue(),
                    context.getStmtToExecute(connectContext).getInnerStmt().getAllQueryScopeHints().get(0).getValue());
        }
    }

    // a hint takes effect after its own statement is parsed: || is OR here
    @ParameterizedTest
    @ValueSource(strings = {
            "PREPARE names_text FROM %s", "PREPARE names_text FROM '%s'", "%s"})
    public void testExecuteReadsTheTextWithoutTheModeOfItsHint(String packet) throws Exception {
        String query = "SELECT /*+ SET_VAR(sql_mode = \"PIPES_AS_CONCAT\") */ id || v FROM names_v WHERE id > 1";
        String expected = explain(planAlone(query, 1));
        Assertions.assertTrue(expected.contains(" OR "), expected);
        Prepared prepared = prepareFromPacket(packet.formatted(query), 0);
        for (int i = 0; i < 2; i++) {
            Assertions.assertEquals(expected, explain(prepared.execute(List.of())));
        }
    }

    // a packet is parsed as a whole, before the SET in it runs
    @Test
    public void testExecuteReadsTheTextWithTheModeItsPacketWasParsedWith() throws Exception {
        String query = "SELECT id || v FROM names_v WHERE id > 1";
        String expected = explain(planAlone(query, 1));
        long sqlMode = connectContext.getSessionVariable().getSqlMode();
        new MockUp<MysqlChannel>() {
            @Mock
            public void sendAndFlush(ByteBuffer packet) {
                // there is no client to answer
            }
        };
        try {
            newQuery();
            ConnectProcessor processor = new ConnectProcessor(connectContext);
            Deencapsulation.setField(processor, "packetBuf", ByteBuffer.wrap(
                    ("\3SET sql_mode = 'PIPES_AS_CONCAT'; PREPARE names_packet FROM " + query).getBytes(StandardCharsets.UTF_8)));
            Deencapsulation.invoke(processor, "handleQuery");
            Assertions.assertFalse(connectContext.getState().isError(), connectContext.getState().getErrorMessage());
            Assertions.assertTrue(SqlModeHelper.check(connectContext.getSessionVariable().getSqlMode(),
                    SqlModeHelper.MODE_PIPES_AS_CONCAT));
            Prepared prepared = new Prepared(connectContext.getPreparedStmt("names_packet").getStmt());
            Assertions.assertEquals(expected, explain(prepared.execute(List.of())));
        } finally {
            connectContext.getSessionVariable().setSqlMode(sqlMode);
        }
    }

    @Test
    public void testExecuteKeepsTheDialectOfPrepare() throws Exception {
        SessionVariable variables = connectContext.getSessionVariable();
        String dialect = variables.getSqlDialect();
        String query = "SELECT approx_distinct(v) FROM names_v WHERE id > 1";
        try {
            Assertions.assertThrows(SemanticException.class, () -> planAlone(query, 1));
            variables.setSqlDialect("trino");
            String expected = explain(planAlone(query, 1));
            Prepared trino = prepareFromPacket(query, 0);
            // the Trino parser does not know PREPARE and leaves it to the other one
            Prepared downgraded = prepare("SELECT v FROM names_v WHERE id = ?");
            variables.setSqlDialect("starrocks");
            variables.setEnableDialectDowngrade(false);
            for (int i = 0; i < 2; i++) {
                Assertions.assertEquals(expected, explain(trino.execute(List.of())));
                Assertions.assertTrue(explain(downgraded.execute(1)).contains("TABLE: names_a"));
            }
        } finally {
            variables.setEnableDialectDowngrade(true);
            variables.setSqlDialect(dialect);
            connectContext.setRelationAliasCaseInSensitive(false);
        }
    }

    // the text to parse again is the whole packet: PREPARE itself, a bare query, or one of several statements
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "PREPARE names_text FROM SELECT v FROM names_v WHERE id > 1 | 0",
            "PREPARE names_text FROM 'SELECT v FROM names_v WHERE id > ?' | 0",
            "SELECT v FROM names_v WHERE id > ? | 0",
            "SELECT v FROM names_v WHERE id > 1 | 0",
            "SELECT 1; PREPARE names_text FROM SELECT v FROM names_v WHERE id > ?; SELECT 2 | 1"})
    public void testExecuteOfEveryWayToPrepare(String packet, int idx) throws Exception {
        Prepared prepared = prepareFromPacket(packet, idx);
        List<Expr> params = prepared.stmt().getParameters().isEmpty() ? List.of() : params(1);
        Assertions.assertTrue(explain(prepared.execute(params)).contains("TABLE: names_a"));
        starRocksAssert.ddl("ALTER VIEW names_v AS SELECT id, v, s FROM names_b");
        Assertions.assertEquals(explain(planAlone("SELECT v FROM names_v WHERE id > ?", 1)),
                explain(prepared.execute(params)));
    }

    @Test
    public void testExecuteFollowsANameFromAViewToATable() throws Exception {
        Prepared prepared = prepare("SELECT v FROM names_x WHERE id = ?", "CREATE VIEW names_x AS SELECT id, v FROM names_a");
        Assertions.assertTrue(explain(prepared.execute(1)).contains("TABLE: names_a"));
        starRocksAssert.dropView("names_x");
        starRocksAssert.withTable("CREATE TABLE names_x (id INT NOT NULL, v INT) PRIMARY KEY(id) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')");
        try {
            Assertions.assertTrue(explain(prepared.execute(1)).contains("TABLE: names_x"));
            Assertions.assertTrue(explain(prepared.execute(2)).contains("TABLE: names_x"));
            // a point query on a table by now, so its plan is reused
            Assertions.assertSame(prepared.execute(3).getPhysicalPlan(), prepared.execute(4).getPhysicalPlan());
        } finally {
            starRocksAssert.dropTable("names_x");
        }
    }

    @Test
    public void testExecuteRecoversWhenAViewIsCreatedAgain() throws Exception {
        Prepared prepared = prepare("SELECT v FROM names_x WHERE id = ?", "CREATE VIEW names_x AS SELECT id, v FROM names_a");
        starRocksAssert.dropView("names_x");
        for (int i = 0; i < 2; i++) {
            SemanticException e = Assertions.assertThrows(SemanticException.class, () -> prepared.execute(1));
            Assertions.assertTrue(e.getMessage().contains("Unknown table 'test.names_x'"), e.getMessage());
        }
        starRocksAssert.withView("CREATE VIEW names_x AS SELECT id, v FROM names_b");
        try {
            Assertions.assertTrue(explain(prepared.execute(1)).contains("TABLE: names_b"));
        } finally {
            starRocksAssert.dropView("names_x");
        }
    }

    @Test
    public void testExecuteReadsTheCurrentColumnsOfAnExternalTable() throws Exception {
        boolean[] recreated = {false};
        new MockUp<MockedHiveMetadata>() {
            @Mock
            public Table getTable(Invocation invocation, ConnectContext context, String dbName, String tblName) {
                return invocation.proceed(context, dbName, recreated[0] && tblName.equals("region") ? "nation" : tblName);
            }
        };
        Prepared prepared = prepare("SELECT * FROM hive0.tpch.region WHERE 1 = ?");
        Assertions.assertEquals(List.of("r_regionkey", "r_name", "r_comment"), prepared.execute(1).getColNames());
        recreated[0] = true;
        Assertions.assertEquals(List.of("n_nationkey", "n_name", "n_regionkey", "n_comment"),
                prepared.execute(1).getColNames());
    }

    @Test
    public void testExecuteListsTheCurrentFiles() throws Exception {
        Path dir = Files.createDirectory(temp.toPath().resolve("names_files"));
        Files.createFile(dir.resolve("first"));
        Prepared prepared = prepare("SELECT PATH FROM FILES('path'='file://" + dir + "/*', 'list_files_only'='true') "
                + "WHERE 1 = ?");
        Assertions.assertEquals(1, StringUtils.countMatches(explain(prepared.execute(1)), "'file:"));
        Files.createFile(dir.resolve("second"));
        Assertions.assertEquals(2, StringUtils.countMatches(explain(prepared.execute(1)), "'file:"));
    }

    private record Prepared(PrepareStmt stmt) {
        ExecPlan execute(int value) {
            return execute(params(value));
        }

        ExecPlan execute(List<Expr> params) {
            newQuery();
            ExecuteStmt execute = new ExecuteStmt(stmt.getName(), params);
            Analyzer.analyze(execute, connectContext);
            PrepareStmt toExecute = connectContext.getPreparedStmt(stmt.getName()).getStmtToExecute(connectContext);
            return PrepareStmtPlanner.plan(execute, toExecute.assignValues(execute.getParamsExpr()), connectContext);
        }
    }

    private static Prepared prepare(String query, String... ddl) throws Exception {
        for (String sql : ddl) {
            starRocksAssert.withView(sql);
        }
        return prepareFromPacket("PREPARE names_" + NEXT_STMT_ID.incrementAndGet() + " FROM " + query, 0);
    }

    // what ConnectProcessor makes of a packet
    private static Prepared prepareFromPacket(String packet, int idx) throws Exception {
        StatementBase parsed = SqlParser.parse(packet, connectContext.getSessionVariable()).get(idx);
        PrepareStmt stmt = parsed instanceof PrepareStmt prepare ? prepare : new PrepareStmt("", parsed, List.of());
        if (stmt.getName().isEmpty()) {
            stmt.setName("names_text");
        }
        stmt.setOrigStmt(new OriginStatement(packet, idx));
        newQuery();
        connectContext.getState().reset();
        new StmtExecutor(connectContext, stmt).execute();
        Assertions.assertFalse(connectContext.getState().isError(), connectContext.getState().getErrorMessage());
        return new Prepared(stmt);
    }

    private static ExecPlan planAlone(String query, int value) throws Exception {
        newQuery();
        return StatementPlanner.plan(SqlParser.parse(query.replace("?", String.valueOf(value)),
                connectContext.getSessionVariable()).get(0), connectContext);
    }

    private static void newQuery() {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setThreadLocalInfo();
    }

    private static List<Expr> params(int value) {
        return List.of(new IntLiteral(value, Type.INT));
    }

    private static String explainOrError(Callable<ExecPlan> plan) throws Exception {
        try {
            return explain(plan.call());
        } catch (SemanticException e) {
            // PREPARE ... FROM moves the query to the right
            return e.getMessage().replaceAll(" from line \\d+, column \\d+ to line \\d+, column \\d+", "");
        }
    }

    private static String explain(ExecPlan plan) {
        return plan.getExplainString(TExplainLevel.NORMAL);
    }
}
