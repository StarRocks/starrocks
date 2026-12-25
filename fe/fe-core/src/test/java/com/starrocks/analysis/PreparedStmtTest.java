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

import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.Status;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.mysql.MysqlCommand;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.PrepareStmtContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.PrepareStmtPlanner;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.ExecuteStmt;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.UserVariable;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.UserVariableHint;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class PreparedStmtTest{
    private static ConnectContext ctx;
    private static StarRocksAssert starRocksAssert;
    private static String createTable = "CREATE TABLE `prepare_stmt` (\n" +
            "  `c0` varchar(24) NOT NULL COMMENT \"\",\n" +
            "  `c1` decimal128(24, 5) NOT NULL COMMENT \"\",\n" +
            "  `c2` decimal128(24, 2) NOT NULL COMMENT \"\"\n" +
            ") ENGINE=OLAP \n" +
            "DUPLICATE KEY(`c0`)\n" +
            "COMMENT \"OLAP\"\n" +
            "DISTRIBUTED BY HASH(`c0`) BUCKETS 1 \n" +
            "PROPERTIES (\n" +
            "\"replication_num\" = \"1\",\n" +
            "\"in_memory\" = \"false\",\n" +
            "\"storage_format\" = \"DEFAULT\",\n" +
            "\"enable_persistent_index\" = \"true\",\n" +
            "\"replicated_storage\" = \"true\",\n" +
            "\"compression\" = \"LZ4\"\n" +
            "); ";


    @BeforeAll
    public static void setUp() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        ctx = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(ctx);
        starRocksAssert.withDatabase("demo").useDatabase("demo");
        starRocksAssert.withTable(createTable);
    }

    @Test
    public void testParser() throws Exception {
        String sql1 = "PREPARE stmt2 FROM select * from demo.prepare_stmt where c1 = ? and c2 = ?;";
        String sql2 = "PREPARE stmt3 FROM 'select * from demo.prepare_stmt';";
        String sql3 = "execute stmt3;";
        String sql4 = "execute stmt2 using @i;";

        PrepareStmt stmt1 = (PrepareStmt) UtFrameUtils.parseStmtWithNewParser(sql1, ctx);
        PrepareStmt stmt2 = (PrepareStmt) UtFrameUtils.parseStmtWithNewParser(sql2, ctx);
        Assertions.assertEquals(2, stmt1.getParameters().size());
        Assertions.assertEquals(0, stmt2.getParameters().size());
        Assertions.assertThrows(StarRocksPlannerException.class, () -> UtFrameUtils.parseStmtWithNewParser(sql3, ctx));

        ctx.putPreparedStmt("stmt2", new PrepareStmtContext(stmt2, ctx, null));
        Assertions.assertThrows(AnalysisException.class, () -> UtFrameUtils.parseStmtWithNewParser(sql4, ctx));
    }

    @Test
    public void testIsQuery() throws Exception {
        String selectSql = "select * from demo.prepare_stmt";
        QueryStatement queryStatement = (QueryStatement) UtFrameUtils.parseStmtWithNewParser(selectSql, ctx);
        Assertions.assertEquals(true, ctx.isQueryStmt(queryStatement));

        String prepareSql = "PREPARE stmt FROM select * from demo.prepare_stmt";
        PrepareStmt prepareStmt = (PrepareStmt) UtFrameUtils.parseStmtWithNewParser(prepareSql, ctx);
        Assertions.assertEquals(false, ctx.isQueryStmt(prepareStmt));

        ctx.putPreparedStmt("stmt", new PrepareStmtContext(prepareStmt, ctx, null));
        Assertions.assertEquals(true, ctx.isQueryStmt(new ExecuteStmt("stmt", null)));
        Assertions.assertEquals(false, ctx.isQueryStmt(new ExecuteStmt("stmt1", null)));
    }

    @Test
    public void testPrepareEnable() {
        ctx.getSessionVariable().setEnablePrepareStmt(false);
        String prepareSql = "PREPARE stmt1 FROM insert into demo.prepare_stmt values (?, ?, ?, ?);";
        String executeSql = "execute stmt1 using @i, @i;";
        Assertions.assertThrows(StarRocksPlannerException.class, () -> starRocksAssert.query(prepareSql).explainQuery());
        Assertions.assertThrows(StarRocksPlannerException.class, () -> starRocksAssert.query(executeSql).explainQuery());
        ctx.getSessionVariable().setEnablePrepareStmt(true);
        assertDoesNotThrow(() -> starRocksAssert.query(prepareSql));

        // TODO support forward leader for fe
        StatementBase statement = SqlParser.parse(prepareSql, ctx.getSessionVariable()).get(0);
        StmtExecutor executor = new StmtExecutor(ctx, statement);
        Assertions.assertFalse(executor.isForwardToLeader());
    }

    @Test
    public void testPrepareWithSelectConst() throws Exception {
        String sql = "PREPARE stmt1 FROM select ?, ?, ?;";
        PrepareStmt stmt = (PrepareStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        Assertions.assertEquals(3, stmt.getParameters().size());

        HashSet<Integer> idSet = new HashSet<Integer>();
        for (Expr expr : stmt.getParameters()) {
            Assertions.assertEquals(true, idSet.add(expr.hashCode()));
        }

        Assertions.assertEquals(false, stmt.getParameters().get(0).equals(stmt.getParameters().get(1)));
        Assertions.assertEquals(false, stmt.getParameters().get(1).equals(stmt.getParameters().get(2)));
        Assertions.assertEquals(false, stmt.getParameters().get(0).equals(stmt.getParameters().get(2)));
    }

    @Test
    public void testPrepareStatementParser() {
        String sql = "PREPARE stmt1 FROM insert into demo.prepare_stmt values (?, ?, ?, ?);";
        Exception e = assertThrows(AnalysisException.class, () -> UtFrameUtils.parseStmtWithNewParser(sql, ctx));
        assertEquals("Getting analyzing error. Detail message: This command is not supported in the " +
                "prepared statement protocol yet.", e.getMessage());
    }

    @Test
    public void testPrepareStatementParserWithHavingClause() {
        String sql = "PREPARE stmt1 FROM SELECT prepare_stmt.c0 from prepare_stmt GROUP BY prepare_stmt.c0 HAVING COUNT(*) = ?";
        try {
            PrepareStmt stmt = (PrepareStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        } catch (Exception e) {
            Assertions.fail("should not reach here");
        }

        sql = "PREPARE stmt1 FROM SELECT prepare_stmt.c0 from prepare_stmt GROUP BY prepare_stmt.c0 HAVING c0 > ?";
        try {
            PrepareStmt stmt = (PrepareStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        } catch (Exception e) {
            Assertions.fail("should not reach here");
        }
    }

    @Test
    public void testPrepareStmtWithCte() throws Exception {
        String sql = "PREPARE stmt FROM with cte as (select * from prepare_stmt where c0 = ?) select * from cte where c1 = ?";
        PrepareStmt stmt = (PrepareStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        QueryStatement queryStmt = (QueryStatement) stmt.getInnerStmt();
        Assertions.assertTrue(stmt.getParameters().get(1) ==
                ((SelectRelation) queryStmt.getQueryRelation()).getPredicate().getChild(1));

        sql = "PREPARE stmt FROM select *, ? from (with cte as " +
                "(select * from prepare_stmt where c0 = ?) select * from cte where c1 = ?) t where c2 = ?";
        stmt = (PrepareStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        queryStmt = (QueryStatement) stmt.getInnerStmt();
        Assertions.assertTrue(stmt.getParameters().get(0) ==
                ((SelectRelation) queryStmt.getQueryRelation()).getSelectList().getItems().get(1).getExpr());
        Assertions.assertTrue(stmt.getParameters().get(3) ==
                ((SelectRelation) queryStmt.getQueryRelation()).getPredicate().getChild(1));
    }

    private static void run(String sql) throws Exception {
        StatementBase stmt = SqlParser.parse(sql, ctx.getSessionVariable()).get(0);
        ctx.getState().reset();
        ctx.setQueryId(UUIDUtil.genUUID());
        ctx.setExecutionId(UUIDUtil.toTUniqueId(ctx.getQueryId()));
        new StmtExecutor(ctx, stmt).execute();
    }

    @Test
    public void testExecuteAppliesQueryScopeHints() throws Exception {
        ctx.setThreadLocalInfo();
        int sessionTimeout = ctx.getSessionVariable().getQueryTimeoutS();
        Assertions.assertNotEquals(7, sessionTimeout);
        // What EXECUTE saw while it planned: the hinted session variable and the hinted user variable.
        List<String> plannedWith = new ArrayList<>();
        new MockUp<PrepareStmtPlanner>() {
            @Mock
            public ExecPlan plan(ExecuteStmt executeStmt, StatementBase stmt, ConnectContext session) {
                plannedWith.add(session.getSessionVariable().getQueryTimeoutS() + " "
                        + session.getUserVariables().containsKey("hinted"));
                // Nothing after planning is under test.
                throw new SemanticException("planned");
            }
        };

        String hint = "/*+ SET_VAR(query_timeout=7) */ /*+ SET_USER_VARIABLE(@hinted = 1) */";
        String plain = "select " + hint + " * from demo.prepare_stmt";
        String withParameter = plain + " where c1 = ?";
        run("set @x = 1");
        // The text of the statement and its quoted form are two ways to write the same PREPARE.
        for (String prepare : List.of(plain, "'" + plain + "'", withParameter, "'" + withParameter + "'")) {
            plannedWith.clear();
            run("PREPARE stmt_hint FROM " + prepare);
            Assertions.assertFalse(ctx.getState().isError(), prepare + ": " + ctx.getState().getErrorMessage());

            // Each EXECUTE applies the hints, and only to itself.
            for (int i = 0; i < 2; i++) {
                run("EXECUTE stmt_hint" + (prepare.contains("?") ? " USING @x" : ""));
                Assertions.assertEquals(sessionTimeout, ctx.getSessionVariable().getQueryTimeoutS(), prepare);
                Assertions.assertFalse(ctx.getUserVariables().containsKey("hinted"), prepare);
            }
            Assertions.assertEquals(List.of("7 true", "7 true"), plannedWith, prepare);
        }
    }

    @Test
    public void testPrepareAnalyzesWithUserVariableHints() throws Exception {
        ctx.setThreadLocalInfo();
        List<String> outputTypes = new ArrayList<>();
        new MockUp<PrepareStmtPlanner>() {
            @Mock
            public ExecPlan plan(ExecuteStmt executeStmt, StatementBase stmt, ConnectContext session) {
                StatementPlanner.plan(stmt, session).getOutputExprs().forEach(e -> outputTypes.add(e.getType().toSql()));
                // Nothing after planning is under test.
                throw new SemanticException("planned");
            }
        };

        // The analyzer needs the value of the variable for the first two, and its type for the third.
        Map<String, String> typeByQuery = Map.of(
                "select /*+ SET_USER_VARIABLE(@v = 0.3 + 0.2) */ percentile_approx(c1, @v) from demo.prepare_stmt", "double",
                "select /*+ SET_USER_VARIABLE(@v = 1 + 1) */ lead(length(c0), @v) over (order by c0) "
                        + "from demo.prepare_stmt", "int(11)",
                "select /*+ SET_USER_VARIABLE(@v = 0 + 1) */ [@v, 2] from demo.prepare_stmt", "array<smallint(6)>");
        for (Map.Entry<String, String> entry : typeByQuery.entrySet()) {
            for (String prepare : List.of(entry.getKey(), "'" + entry.getKey() + "'")) {
                outputTypes.clear();
                run("PREPARE stmt_variable FROM " + prepare);
                Assertions.assertFalse(ctx.getState().isError(), prepare + ": " + ctx.getState().getErrorMessage());
                Assertions.assertFalse(ctx.getUserVariables().containsKey("v"), prepare);

                run("EXECUTE stmt_variable");
                run("EXECUTE stmt_variable");
                Assertions.assertEquals(List.of(entry.getValue(), entry.getValue()), outputTypes, prepare);

                // Every EXECUTE computes the value again, so none may be left in the hint they share.
                UserVariable hinted = ((UserVariableHint) ctx.getPreparedStmt("stmt_variable").getStmt().getInnerStmt()
                        .getAllQueryScopeHints().get(0)).getUserVariables().get("v");
                Assertions.assertNull(hinted.getEvaluatedExpression(), prepare);
            }
        }
    }

    @Test
    public void testExecuteWithSubqueryInHintIsAQuery() throws Exception {
        ctx.setThreadLocalInfo();
        List<MysqlCommand> subqueryCommands = new ArrayList<>();
        new MockUp<StmtExecutor>() {
            @Mock
            public Pair<List<TResultBatch>, Status> executeStmtWithExecPlan(ConnectContext context, ExecPlan plan) {
                subqueryCommands.add(context.getCommand());
                // One row with the value 7, in the text protocol.
                TResultBatch batch = new TResultBatch(List.of(ByteBuffer.wrap(new byte[] {1, '7'})), false, 0);
                return Pair.create(List.of(batch), new Status());
            }
        };
        List<String> plannedWith = new ArrayList<>();
        new MockUp<PrepareStmtPlanner>() {
            @Mock
            public ExecPlan plan(ExecuteStmt executeStmt, StatementBase stmt, ConnectContext session) {
                UserVariable variable = session.getUserVariables().get("v");
                plannedWith.add(((LiteralExpr) variable.getEvaluatedExpression()).getStringValue());
                // Nothing after planning is under test.
                throw new SemanticException("planned");
            }
        };

        String query = "select /*+ SET_USER_VARIABLE(@v = (select count(*) from demo.prepare_stmt)) */ @v";
        for (String prepare : List.of(query, "'" + query + "'")) {
            plannedWith.clear();
            run("PREPARE stmt_subquery FROM " + prepare);
            Assertions.assertFalse(ctx.getState().isError(), prepare + ": " + ctx.getState().getErrorMessage());
            Assertions.assertFalse(ctx.getState().isQuery(), prepare);
            for (int i = 0; i < 2; i++) {
                run("EXECUTE stmt_subquery");
                Assertions.assertTrue(ctx.getState().isQuery(), prepare);
            }
            Assertions.assertEquals(List.of("7", "7"), plannedWith, prepare);
        }

        // COM_STMT_EXECUTE asks for binary rows. Those of the subquery are read here, as text.
        subqueryCommands.clear();
        MysqlCommand command = ctx.getCommand();
        try {
            ctx.setCommand(MysqlCommand.COM_STMT_EXECUTE);
            run("EXECUTE stmt_subquery");
            Assertions.assertEquals(List.of(MysqlCommand.COM_QUERY), subqueryCommands);
            Assertions.assertEquals(MysqlCommand.COM_STMT_EXECUTE, ctx.getCommand());
        } finally {
            ctx.setCommand(command);
        }
    }

    // Every EXECUTE has to plan the query as it is planned when it runs directly now.
    private static void checkExecuteFollowsUserVariables(String query, List<String> sets) throws Exception {
        ctx.setThreadLocalInfo();
        List<String> plans = new ArrayList<>();
        new MockUp<PrepareStmtPlanner>() {
            @Mock
            public ExecPlan plan(ExecuteStmt executeStmt, StatementBase stmt, ConnectContext session) {
                plans.add(StatementPlanner.plan(stmt, session).getExplainString(TExplainLevel.NORMAL));
                // Nothing after planning is under test.
                throw new SemanticException("planned");
            }
        };

        for (String prepare : List.of(query, "'" + query + "'")) {
            plans.clear();
            run(sets.get(0));
            run("PREPARE stmt_current FROM " + prepare);
            Assertions.assertFalse(ctx.getState().isError(), prepare + ": " + ctx.getState().getErrorMessage());
            List<String> direct = new ArrayList<>();
            for (String set : sets) {
                run(set);
                run("EXECUTE stmt_current");
                StatementBase stmt = SqlParser.parse(query, ctx.getSessionVariable()).get(0);
                direct.add(StatementPlanner.plan(stmt, ctx).getExplainString(TExplainLevel.NORMAL));
            }
            Assertions.assertEquals(direct, plans, prepare);
            Assertions.assertEquals(sets.size(), direct.stream().distinct().count(), prepare);
        }
    }

    @Test
    public void testExecuteReadsTheCurrentValueOfALimitVariable() throws Exception {
        // -1 is no limit. The first analysis must not remember that.
        checkExecuteFollowsUserVariables("select c0 from demo.prepare_stmt limit @skip, @n",
                List.of("set @skip = 0, @n = -1", "set @n = 2", "set @skip = 3, @n = 4"));
        checkExecuteFollowsUserVariables("select * from (select c0 from demo.prepare_stmt order by c0 limit @n) x",
                List.of("set @n = -1", "set @n = 2"));
    }

    @Test
    public void testExecuteReadsTheCurrentValueOfAWindowArgument() throws Exception {
        checkExecuteFollowsUserVariables("select lead(c0, @n) over (order by c0), lag(c1, 1, @n) over (order by c0), "
                + "ntile(@n) over (order by c0) from demo.prepare_stmt", List.of("set @n = 1", "set @n = 2", "set @n = 3"));
    }

    @Test
    public void testHintedWarehouseOfPreparedStatement() throws Exception {
        ctx.setThreadLocalInfo();
        new MockUp<RunMode>() {
            @Mock
            boolean isSharedDataMode() {
                return true;
            }
        };
        new MockUp<ConnectContext>() {
            @Mock
            public void applyWarehouseSessionVariable(String warehouse, SessionVariable sv) {
                sv.setWarehouseName(warehouse);
                ctx.resetComputeResource();
            }
        };
        List<String> plannedWith = new ArrayList<>();
        new MockUp<PrepareStmtPlanner>() {
            @Mock
            public ExecPlan plan(ExecuteStmt executeStmt, StatementBase stmt, ConnectContext session) {
                plannedWith.add(session.getCurrentWarehouseName());
                // Nothing after planning is under test.
                throw new SemanticException("planned");
            }
        };

        String sessionWarehouse = ctx.getCurrentWarehouseName();
        ComputeResource sessionResource = WarehouseComputeResource.of(WarehouseManager.DEFAULT_WAREHOUSE_ID);
        boolean collectQueryDetail = Config.enable_collect_query_detail_info;
        Config.enable_collect_query_detail_info = true;
        try {
            for (String sql : List.of(
                    "PREPARE stmt_wh FROM select /*+ SET_VAR(warehouse='hinted_wh') */ c0 from demo.prepare_stmt",
                    "EXECUTE stmt_wh")) {
                ctx.setCurrentComputeResource(sessionResource);
                StatementBase stmt = SqlParser.parse(sql, ctx.getSessionVariable()).get(0);
                new StmtExecutor(ctx, stmt).addRunningQueryDetail(stmt);
                Assertions.assertEquals("hinted_wh", ctx.getQueryDetail().getWarehouse(), sql);

                run(sql);
                Assertions.assertEquals("hinted_wh", ctx.getAuditEventBuilder().build().warehouse, sql);
                Assertions.assertEquals(sessionWarehouse, ctx.getCurrentWarehouseName(), sql);
                Assertions.assertEquals(sessionResource, ctx.getCurrentComputeResourceNoAcquire(), sql);
            }
        } finally {
            Config.enable_collect_query_detail_info = collectQueryDetail;
            ctx.resetComputeResource();
        }
        Assertions.assertEquals(List.of("hinted_wh"), plannedWith);
    }

    @Test
    public void testPrepareAnalyzesWithSetVarHints() throws Exception {
        ctx.setThreadLocalInfo();
        long sessionSqlMode = ctx.getSessionVariable().getSqlMode();
        String query = "select %s c1, c2, count(*) from demo.prepare_stmt group by c1";
        // Without ONLY_FULL_GROUP_BY the analyzer accepts c2, which is neither grouped nor aggregated.
        String hinted = String.format(query, "/*+ SET_VAR(sql_mode=0) */");
        for (String prepare : List.of(hinted, "'" + hinted + "'", hinted + " having c1 > ?")) {
            run("PREPARE stmt_mode FROM " + prepare);
            Assertions.assertFalse(ctx.getState().isError(), prepare + ": " + ctx.getState().getErrorMessage());
            Assertions.assertEquals(sessionSqlMode, ctx.getSessionVariable().getSqlMode(), prepare);
        }

        run("PREPARE stmt_mode FROM " + String.format(query, ""));
        Assertions.assertTrue(ctx.getState().isError());

        run("PREPARE stmt_mode FROM 'select /*+ SET_VAR(query_timeout=abc) */ 1'");
        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertTrue(ctx.getState().getErrorMessage().contains("query_timeout"),
                ctx.getState().getErrorMessage());
    }
}
