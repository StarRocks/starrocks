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

package com.starrocks.sql.spm;

import com.google.common.base.Preconditions;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.connector.metadata.MetadataCollectJob;
import com.starrocks.metric.Metric;
import com.starrocks.metric.MetricLabel;
import com.starrocks.metric.MetricRepo;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.CollectionElementExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.spm.CreateBaselinePlanStmt;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.type.ArrayType;
import com.starrocks.type.GeoType;
import com.starrocks.type.GeoTypeDescriptor;
import com.starrocks.utframe.AIProviderTestUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.List;

public class SPMPlanRewriteTest extends PlanTestBase {
    @BeforeAll
    public static void beforeAll() throws Exception {
        PlanTestBase.beforeAll();
        connectContext.getSessionVariable().setEnableSPMRewrite(true);
        connectContext.getSessionVariable().setSpmRewriteTimeoutMs(-1);
    }

    @BeforeEach
    public void before() {
        SPMFunctions.enableSPMParamsPrint = true;
        connectContext.getSqlPlanStorage().dropAllBaselinePlans();
    }

    public CreateBaselinePlanStmt createBaselinePlanStmt(String sql) {
        String createSql = "create baseline using " + sql;
        List<StatementBase> statements = SqlParser.parse(createSql, connectContext.getSessionVariable());
        Preconditions.checkState(statements.size() == 1);
        Preconditions.checkState(statements.get(0) instanceof CreateBaselinePlanStmt);
        return (CreateBaselinePlanStmt) statements.get(0);
    }

    private long getMetricValue(String name, String result) {
        for (Metric<?> metric : MetricRepo.getMetricsByName(name)) {
            for (MetricLabel label : metric.getLabels()) {
                if ("result".equals(label.getKey()) && result.equals(label.getValue())) {
                    return (Long) metric.getValue();
                }
            }
        }
        return 0L;
    }

    @ParameterizedTest(name = "{index}: {0}")
    @ValueSource(strings = {
            "select ai_complete(cast(v2 as varchar)) from t0",
            "select 'a' x union all select 'b' x order by ai_complete(x)",
            "select x from (values (concat(ai_complete('p'), '!'))) v(x)"
    })
    public void testAIFunctionRewriteReturnsOriginalAsMiss(String sql) {
        assertAIFunctionRewriteReturnsOriginalAsMiss(sql);
    }

    private void assertAIFunctionRewriteReturnsOriginalAsMiss(String sql) {
        String oldEndpoint = AIProviderTestUtil.chatProperty("endpoint");
        String oldModel = AIProviderTestUtil.chatProperty("model");
        String oldProvider = AIProviderTestUtil.chatProperty("protocol");
        SQLPlanStorage originalStorage = connectContext.getSqlPlanStorage();
        SQLPlanStorage spyStorage = Mockito.spy(originalStorage);
        try {
            AIProviderTestUtil.setChatProperty("endpoint", "https://models.example.test/v1/chat/completions");
            AIProviderTestUtil.setChatProperty("model", "default-model");
            AIProviderTestUtil.setChatProperty("protocol", "openai");
            Deencapsulation.setField(connectContext, "sqlPlanStorage", spyStorage);

            StatementBase original = SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);

            long hitBefore = getMetricValue("spm_rewrite_total", "hit");
            long missBefore = getMetricValue("spm_rewrite_total", "miss");
            long errorBefore = getMetricValue("spm_rewrite_total", "error");

            SPMPlanner planner = new SPMPlanner(connectContext);
            StatementBase rewritten = planner.plan(original);

            Assertions.assertSame(original, rewritten);
            Assertions.assertNull(planner.getBaseline());
            Assertions.assertEquals(hitBefore, getMetricValue("spm_rewrite_total", "hit"));
            Assertions.assertEquals(missBefore + 1, getMetricValue("spm_rewrite_total", "miss"));
            Assertions.assertEquals(errorBefore, getMetricValue("spm_rewrite_total", "error"));
            Mockito.verify(spyStorage, Mockito.never()).findBaselinePlan(
                    Mockito.anyString(), Mockito.anyLong());
        } finally {
            Deencapsulation.setField(connectContext, "sqlPlanStorage", originalStorage);
            AIProviderTestUtil.setChatProperty("endpoint", oldEndpoint);
            AIProviderTestUtil.setChatProperty("model", oldModel);
            AIProviderTestUtil.setChatProperty("protocol", oldProvider);
        }
    }

    @Test
    public void testMetadataCollectionSkipsMatchingBaseline() {
        SPMStmtExecutor.execute(connectContext, createBaselinePlanStmt("select * from t0 where v2 = 1"));
        String sql = "select * from t0 where v2 = 20";
        var defaults = GlobalStateMgr.getCurrentState().getVariableMgr().getDefaultSessionVariable();
        boolean previous = defaults.isEnableSPMRewrite();
        try {
            defaults.setEnableSPMRewrite(true);
            MetadataCollectJob job = new MetadataCollectJob("default_catalog", "test", "t0",
                    TResultSinkType.CUSTOMIZED) {
                @Override
                protected String buildCollectMetadataSQL() {
                    return sql;
                }
            };
            job.init(connectContext.getSessionVariable());
            var metadata = job.getContext();
            metadata.getSqlPlanStorage().storeBaselinePlan(connectContext.getSqlPlanStorage().getBaselines(null));
            StatementBase original = SqlParser.parseOneWithStarRocksDialect(sql, metadata.getSessionVariable());
            SPMPlanner internal = new SPMPlanner(metadata);
            Assertions.assertSame(original, internal.plan(original));
            Assertions.assertNull(internal.getBaseline());
            Assertions.assertFalse(metadata.getSessionVariable().isEnableSPMRewrite());

            // The same baseline still matches for an ordinary user query.
            SPMPlanner user = new SPMPlanner(connectContext);
            user.plan(SqlParser.parseOneWithStarRocksDialect(sql, connectContext.getSessionVariable()));
            Assertions.assertNotNull(user.getBaseline());
            Assertions.assertTrue(connectContext.getSessionVariable().isEnableSPMRewrite());
        } finally {
            defaults.setEnableSPMRewrite(previous);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testNestedGeometryRewritePreservesDescriptor(boolean explicitBind) {
        String sql = "SELECT ST_AsText([ST_GeomFromText(t1a, 'EPSG:03857')][t1c]) AS wkt "
                + "FROM test_all_type WHERE t1b <= %d";
        String definition = sql.formatted(1);
        String create = "CREATE BASELINE " + (explicitBind ? "ON " + definition + " " : "") + "USING " + definition;
        var vars = connectContext.getSessionVariable();
        boolean printParams = SPMFunctions.enableSPMParamsPrint;
        SPMFunctions.enableSPMParamsPrint = false;
        try {
            var stmt = (CreateBaselinePlanStmt) SqlParser.parseSingleStatement(create, vars.getSqlMode());
            BaselinePlan saved = SPMStmtExecutor.execute(connectContext, stmt);
            assertContains(saved.getBindSql(), "'EPSG:03857'");
            assertContains(saved.getPlanSql(), "GEOMETRY('EPSG:03857')");
            assertContains(saved.getPlanSql(), "[t1c]");

            var query = SqlParser.parseSingleStatement(sql.formatted(2), vars.getSqlMode());
            var planner = new SPMPlanner(connectContext);
            var rewritten = Assertions.assertInstanceOf(QueryStatement.class, planner.plan(query));
            Assertions.assertNotSame(query, rewritten, saved.getPlanSql());
            Assertions.assertEquals(saved.getId(), planner.getBaseline().getId());
            Analyzer.analyze(rewritten, connectContext);
            assertContains(AstToSQLBuilder.toSQL(rewritten), "<= 2");

            var output = rewritten.getQueryRelation().getOutputExpression().get(0);
            var element = Assertions.assertInstanceOf(CollectionElementExpr.class, output.getChild(0));
            var array = Assertions.assertInstanceOf(ArrayType.class, element.getChild(0).getType());
            var expected = new GeoTypeDescriptor(GeoTypeDescriptor.LogicalType.GEOMETRY,
                    GeoTypeDescriptor.EdgeAlgorithm.PLANAR, "EPSG:03857", 3857);
            Assertions.assertEquals(expected,
                    Assertions.assertInstanceOf(GeoType.class, array.getItemType()).getGeoDescriptor());
            Assertions.assertEquals(expected,
                    Assertions.assertInstanceOf(GeoType.class, element.getType()).getGeoDescriptor());
        } finally {
            SPMFunctions.enableSPMParamsPrint = printParams;
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ST_GeogFromText(t1a)", "ST_GeomFromText(t1a, 'EPSG:03857')"})
    public void testNestedGeoMapRewrite(String geo) {
        String sql = "SELECT ST_AsText(MAP{1:" + geo + "}[t1c]) AS wkt FROM test_all_type";
        BaselinePlan saved = SPMStmtExecutor.execute(connectContext, createBaselinePlanStmt(sql));
        var query = SqlParser.parseSingleStatement(sql, connectContext.getSessionVariable().getSqlMode());
        var planner = new SPMPlanner(connectContext);
        var rewritten = planner.plan(query);
        Assertions.assertNotSame(query, rewritten, saved.getBindSql());
        Assertions.assertEquals(saved.getId(), planner.getBaseline().getId());
        Analyzer.analyze(rewritten, connectContext);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "MAP{1: ST_GeogFromText(t1a), 2: NULL}",
            "[ST_GeogFromText(t1a), NULL]"
    })
    public void testNestedGeoRewritePreservesTypedNull(String containerSql) {
        SPMFunctions.enableSPMParamsPrint = false;
        String sql = "SELECT ST_AsText(" + containerSql + "[t1c]) AS wkt FROM test_all_type WHERE t1b <= %d";
        long sqlMode = connectContext.getSessionVariable().getSqlMode();
        BaselinePlan saved = SPMStmtExecutor.execute(connectContext, createBaselinePlanStmt(sql.formatted(1)));

        var original = (QueryStatement) SqlParser.parseSingleStatement(sql.formatted(2), sqlMode);
        Analyzer.analyze(original, connectContext);
        var originalContainer = original.getQueryRelation().getOutputExpression().get(0).getChild(0).getChild(0);
        var originalNull = Assertions.assertInstanceOf(NullLiteral.class,
                originalContainer.getChild(originalContainer.getChildren().size() - 1));
        Assertions.assertTrue(originalNull.getType().isGeoType());

        var bind = (QueryStatement) SqlParser.parseSingleStatement(saved.getBindSql(), sqlMode);
        Analyzer.analyze(bind, connectContext);
        var bindContainer = bind.getQueryRelation().getOutputExpression().get(0).getChild(0).getChild(0);
        var bindNull = Assertions.assertInstanceOf(NullLiteral.class,
                bindContainer.getChild(bindContainer.getChildren().size() - 1), saved.getBindSql());
        Assertions.assertEquals(originalNull.getType(), bindNull.getType());
        assertContains(saved.getBindSql(), "<= _spm_const_var(");
        assertContains(AstToSQLBuilder.toSQL(assertGeoBaselineRewritten(sql.formatted(2), saved)), "<= 2");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "([named_struct('g', ST_GeogFromText(t1a), 'n', NULL)][t1c]).g",
            "(MAP{1: named_struct('g', ST_GeogFromText(t1a), 'n', NULL)}[t1c]).g"
    })
    public void testNestedGeoRewriteInfersNullFieldType(String geo) {
        SPMFunctions.enableSPMParamsPrint = false;
        String sql = "SELECT ST_AsText(" + geo + ") AS wkt FROM test_all_type";
        BaselinePlan saved = SPMStmtExecutor.execute(connectContext, createBaselinePlanStmt(sql));
        SqlParser.parseSingleStatement(saved.getPlanSql(), connectContext.getSessionVariable().getSqlMode());
        assertGeoBaselineRewritten(sql, saved);
    }

    private QueryStatement assertGeoBaselineRewritten(String sql, BaselinePlan saved) {
        var query = SqlParser.parseSingleStatement(sql, connectContext.getSessionVariable().getSqlMode());
        var planner = new SPMPlanner(connectContext);
        var rewritten = Assertions.assertInstanceOf(QueryStatement.class, planner.plan(query));
        Assertions.assertNotSame(query, rewritten, saved.getPlanSql());
        Assertions.assertEquals(saved.getId(), planner.getBaseline().getId());
        Analyzer.analyze(rewritten, connectContext);
        return rewritten;
    }

    @Test
    public void testSPMReplaceScanPlan() {
        CreateBaselinePlanStmt stmt = createBaselinePlanStmt("select * from t0 where v2 = 1");
        SPMStmtExecutor.execute(connectContext, stmt);
        SPMPlanner planner = new SPMPlanner(connectContext);

        List<StatementBase> statements =
                SqlParser.parse("select * from t0 where v2 = 20", connectContext.getSessionVariable());

        StatementBase query = planner.plan(statements.get(0));
        Assertions.assertTrue(planner.getBaseline().getId() > 1);
        Assertions.assertNotEquals(query, statements.get(0));
    }

    @Test
    public void testSPMReplaceJoinPlan() {
        SPMFunctions.enableSPMParamsPrint = false;
        CreateBaselinePlanStmt stmt = createBaselinePlanStmt(
                "select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 where t0.v2 = 1000");
        SPMStmtExecutor.execute(connectContext, stmt);
        SPMPlanner planner = new SPMPlanner(connectContext);

        List<StatementBase> statements =
                SqlParser.parse("select t1.v4, t0.v2 from t0 join t1 on t0.v3 = t1.v6 where t0.v2 = 2",
                        connectContext.getSessionVariable());

        StatementBase query = planner.plan(statements.get(0));
        Assertions.assertTrue(planner.getBaseline().getId() > 1);
        Assertions.assertNotEquals(query, statements.get(0));
        assertContains(planner.getBaseline().getPlanSql(),
                "SELECT v4, v2 FROM (SELECT v2, v4 FROM "
                        + "(SELECT * FROM t0 WHERE v2 = _spm_const_var(1)) t_0 INNER JOIN[SHUFFLE] t1 ON v3 = v6) t2");
        assertContains(AstToSQLBuilder.toSQL(query), "SELECT `v4`, `v2`\n"
                + "FROM (SELECT `v2`, `v4`\n"
                + "FROM (SELECT *\n"
                + "FROM `t0`\n"
                + "WHERE `v2` = 2) `t_0` INNER JOIN [SHUFFLE] `t1` ON `v3` = `v6`) `t2`");
    }

    @Test
    public void testSPMRewriteMetrics() {
        long hitBefore = getMetricValue("spm_rewrite_total", "hit");
        long missBefore = getMetricValue("spm_rewrite_total", "miss");
        long errorBefore = getMetricValue("spm_rewrite_total", "error");

        CreateBaselinePlanStmt stmt = createBaselinePlanStmt("select * from t0 where v2 = 1");
        BaselinePlan baseline = SPMStmtExecutor.execute(connectContext, stmt);

        SPMPlanner planner = new SPMPlanner(connectContext);
        StatementBase hitStmt =
                SqlParser.parse("select * from t0 where v2 = 20", connectContext.getSessionVariable()).get(0);
        planner.plan(hitStmt);
        Assertions.assertEquals(hitBefore + 1, getMetricValue("spm_rewrite_total", "hit"));

        StatementBase missStmt =
                SqlParser.parse("select * from t0 where v3 = 20", connectContext.getSessionVariable()).get(0);
        planner = new SPMPlanner(connectContext);
        planner.plan(missStmt);
        Assertions.assertEquals(missBefore + 1, getMetricValue("spm_rewrite_total", "miss"));

        BaselinePlan invalidBaseline = new BaselinePlan("select invalid from", baseline.getBindSqlDigest(),
                baseline.getBindSqlHash(), baseline.getPlanSql(), baseline.getCosts());
        invalidBaseline.setEnable(true);
        connectContext.getSqlPlanStorage().dropAllBaselinePlans();
        connectContext.getSqlPlanStorage().storeBaselinePlan(List.of(invalidBaseline));

        planner = new SPMPlanner(connectContext);
        StatementBase errorStmt =
                SqlParser.parse("select * from t0 where v2 = 30", connectContext.getSessionVariable()).get(0);
        planner.plan(errorStmt);
        Assertions.assertEquals(errorBefore + 1, getMetricValue("spm_rewrite_total", "error"));
    }

    @Test
    public void testSPMRewriteMetricIgnoresNonAttemptedQueries() {
        long hitBefore = getMetricValue("spm_rewrite_total", "hit");
        long missBefore = getMetricValue("spm_rewrite_total", "miss");
        long errorBefore = getMetricValue("spm_rewrite_total", "error");

        boolean enableSPMRewrite = connectContext.getSessionVariable().isEnableSPMRewrite();
        try {
            connectContext.getSessionVariable().setEnableSPMRewrite(false);
            SPMPlanner planner = new SPMPlanner(connectContext);
            StatementBase stmt =
                    SqlParser.parse("select * from t0 where v2 = 1", connectContext.getSessionVariable()).get(0);
            planner.plan(stmt);
        } finally {
            connectContext.getSessionVariable().setEnableSPMRewrite(enableSPMRewrite);
        }

        Assertions.assertEquals(hitBefore, getMetricValue("spm_rewrite_total", "hit"));
        Assertions.assertEquals(missBefore, getMetricValue("spm_rewrite_total", "miss"));
        Assertions.assertEquals(errorBefore, getMetricValue("spm_rewrite_total", "error"));
    }

    @Test
    public void testSPMFunctionRangePlan() throws Exception {
        SPMFunctions.enableSPMParamsPrint = false;
        CreateBaselinePlanStmt stmt = createBaselinePlanStmt(
                "select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                        + "where t0.v2 = _spm_const_range(1, 1, 10000)");
        BaselinePlan base1 = SPMStmtExecutor.execute(connectContext, stmt);

        {
            String plan = getFragmentPlan("select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                    + "where t0.v2 = 123");
            assertContains(plan, "Using baseline plan[" + base1.getId() + "]");
        }
        {
            String plan = getFragmentPlan("select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                    + "where t0.v2 = -12313");
            assertNotContains(plan, "Using baseline");
        }
        {
            String plan = getFragmentPlan("select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                    + "where t0.v2 = 10001");
            assertNotContains(plan, "Using baseline");
        }
        stmt = createBaselinePlanStmt(
                "select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                        + "where t0.v2 = _spm_const_range(1, 10000, 20000)");
        BaselinePlan b2 = SPMStmtExecutor.execute(connectContext, stmt);
        stmt = createBaselinePlanStmt(
                "select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                        + "where t0.v2 = _spm_const_range(1, 30000, 40000)");
        BaselinePlan b3 = SPMStmtExecutor.execute(connectContext, stmt);
        stmt = createBaselinePlanStmt(
                "select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                        + "where t0.v2 = _spm_const_var(1)");
        BaselinePlan b4 = SPMStmtExecutor.execute(connectContext, stmt);
        {
            String plan = getFragmentPlan("select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                    + "where t0.v2 = 15000");
            assertContains(plan, "Using baseline plan[" + b2.getId() + "]");
        }
        {
            String plan = getFragmentPlan("select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                    + "where t0.v2 = 35000");
            assertContains(plan, "Using baseline plan[" + b3.getId() + "]");
        }
        {
            String plan = getFragmentPlan("select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                    + "where t0.v2 = 46001");
            assertContains(plan, "Using baseline plan[" + b4.getId() + "]");
        }
    }

    @Test
    public void testSPMFunctionEnumPlan() throws Exception {
        SPMFunctions.enableSPMParamsPrint = false;
        CreateBaselinePlanStmt stmt = createBaselinePlanStmt(
                "select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                        + "where t0.v2 = _spm_const_enum(1, 1, 2, 3, 4)");
        BaselinePlan base1 = SPMStmtExecutor.execute(connectContext, stmt);

        {
            String plan = getFragmentPlan("select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                    + "where t0.v2 = 2");
            assertContains(plan, "Using baseline plan[" + base1.getId() + "]");
        }
        {
            String plan = getFragmentPlan("select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                    + "where t0.v2 = 5");
            assertNotContains(plan, "Using baseline");
        }
        {
            String plan = getFragmentPlan("select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                    + "where t0.v2 = 10");
            assertNotContains(plan, "Using baseline");
        }
        stmt = createBaselinePlanStmt(
                "select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                        + "where t0.v2 = _spm_const_range(1, 5, 10)");
        BaselinePlan b2 = SPMStmtExecutor.execute(connectContext, stmt);
        stmt = createBaselinePlanStmt(
                "select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                        + "where t0.v2 = _spm_const_var(1)");
        BaselinePlan b4 = SPMStmtExecutor.execute(connectContext, stmt);
        {
            String plan = getFragmentPlan("select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                    + "where t0.v2 = 6");
            assertContains(plan, "Using baseline plan[" + b2.getId() + "]");
        }
        {
            String plan = getFragmentPlan("select t1.v4, t0.v2 from t0 join[SHUFFLE] t1 on t0.v3 = t1.v6 "
                    + "where t0.v2 = 46001");
            assertContains(plan, "Using baseline plan[" + b4.getId() + "]");
        }
    }
}
