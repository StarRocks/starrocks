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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.Config;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.Explain;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.operator.logical.LogicalIcebergEqualityDeleteScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalIcebergEqualityDeleteScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;

public class ExplainTest extends PlanTestBase {
    @Test
    public void testExplain() throws Exception {
        String sql = "SELECT DISTINCT t0.v1 FROM t0 LEFT JOIN t1 ON t0.v1 = t1.v4";
        ExecPlan execPlan = getExecPlan(sql);
        String plan1 = Explain.toString(execPlan.getPhysicalPlan(), execPlan.getOutputColumns());
        System.out.println("plan1" + plan1);
        assertContains(plan1, "- Output => [1:v1]\n"
                + "    - AGGREGATE(GLOBAL) [1:v1]\n"
                + "            Estimates: {row: 1, cpu: ?, memory: ?, network: ?, cost: 27.6}\n"
                + "        - EXCHANGE(SHUFFLE) [1]\n"
                + "                Estimates: {row: 1, cpu: ?, memory: ?, network: ?, cost: 7.6}\n"
                + "            - AGGREGATE(LOCAL) [1:v1]\n"
                + "                    Estimates: {row: 1, cpu: ?, memory: ?, network: ?, cost: 6.0}\n"
                + "                - SCAN [t0] => [1:v1]\n"
                + "                        Estimates: {row: 1, cpu: ?, memory: ?, network: ?, cost: 4.0}\n"
                + "                        partitionRatio: 0/1, tabletRatio: 0/0");

        Explain explain = new Explain(true, true, " ", " |");
        String plan2 = explain.print(execPlan.getPhysicalPlan(), execPlan.getOutputColumns());
        System.out.println("plan2" + plan2);
        assertContains(plan2, "- Output => [1:v1]\n"
                + " - AGGREGATE(GLOBAL) [1:v1] {rows: 1}\n"
                + "  - EXCHANGE(SHUFFLE) [1] {rows: 1}\n"
                + "   - AGGREGATE(LOCAL) [1:v1] {rows: 1}\n"
                + "    - SCAN [t0] => [1:v1] {rows: 1}\n"
                + "      |partitionRatio: 0/1, tabletRatio: 0/0");
    }

    @Test
    public void testDesensitizeExplain() throws Exception {
        connectContext.getSessionVariable().setEnableDesensitizeExplain(true);
        try {
            String sql = "SELECT DISTINCT t0.v1 FROM t0 LEFT JOIN t1 ON t0.v1 = t1.v4 WHERE t0.v1 > 1000";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "PREDICATES: 1: v1 > ?\n");

            sql = "SELECT DISTINCT t0.v1 FROM t0 LEFT JOIN t1 ON t0.v1 = t1.v4 and t0.v2 + t1.v5 > 1000";
            plan = getFragmentPlan(sql);
            assertContains(plan, "other join predicates: 2: v2 + 5: v5 > ?");

            sql = "SELECT MIN(pow(t0.v1, 2)) FROM t0";
            plan = getFragmentPlan(sql);
            assertContains(plan, "min(pow(CAST(1: v1 AS DOUBLE), ?))");
        } finally {
            connectContext.getSessionVariable().setEnableDesensitizeExplain(false);
        }
    }

    @Test
    public void testExplainCosts() throws Exception {
        String sql = "SELECT DISTINCT t0.v1 FROM t0 LEFT JOIN t1 ON t0.v1 = t1.v4";
        String plan = getCostExplain(sql);
        Assertions.assertTrue(plan.contains("3:AGGREGATE (merge finalize)\n" +
                "  |  group by: [1: v1, BIGINT, true]\n" +
                "  |  cardinality: 1\n" +
                "  |  column statistics: \n" +
                "  |  * v1-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN\n" +
                "  |  \n" +
                "  2:EXCHANGE\n" +
                "     distribution type: SHUFFLE\n" +
                "     partition exprs: [1: v1, BIGINT, true]\n" +
                "     cardinality: 1"), plan);
        Assertions.assertTrue(plan.contains("1:AGGREGATE (update serialize)\n" +
                "  |  STREAMING\n" +
                "  |  group by: [1: v1, BIGINT, true]\n" +
                "  |  cardinality: 1\n" +
                "  |  column statistics: \n" +
                "  |  * v1-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     table: t0, rollup: t0\n" +
                "     preAggregation: on\n" +
                "     partitionsRatio=0/1, tabletsRatio=0/0\n" +
                "     tabletList=\n" +
                "     actualRows=0, avgRowSize=1.0\n" +
                "     cardinality: 1\n" +
                "     column statistics: \n" +
                "     * v1-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN"), plan);
    }

    @Test
    public void testExplainCostsMockSyntax() throws Exception {
        String sql = "EXPLAIN COSTS MOCK SELECT t0.v1 FROM t0";
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        Assertions.assertTrue(stmt.isExplain());
        Assertions.assertEquals(StatementBase.ExplainLevel.COSTS, stmt.getExplainLevel());
        Assertions.assertTrue(stmt.isMockColumnNames());

        sql = "EXPLAIN COSTS SELECT t0.v1 FROM t0";
        stmt = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        Assertions.assertTrue(stmt.isExplain());
        Assertions.assertEquals(StatementBase.ExplainLevel.COSTS, stmt.getExplainLevel());
        Assertions.assertFalse(stmt.isMockColumnNames());

        sql = "EXPLAIN MOCK SELECT t0.v1 FROM t0";
        stmt = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        Assertions.assertTrue(stmt.isExplain());
        Assertions.assertTrue(stmt.isMockColumnNames());
    }

    @Test
    public void testExplainCostsMockSyntaxOnInsert() throws Exception {
        // visitInsertStatement applies the EXPLAIN clause to the inner QueryStatement
        // and returns an InsertStmt wrapper; the wrapper must delegate isExplain /
        // isMockColumnNames so buildExplainString sees the MOCK flag.
        String sql = "EXPLAIN COSTS MOCK INSERT INTO t0 SELECT v4, v5, v6 FROM t1";
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        Assertions.assertTrue(stmt.isExplain());
        Assertions.assertEquals(StatementBase.ExplainLevel.COSTS, stmt.getExplainLevel());
        Assertions.assertTrue(stmt.isMockColumnNames(),
                stmt.getClass().getSimpleName() + " did not delegate isMockColumnNames");
    }

    @Test
    public void testExplainCostsMockRewriterPlan() throws Exception {
        String sql = "SELECT DISTINCT t0.v1 FROM t0 LEFT JOIN t1 ON t0.v1 = t1.v4";
        ExecPlan execPlan = getExecPlan(sql);
        String plan = execPlan.getExplainString(com.starrocks.thrift.TExplainLevel.COSTS);
        ExplainMockRewriter rewriter = new ExplainMockRewriter(execPlan.getColumnRefFactory());

        String rewritten = rewriter.rewrite(plan);
        Assertions.assertTrue(rewritten.contains("mock_col_"), rewritten);
        Assertions.assertFalse(java.util.regex.Pattern.compile("\\bv1\\b").matcher(rewritten).find(),
                rewritten);
        Assertions.assertFalse(java.util.regex.Pattern.compile("\\bv4\\b").matcher(rewritten).find(),
                rewritten);
        Assertions.assertTrue(rewritten.contains("table: t0"), rewritten);
    }

    @Test
    public void testExplainCostsMockRewriterSql() throws Exception {
        String sql = "SELECT t0.v1 FROM t0 WHERE t0.v2 > 1";
        StatementBase parsedStmt = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        ExecPlan execPlan = getExecPlan(sql);
        ExplainMockRewriter rewriter = new ExplainMockRewriter(execPlan.getColumnRefFactory());

        String mockedSql = rewriter.rewrite(
                com.starrocks.sql.analyzer.AstToSQLBuilder.toSQL(parsedStmt));
        Assertions.assertTrue(mockedSql.contains("mock_col_"), mockedSql);
        Assertions.assertFalse(java.util.regex.Pattern.compile("\\bv1\\b").matcher(mockedSql).find(),
                mockedSql);
        Assertions.assertFalse(java.util.regex.Pattern.compile("\\bv2\\b").matcher(mockedSql).find(),
                mockedSql);
        // SQL and plan must share the same mock_col_<N> mapping so the two
        // halves of the rendered output can be correlated.
        String mockedPlan = rewriter.rewrite(
                execPlan.getExplainString(com.starrocks.thrift.TExplainLevel.COSTS));
        for (String mock : rewriter.getMapping().values()) {
            if (mockedSql.contains(mock)) {
                Assertions.assertTrue(mockedPlan.contains(mock),
                        "expected " + mock + " in plan:\n" + mockedPlan);
            }
        }
    }

    @Test
    public void testExplainCostsMockRewriterPreservesFunctionNames() throws Exception {
        // ColumnRefFactory names aggregate outputs after the function name (e.g.
        // "sum"); rewriter must restrict its mapping to base-table columns so
        // function and SQL keyword tokens stay intact in the rendered output.
        String sql = "SELECT sum(t0.v1) FROM t0 WHERE t0.v2 > 1";
        ExecPlan execPlan = getExecPlan(sql);
        ExplainMockRewriter rewriter = new ExplainMockRewriter(execPlan.getColumnRefFactory());

        Assertions.assertFalse(rewriter.getMapping().containsKey("sum"),
                "function-named ColumnRefOperator leaked into mapping: " + rewriter.getMapping());
        String rewritten = rewriter.rewrite(
                execPlan.getExplainString(com.starrocks.thrift.TExplainLevel.COSTS));
        Assertions.assertTrue(rewritten.contains("mock_col_"), rewritten);
        // Function name "sum" must still appear (aggregate operator label).
        Assertions.assertTrue(java.util.regex.Pattern.compile("\\bsum\\b").matcher(rewritten).find(),
                rewritten);
    }

    @Test
    public void testExplainCostsWithLabels() throws Exception {
        String sql = "SELECT DISTINCT t0.v1 FROM t0 LEFT JOIN t1 ON t0.v1 = t1.v4";
        String plan = getCostExplainWithLabels(sql);
        Assertions.assertTrue(plan.contains("3:AGGREGATE (merge finalize)\n" +
                "  |  group by: [1: v1, BIGINT, true]\n" +
                "  |  cardinality: 1\n" +
                "  |  column statistics: \n" +
                "  |  * v1-->[MIN: -Infinity, MAX: Infinity, NULLS: 0.0, ROS: 1.0, NDV: 1.0] UNKNOWN\n" +
                "  |  \n" +
                "  2:EXCHANGE\n" +
                "     distribution type: SHUFFLE\n" +
                "     partition exprs: [1: v1, BIGINT, true]\n" +
                "     cardinality: 1"), plan);
        Assertions.assertTrue(plan.contains("1:AGGREGATE (update serialize)\n" +
                "  |  STREAMING\n" +
                "  |  group by: [1: v1, BIGINT, true]\n" +
                "  |  cardinality: 1\n" +
                "  |  column statistics: \n" +
                "  |  * v1-->[MIN: -Infinity, MAX: Infinity, NULLS: 0.0, ROS: 1.0, NDV: 1.0] UNKNOWN\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     table: t0, rollup: t0\n" +
                "     preAggregation: on\n" +
                "     partitionsRatio=0/1, tabletsRatio=0/0\n" +
                "     tabletList=\n" +
                "     actualRows=0, avgRowSize=1.0\n" +
                "     cardinality: 1\n" +
                "     column statistics: \n" +
                "     * v1-->[MIN: -Infinity, MAX: Infinity, NULLS: 0.0, ROS: 1.0, NDV: 1.0] UNKNOWN"), plan);
    }

    @Test
    public void testExplainUsesConfiguredDefaultLevel() throws Exception {
        String originalLevel = Config.query_explain_level;
        Config.query_explain_level = "LOGICAL";
        try {
            StatementBase statementBase = UtFrameUtils.parseStmtWithNewParser(
                    "EXPLAIN SELECT * FROM t0", connectContext);
            Assertions.assertTrue(statementBase instanceof QueryStatement);
            QueryStatement queryStatement = (QueryStatement) statementBase;
            Assertions.assertTrue(queryStatement.isExplain());
            Assertions.assertEquals(StatementBase.ExplainLevel.LOGICAL, queryStatement.getExplainLevel());
        } finally {
            Config.query_explain_level = originalLevel;
        }

        StatementBase statementBase = UtFrameUtils.parseStmtWithNewParser(
                "EXPLAIN SELECT * FROM t0", connectContext);
        Assertions.assertTrue(statementBase instanceof QueryStatement);
        QueryStatement queryStatement = (QueryStatement) statementBase;
        Assertions.assertTrue(queryStatement.isExplain());
        Assertions.assertEquals(StatementBase.ExplainLevel.NORMAL, queryStatement.getExplainLevel());

    }

    @Test
    public void testExplainLogicalIcebergEqualityDeleteScan() {
        IcebergTable table = Mockito.mock(IcebergTable.class);
        Mockito.when(table.getName()).thenReturn("eqd_repro");
        Column column = new Column("id", IntegerType.INT);
        ColumnRefOperator ref = new ColumnRefOperator(1, IntegerType.INT, "id", true);
        LogicalIcebergEqualityDeleteScanOperator logicalScan = new LogicalIcebergEqualityDeleteScanOperator(
                table, Map.of(ref, column), Map.of(column, ref), -1, null);
        OptExpression root = OptExpression.create(new PhysicalIcebergEqualityDeleteScanOperator(logicalScan));

        String plan = new Explain(false, false, "    ", "    ").print(root, List.of(ref));
        assertContains(plan, "- ICEBERG-EQUALITY-DELETE-SCAN [eqd_repro] => [1:id]");
    }

    @Test
    public void testExplainLogicalIcebergEqualityDeleteScanWithRows() {
        IcebergTable table = Mockito.mock(IcebergTable.class);
        Mockito.when(table.getName()).thenReturn("eqd_repro");
        Column column = new Column("id", IntegerType.INT);
        ColumnRefOperator ref = new ColumnRefOperator(1, IntegerType.INT, "id", true);
        LogicalIcebergEqualityDeleteScanOperator logicalScan = new LogicalIcebergEqualityDeleteScanOperator(
                table, Map.of(ref, column), Map.of(column, ref), -1, null);
        OptExpression root = OptExpression.create(new PhysicalIcebergEqualityDeleteScanOperator(logicalScan));
        root.setStatistics(Statistics.builder().setOutputRowCount(5).build());

        String plan = new Explain(true, true, " ", " |").print(root, List.of(ref));
        assertContains(plan, "- ICEBERG-EQUALITY-DELETE-SCAN [eqd_repro] => [1:id] {rows: 5}");
    }

    @Test
    public void testExplainLogicalRawValues() throws Exception {
        SessionVariable sv = connectContext.getSessionVariable();
        int threshold = sv.getLargeInPredicateThreshold();
        sv.setLargeInPredicateThreshold(3);
        try {
            String plan = getExecPlan("select * from t0 where v1 in (1, 2, 3, 4)")
                    .getExplainString(StatementBase.ExplainLevel.LOGICAL);
            assertContains(plan, "LEFT SEMI JOIN");
            assertContains(plan, "- RAW-VALUES");
        } finally {
            sv.setLargeInPredicateThreshold(threshold);
        }
    }

    @Test
    public void testExplainLogicalFetch() throws Exception {
        SessionVariable sv = connectContext.getSessionVariable();
        boolean glm = sv.isEnableGlobalLateMaterialization();
        boolean costBased = sv.isEnableGlobalLateMaterializationCostBased();
        sv.setEnableGlobalLateMaterialization(true);
        sv.setEnableGlobalLateMaterializationCostBased(false);
        try {
            String plan = getExecPlan("select * from supplier where S_SUPPKEY < 10 order by 1,2 limit 10")
                    .getExplainString(StatementBase.ExplainLevel.LOGICAL);
            assertContains(plan, "- FETCH");
            assertContains(plan, "- LOOKUP");
        } finally {
            sv.setEnableGlobalLateMaterialization(glm);
            sv.setEnableGlobalLateMaterializationCostBased(costBased);
        }
    }
}
