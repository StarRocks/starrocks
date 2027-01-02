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

import com.starrocks.common.FeConstants;
import com.starrocks.planner.AnalyticEvalNode;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class WindowTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withTable("CREATE TABLE `s1` (    \n" +
                "  `v1` bigint(20) NULL COMMENT \"\",    \n" +
                "  `v2` int(11) NULL COMMENT \"\",    \n" +
                "  `a1` array<varchar(65533)> NULL COMMENT \"\",    \n" +
                "  `a2` array<varchar(65533)> NULL COMMENT \"\"    \n" +
                ") ENGINE=OLAP    \n" +
                "DUPLICATE KEY(`v1`)    \n" +
                "COMMENT \"OLAP\"    \n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 10    \n" +
                "PROPERTIES (    \n" +
                "\"replication_num\" = \"1\",       \n" +
                "\"in_memory\" = \"false\",    \n" +
                "\"enable_persistent_index\" = \"true\",    \n" +
                "\"replicated_storage\" = \"false\",    \n" +
                "\"light_schema_change\" = \"true\",    \n" +
                "\"compression\" = \"LZ4\"    \n" +
                ");");
    }

    // StarRocks/starrocks#84288: LAG / LEAD on VARBINARY or TIME failed with a NullPointerException ("No assignment
    // from VARBINARY(32) to BITMAP") while the lookup tried the BITMAP signature. There is no such signature and
    // LAG / LEAD never cast their first argument, so the lookup has to end in "No matching function".
    @Test
    public void testLeadLagOnVarbinaryOrTime() throws Exception {
        starRocksAssert.withTable("create table t84288 (k int, b varbinary(32)) duplicate key(k) " +
                "distributed by hash(k) buckets 1 properties ('replication_num' = '1')");
        String time = "timediff('2020-01-01 00:00:10', '2020-01-01 00:00:00')";
        for (String fn : List.of("lag(b)", "lag(b, 1)", "lag(b, 1, NULL)", "lag(b, 1, x'00')",
                "lead(b)", "lead(b, 1)", "lead(b, 1, NULL)", "lead(b, 1, x'00')",
                "lag(" + time + ")", "lead(" + time + ", 1, NULL)")) {
            String sql = "select k, " + fn + " over (order by k) from t84288";
            SemanticException e = assertThrows(SemanticException.class, () -> getVerboseExplain(sql), sql);
            assertContains(e.getMessage(), "No matching function with signature: " + fn.substring(0, 4));
        }
        // FIRST_VALUE casts its argument and keeps working
        assertContains(getVerboseExplain("select k, first_value(b) over (order by k) from t84288"), "result: VARCHAR");
        starRocksAssert.dropTable("t84288");
    }

    @Test
    public void testLagWindowFunction() throws Exception {
        String sql = "select lag(id_datetime, 1, '2020-01-01') over(partition by t1c) from test_all_type;";
        String plan = getThriftPlan(sql);
        assertContains(plan, "lag");

        sql = "select lag(id_decimal, 1, 10000) over(partition by t1c) from test_all_type;";
        plan = getThriftPlan(sql);
        String expectSlice = "fn:TFunction(name:TFunctionName(function_name:lag), binary_type:BUILTIN, " +
                "arg_types:[" +
                "TTypeDesc(types:[TTypeNode(type:SCALAR, scalar_type:TScalarType(type:DECIMAL64, precision:10, scale:2))]), " +
                "TTypeDesc(types:[TTypeNode(type:SCALAR, scalar_type:TScalarType(type:BIGINT))]), " +
                "TTypeDesc(types:[TTypeNode(type:SCALAR, scalar_type:TScalarType(type:DECIMAL64, precision:10, scale:2))])], " +
                "ret_type:TTypeDesc(types:[TTypeNode(type:SCALAR, " +
                "scalar_type:TScalarType(type:DECIMAL64, precision:10, scale:2))]), " +
                "has_var_args:false";
        Assertions.assertTrue(plan.contains(expectSlice), plan);

        sql = "select lag(null, 1,1) OVER () from t0";
        plan = getFragmentPlan(sql);
        assertContains(plan, "functions: [, lag(NULL, 1, 1), ]");
    }

    @Test
    public void testSubqueryInWindowPartitionByAndOrderBy() throws Exception {
        // The subquery has to be planned as an Apply/join below the window. Leaving it as a SubqueryOperator
        // makes the FE emit a TExprNode without a node_type, which the BE rejects.
        String sql = "select dense_rank() over (order by abs((select max(v1) from t0)))";
        assertNotContains(getThriftPlan(sql), "node_type:null");
        assertContains(getFragmentPlan(sql), "ANALYTIC\n" +
                "  |  functions: [, dense_rank(), ]\n" +
                "  |  order by: 8: abs ASC");

        sql = "select dense_rank() over (partition by (select max(v1) from t0)) from t1";
        assertNotContains(getThriftPlan(sql), "node_type:null");
        assertContains(getFragmentPlan(sql), "partition by: 8: max");

        // A subquery used directly as the order by expression used to fail analysis with
        // "slot type shouldn't be invalid", because it was translated to an INVALID-typed operator.
        sql = "select row_number() over (order by (select max(v1) from t0)) from t1";
        assertNotContains(getThriftPlan(sql), "node_type:null");
        assertContains(getFragmentPlan(sql), "order by: 8: max ASC");
    }

    @Test
    public void testQuantifiedSubqueryInWindowPartitionByAndOrderBy() throws Exception {
        // A quantified/existential subquery is planned together with its predicate, because that predicate is
        // what becomes the Apply. Planning its Subquery child on its own dereferenced a null OptExprBuilder.
        String sql = "select row_number() over (partition by v4 in (select v1 from t0) order by v4) from t1";
        assertNotContains(getThriftPlan(sql), "node_type:null");
        assertContains(getFragmentPlan(sql), "ANALYTIC");

        sql = "select row_number() over (order by v4 not in (select v1 from t0)) from t1";
        assertNotContains(getThriftPlan(sql), "node_type:null");
        assertContains(getFragmentPlan(sql), "ANALYTIC");

        sql = "select row_number() over (partition by exists (select v1 from t0) order by v4) from t1";
        assertNotContains(getThriftPlan(sql), "node_type:null");
        assertContains(getFragmentPlan(sql), "ANALYTIC");
    }

    @Test
    public void testPruneWindowColumn() throws Exception {
        String sql = "select sum(t1c) from (select t1c, lag(id_datetime, 1, '2020-01-01') over( partition by t1c)" +
                "from test_all_type) a ;";
        String plan = getFragmentPlan(sql);
        assertNotContains(plan, "ANALYTIC");
    }

    @Test
    public void testPruneEmptyWindow() throws Exception {
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(false);
        String sql = "select count(*) from( select avg(t1g) over(partition by t1a) from test_all_type ) r";
        assertLogicalPlanContains(sql,
                "AGGREGATE ([GLOBAL] aggregate [{12: count=count()}] group by [[]] having [null]\n" +
                        "    SCAN (columns[2: t1b] predicate[null])");
    }

    @Test
    public void testWindowFunctionTest() throws Exception {
        String sql = "select sum(id_decimal - ifnull(id_decimal, 0)) over (partition by t1c) from test_all_type";
        String plan = getThriftPlan(sql);
        Assertions.assertTrue(
                plan.contains("decimal_literal:TDecimalLiteral(value:0, integer_value:00 00 00 00 00 00 00 00)"));
    }

    @Test
    public void testSameWindowFunctionReuse() throws Exception {
        String sql = "select sum(v1) over() as c1, sum(v1) over() as c2 from t0";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  3:Project\n" +
                "  |  <slot 4> : 4: sum(1: v1)\n" +
                "  |  \n" +
                "  2:ANALYTIC\n" +
                "  |  functions: [, sum(1: v1), ]");

        sql = "select sum(v1) over(order by v2 rows between 1 preceding and 1 following) as sum_v1_1," +
                " sum(v1) over(order by v2 rows between 1 preceding and 1 following) as sum_v1_2 from t0;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  4:Project\n" +
                "  |  <slot 4> : 4: sum(1: v1)\n" +
                "  |  \n" +
                "  3:ANALYTIC\n" +
                "  |  functions: [, sum(1: v1), ]");

        sql = "select c1+1, c2+2 from (select sum(v1) over() as c1, sum(v1) over() as c2 from t0) t";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  3:Project\n" +
                "  |  <slot 5> : 4: sum(1: v1) + 1\n" +
                "  |  <slot 6> : 4: sum(1: v1) + 2\n" +
                "  |  \n" +
                "  2:ANALYTIC\n" +
                "  |  functions: [, sum(1: v1), ]");

        sql = "select c1+1, c2+2 from (select sum(v1) over() as c1, sum(v3) over() as c2 from t0) t";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  3:Project\n" +
                "  |  <slot 6> : 4: sum(1: v1) + 1\n" +
                "  |  <slot 7> : 5: sum(3: v3) + 2\n" +
                "  |  \n" +
                "  2:ANALYTIC\n" +
                "  |  functions: [, sum(1: v1), ], [, sum(3: v3), ]");
    }

    @Test
    public void testLeadAndLagFunction() throws Exception {
        String sql = "select LAG(k7, 3, 3) OVER () from baseall";
        starRocksAssert.query(sql).explainContains("functions: [, lag(9: k7, 3, '3'), ]");

        sql = "select lead(k7, 3, 3) OVER () from baseall";
        starRocksAssert.query(sql).explainContains("functions: [, lead(9: k7, 3, '3'), ]");

        sql = "select lead(k3, 3, 'kks') OVER () from baseall";
        starRocksAssert.query(sql).analysisError("The third parameter of LEAD/LAG can't convert to INT");

        sql = "select lead(k3, 3, abs(k3)) over () from baseall";
        starRocksAssert.query(sql).analysisError("The type of the third parameter of LEAD/LAG not match the type INT");

        sql = "select lead(id2, 1, 1) OVER () from bitmap_table";
        starRocksAssert.query(sql).analysisError("No matching function with signature: lead(bitmap,");

        sql = "select lag(id2, 1, 1) OVER () from hll_table";
        starRocksAssert.query(sql).analysisError("No matching function with signature: lag(hll,");

        sql = "select lead(ta, 3, tc) over () from test_laglead";
        starRocksAssert.query(sql).explainContains("functions: [, lead(1: ta, 3, 3: tc), ]");

        // IGNORE NULLS with column default
        sql = "select lead(ta ignore nulls, 2, tc) over(order by tb) from test_laglead";
        starRocksAssert.query(sql).explainContains("functions: [, lead(1: ta, 2, 3: tc), ]");

        // Non-constant offset should fail
        sql = "select lead(ta, tb, tc) over() from test_laglead";
        starRocksAssert.query(sql).analysisError("The offset parameter of LEAD/LAG must be a constant positive integer");
    }

    @Test
    public void testLeadAndLagWithBitmapAndHll() throws Exception {
        String sql = "select lead(id2, 1, bitmap_empty()) OVER () from bitmap_table";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "lead(2: id2, 1, bitmap_empty())");

        sql = "select lead(id2, 1, null) OVER () from bitmap_table";
        plan = getFragmentPlan(sql);
        assertContains(plan, "lead(2: id2, 1, null)");

        sql = "select lag(id2, 1, bitmap_empty()) OVER () from bitmap_table";
        plan = getFragmentPlan(sql);
        assertContains(plan, "lag(2: id2, 1, bitmap_empty())");

        sql = "select lag(id2, 1, null) OVER () from bitmap_table";
        plan = getFragmentPlan(sql);
        assertContains(plan, "lag(2: id2, 1, null)");

        sql = "select lead(id2, 1, hll_empty()) OVER () from hll_table";
        plan = getFragmentPlan(sql);
        assertContains(plan, "lead(2: id2, 1, hll_empty())");

        sql = "select lead(id2, 1, null) OVER () from hll_table";
        plan = getFragmentPlan(sql);
        assertContains(plan, "lead(2: id2, 1, null)");

        sql = "select lag(id2, 1, hll_empty()) OVER () from hll_table";
        plan = getFragmentPlan(sql);
        assertContains(plan, "lag(2: id2, 1, hll_empty())");

        sql = "select lag(id2, 1, null) OVER () from hll_table";
        plan = getFragmentPlan(sql);
        assertContains(plan, "lag(2: id2, 1, null)");
    }

    @Test
    public void testWindowWithAgg() throws Exception {
        String sql = "SELECT v1, sum(v2),  sum(v2) over (ORDER BY v1) AS `rank` FROM t0 group BY v1, v2";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

        sql =
                "SELECT v1, sum(v2),  sum(v2) over (ORDER BY CASE WHEN v1 THEN 1 END DESC) AS `rank`  FROM t0 group BY v1, v2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
    }

    @Test
    public void testWindowWithChildProjectAgg() throws Exception {
        String sql = "SELECT v1, sum(v2) as x1, row_number() over (ORDER BY CASE WHEN v1 THEN 1 END DESC) AS `rank` " +
                "FROM t0 group BY v1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  2:Project\n" +
                "  |  <slot 1> : 1: v1\n" +
                "  |  <slot 4> : 4: sum\n" +
                "  |  <slot 8> : if(CAST(1: v1 AS BOOLEAN), 1, NULL)");
    }

    @Test
    public void testWindowPartitionAndSortSameColumn() throws Exception {
        String sql = "SELECT k3, avg(k3) OVER (partition by k3 order by k3) AS sum FROM baseall;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  2:ANALYTIC\n" +
                "  |  functions: [, avg(3: k3), ]\n" +
                "  |  partition by: 3: k3\n" +
                "  |  order by: 3: k3 ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
        assertContains(plan, "  1:SORT\n" +
                "  |  order by: <slot 3> 3: k3 ASC\n" +
                "  |  analytic partition by: 3: k3\n" +
                "  |  offset: 0");
    }

    @Test
    public void testWindowDuplicatePartition() throws Exception {
        String sql = "select max(v3) over (partition by v2,v2,v2 order by v2,v2) from t0;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  1:SORT\n" +
                "  |  order by: <slot 2> 2: v2 ASC\n" +
                "  |  analytic partition by: 2: v2\n" +
                "  |  offset: 0");

    }

    @Test
    public void testWindowDuplicatedColumnInPartitionExprAndOrderByExpr() throws Exception {
        String sql = "select v1, sum(v2) over (partition by v1, v2 order by v2 desc) as sum1 from t0";
        String plan = getFragmentPlan(sql);
        Assertions.assertNotNull(plan);
    }

    @Test
    public void testSupersetEnforce() throws Exception {
        String sql = "select * from (select v3, rank() over (partition by v1 order by v2) as j1 from t0) as x0 "
                + "join t1 on x0.v3 = t1.v4 order by x0.v3, t1.v4 limit 100;";
        getFragmentPlan(sql);
    }

    @Test
    public void testNtileWindowFunction() throws Exception {
        // Must have exactly one positive bigint integer parameter.
        String sql = "select v1, v2, NTILE(v2) over (partition by v1 order by v2) as j1 from t0";
        starRocksAssert.query(sql)
                .analysisError("The num_buckets parameter of NTILE must be a constant positive integer");

        sql = "select v1, v2, NTILE(1.1) over (partition by v1 order by v2) as j1 from t0";
        starRocksAssert.query(sql)
                .analysisError("The num_buckets parameter of NTILE must be a constant positive integer");

        sql = "select v1, v2, NTILE(0) over (partition by v1 order by v2) as j1 from t0";
        starRocksAssert.query(sql)
                .analysisError("The num_buckets parameter of NTILE must be a constant positive integer");

        sql = "select v1, v2, NTILE(-1) over (partition by v1 order by v2) as j1 from t0";
        starRocksAssert.query(sql)
                .analysisError("The num_buckets parameter of NTILE must be a constant positive integer");

        sql = "select v1, v2, NTILE('abc') over (partition by v1 order by v2) as j1 from t0";
        starRocksAssert.query(sql)
                .analysisError("The num_buckets parameter of NTILE must be a constant positive integer");

        sql = "select v1, v2, NTILE(null) over (partition by v1 order by v2) as j1 from t0";
        starRocksAssert.query(sql)
                .analysisError("The num_buckets parameter of NTILE must be a constant positive integer");

        sql = "select v1, v2, NTILE(1 + 2) over (partition by v1 order by v2) as j1 from t0";
        starRocksAssert.query(sql)
                .analysisError("The num_buckets parameter of NTILE must be a constant positive integer");

        sql = "select v1, v2, NTILE(9223372036854775808) over (partition by v1 order by v2) as j1 from t0";
        starRocksAssert.query(sql).analysisError("The num_buckets parameter of NTILE must be a constant positive integer");

        sql = "select v1, v2, NTILE((select v1 from t0)) over (partition by v1 order by v2) as j1 from t0";
        starRocksAssert.query(sql)
                .analysisError("The num_buckets parameter of NTILE must be a constant positive integer");

        sql = "select v1, v2, NTILE() " +
                "over (partition by v1 order by v2 rows between 1 preceding and 1 following) as j1 from t0";
        starRocksAssert.query(sql).analysisError("No matching function with signature: ntile()");

        // Windowing clause not allowed with NTILE.
        sql = "select v1, v2, NTILE(2) " +
                "over (partition by v1 order by v2 rows between 1 preceding and 1 following) as j1 from t0";
        starRocksAssert.query(sql).analysisError("Windowing clause not allowed");

        // Normal case.
        sql = "select v1, v2, NTILE(2) over (partition by v1 order by v2) as j1 from t0";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  2:ANALYTIC\n" +
                "  |  functions: [, ntile(2), ]\n" +
                "  |  partition by: 1: v1\n" +
                "  |  order by: 2: v2 ASC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT RO");
    }

    @Test
    public void testStatisticWindowFunction() throws Exception {
        String sql = "select CORR(t1e,t1f) over (partition by t1a order by t1b) from test_all_type";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

        sql = "select CORR(t1e,t1f) over (partition by t1a order by t1b " +
                "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) from test_all_type";
        plan = getFragmentPlan(sql);
        assertContains(plan, "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
    }

    @Test
    public void testRankingWindowWithoutPartitionPredicatePushDown() throws Exception {
        FeConstants.runningUnitTest = true;
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:TOP-N\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0\n" +
                    "  |  limit: 4");
            sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk < 4;";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  1:TOP-N\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0\n" +
                    "  |  limit: 4");
            sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk = 4;";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  1:TOP-N\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0\n" +
                    "  |  limit: 4");
        }
        {
            // Two window function share the same sort group cannot be optimized
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (order by v2) as rk, " +
                    "        sum(v1) over (order by v2) as sm " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:SORT\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        sum(v1) over (order by v2) as sm, " +
                    "        row_number() over (order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  1:SORT\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");
        }
        {
            // Two window function do not share the same sort group
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        sum(v1) over (order by v3) as sm," +
                    "        row_number() over (order by v2) as rk" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  4:TOP-N\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0\n" +
                    "  |  limit: 4");
        }
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testRankingWindowWithoutPartitionLimitPushDown() throws Exception {
        FeConstants.runningUnitTest = true;
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 5;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:TOP-N\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0\n" +
                    "  |  limit: 5");
        }
        {
            // Two window function share the same sort group cannot be optimized
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (order by v2) as rk, " +
                    "        sum(v1) over (order by v2) as sm " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 5";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:SORT\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        sum(v1) over (order by v2) as sm, " +
                    "        row_number() over (order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 5";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  1:SORT\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");
        }
        {
            // Two window function do not share the same sort group
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        sum(v1) over (order by v3) as sm, " +
                    "        row_number() over (order by v2) as rk" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk,sm limit 100,1";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:TOP-N\n" +
                    "  |  order by: <slot 5> 5: row_number() ASC, <slot 4> 4: sum(1: v1) ASC\n" +
                    "  |  offset: 0\n" +
                    "  |  limit: 101");
        }
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testRankingWindowWithPartitionPredicatePushDown() throws Exception {
        FeConstants.runningUnitTest = true;
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:PARTITION-TOP-N\n" +
                    "  |  partition by: 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");
            sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk < 4;";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  1:PARTITION-TOP-N\n" +
                    "  |  partition by: 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");
        }
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        rank() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:PARTITION-TOP-N\n" +
                    "  |  type: RANK\n" +
                    "  |  partition by: 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");
            sql = "select * from (\n" +
                    "    select *, " +
                    "        rank() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk = 4;";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  1:PARTITION-TOP-N\n" +
                    "  |  type: RANK\n" +
                    "  |  partition by: 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");
        }
        {
            // Do not support dense_rank by now
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        dense_rank() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  2:SORT\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  analytic partition by: 3: v3\n" +
                    "  |  offset: 0\n" +
                    "  |  \n" +
                    "  1:EXCHANGE");
        }
        {
            // Support multi partition by.
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (partition by v2, v3 order by v1) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:PARTITION-TOP-N\n" +
                    "  |  partition by: 2: v2 , 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 2> 2: v2 ASC, <slot 3> 3: v3 ASC, <slot 1> 1: v1 ASC\n" +
                    "  |  offset: 0");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (partition by v2, v3 order by v1) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 4;";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  1:PARTITION-TOP-N\n" +
                    "  |  partition by: 2: v2 , 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 2> 2: v2 ASC, <slot 3> 3: v3 ASC, <slot 1> 1: v1 ASC\n" +
                    "  |  offset: 0");
        }
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testRankingWindowWithNonPositivePredicateNotPushDown() throws Exception {
        FeConstants.runningUnitTest = true;
        // Ranking window functions start from 1, so these predicates keep no row at all. Pushing them down
        // used to build a PARTITION-TOP-N with `partition limit: 0`, which crashes the BE when it creates
        // the per-partition sorter, or a TopN with `limit 0`, which throws from LogicalTopNOperator.
        for (String predicate : List.of("rk <= 0", "rk = 0", "rk < 0", "rk <= -3")) {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where " + predicate + ";";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "PARTITION-TOP-N");
            assertContains(plan, ":SELECT");

            // Without partition by there is no PARTITION-TOP-N, the pushdown used to fail the planner instead.
            sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where " + predicate + ";";
            plan = getFragmentPlan(sql);
            assertNotContains(plan, "TOP-N");
            assertContains(plan, ":SELECT");
        }

        for (String predicate : List.of("rk <= 0", "rk = 0", "rk < 0", "rk <= -3")) {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        rank() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where " + predicate + ";";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "PARTITION-TOP-N");
        }

        // A positive bound still gets pushed down.
        String sql = "select * from (\n" +
                "    select *, " +
                "        row_number() over (partition by v3 order by v2) as rk " +
                "    from t0\n" +
                ") sub_t0\n" +
                "where rk <= 1;";
        assertContains(getFragmentPlan(sql), "  1:PARTITION-TOP-N\n" +
                "  |  partition by: 3: v3 \n" +
                "  |  partition limit: 1\n" +
                "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                "  |  offset: 0");
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testRankingWindowWithPartitionLimitPushDown() throws Exception {
        FeConstants.runningUnitTest = true;
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 5";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:PARTITION-TOP-N\n" +
                    "  |  partition by: 3: v3 \n" +
                    "  |  partition limit: 5\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");
        }
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        rank() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 10, 5";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:PARTITION-TOP-N\n" +
                    "  |  type: RANK\n" +
                    "  |  partition by: 3: v3 \n" +
                    "  |  partition limit: 15\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        rank() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk,v2 limit 10, 5";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  1:PARTITION-TOP-N\n" +
                    "  |  type: RANK\n" +
                    "  |  partition by: 3: v3 \n" +
                    "  |  partition limit: 15\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");
        }
        {
            // order by direction mismatch
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        rank() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk desc limit 10, 5";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  2:SORT\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  analytic partition by: 3: v3\n" +
                    "  |  offset: 0");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        rank() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk desc,v2 limit 10, 5";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  2:SORT\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  analytic partition by: 3: v3\n" +
                    "  |  offset: 0");
        }
        {
            // Order by column mismatch
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by v2 limit 5";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  2:SORT\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  analytic partition by: 3: v3\n" +
                    "  |  offset: 0");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by v2,rk limit 5";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  2:SORT\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  analytic partition by: 3: v3\n" +
                    "  |  offset: 0");
        }
        {
            // Do not support dense_rank by now
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        dense_rank() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 5";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  2:SORT\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  analytic partition by: 3: v3\n" +
                    "  |  offset: 0\n" +
                    "  |  \n" +
                    "  1:EXCHANGE");
        }
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testLimitRankingWindowWithoutPartitionAndOrder() throws Exception {
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over () as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  3:TOP-N\n" +
                    "  |  order by: <slot 4> 4: row_number() ASC\n" +
                    "  |  offset: 0\n" +
                    "  |  limit: 4\n" +
                    "  |  \n" +
                    "  2:ANALYTIC\n" +
                    "  |  functions: [, row_number(), ]\n" +
                    "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                    "  |  \n" +
                    "  1:EXCHANGE\n" +
                    "     limit: 4", "  STREAM DATA SINK\n" +
                    "    EXCHANGE ID: 01\n" +
                    "    UNPARTITIONED\n" +
                    "\n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: t0\n" +
                    "     PREAGGREGATION: ON\n" +
                    "     partitions=0/1\n" +
                    "     rollup: t0\n" +
                    "     tabletRatio=0/0\n" +
                    "     tabletList=\n" +
                    "     cardinality=1\n" +
                    "     avgRowSize=3.0\n" +
                    "     limit: 4");
        }

        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        rank() over () as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  3:TOP-N\n" +
                    "  |  order by: <slot 4> 4: rank() ASC\n" +
                    "  |  offset: 0\n" +
                    "  |  limit: 4\n" +
                    "  |  \n" +
                    "  2:ANALYTIC\n" +
                    "  |  functions: [, rank(), ]\n" +
                    "  |  \n" +
                    "  1:EXCHANGE", "  STREAM DATA SINK\n" +
                    "    EXCHANGE ID: 01\n" +
                    "    UNPARTITIONED\n" +
                    "\n" +
                    "  0:OlapScanNode");
        }

        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        dense_rank() over () as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  3:TOP-N\n" +
                    "  |  order by: <slot 4> 4: dense_rank() ASC\n" +
                    "  |  offset: 0\n" +
                    "  |  limit: 4\n" +
                    "  |  \n" +
                    "  2:ANALYTIC\n" +
                    "  |  functions: [, dense_rank(), ]\n" +
                    "  |  \n" +
                    "  1:EXCHANGE", "  STREAM DATA SINK\n" +
                    "    EXCHANGE ID: 01\n" +
                    "    UNPARTITIONED\n" +
                    "\n" +
                    "  0:OlapScanNode");
        }
    }

    @Test
    public void testPredicateRankingWindowWithoutPartitionAndOrder() throws Exception {
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over () as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  3:SELECT\n" +
                            "  |  predicates: 4: row_number() <= 4\n" +
                            "  |  \n" +
                            "  2:ANALYTIC\n" +
                            "  |  functions: [, row_number(), ]\n" +
                            "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                            "  |  \n" +
                            "  1:EXCHANGE\n" +
                            "     limit: 4",
                    "  STREAM DATA SINK\n" +
                            "    EXCHANGE ID: 01\n" +
                            "    UNPARTITIONED\n" +
                            "\n" +
                            "  0:OlapScanNode\n" +
                            "     TABLE: t0\n" +
                            "     PREAGGREGATION: ON\n" +
                            "     partitions=0/1\n" +
                            "     rollup: t0\n" +
                            "     tabletRatio=0/0\n" +
                            "     tabletList=\n" +
                            "     cardinality=1\n" +
                            "     avgRowSize=3.0\n" +
                            "     limit: 4");
        }

        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        rank() over () as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  3:SELECT\n" +
                    "  |  predicates: 4: rank() <= 4\n" +
                    "  |  \n" +
                    "  2:ANALYTIC\n" +
                    "  |  functions: [, rank(), ]\n" +
                    "  |  \n" +
                    "  1:EXCHANGE", "  STREAM DATA SINK\n" +
                    "    EXCHANGE ID: 01\n" +
                    "    UNPARTITIONED\n" +
                    "\n" +
                    "  0:OlapScanNode");
        }

        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        dense_rank() over () as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  3:SELECT\n" +
                            "  |  predicates: 4: dense_rank() <= 4\n" +
                            "  |  \n" +
                            "  2:ANALYTIC\n" +
                            "  |  functions: [, dense_rank(), ]\n" +
                            "  |  \n" +
                            "  1:EXCHANGE",
                    "  STREAM DATA SINK\n" +
                            "    EXCHANGE ID: 01\n" +
                            "    UNPARTITIONED\n" +
                            "\n" +
                            "  0:OlapScanNode");
        }
    }

    @Test
    public void testRankingWindowPreAggWithPartitionPredicatePushDown() throws Exception {
        FeConstants.runningUnitTest = true;
        // row_number
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (partition by v3 order by v2) as rk, " +
                    " sum(v3) over (partition by v3) as _sum, avg(v3) over (partition by v3) as _avg, " +
                    "count(v3) over (partition by v3) as _count" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "1:PARTITION-TOP-N\n" +
                    "  |  partition by: 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  pre agg functions: [, sum(3: v3), ], [, avg(3: v3), ], [, count(3: v3), ]\n" +
                    "  |  offset: 0");
        }
        // rank
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        rank() over (partition by v3 order by v2) as rk, " +
                    " sum(v3) over (partition by v3) as _sum, avg(v3) over (partition by v3) as _avg, " +
                    "count(v3) over (partition by v3) as _count" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:PARTITION-TOP-N\n" +
                    "  |  type: RANK\n" +
                    "  |  partition by: 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  pre agg functions: [, sum(3: v3), ], [, avg(3: v3), ], [, count(3: v3), ]\n" +
                    "  |  offset: 0");
        }
        // Support multi partition by.
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (partition by v2, v3 order by v1) as rk, " +
                    " sum(v3) over (partition by v2, v3) as _sum, avg(v3) over (partition by v2,v3) as _avg, " +
                    "count(v3) over (partition by v2, v3) as _count" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:PARTITION-TOP-N\n" +
                    "  |  partition by: 2: v2 , 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 2> 2: v2 ASC, <slot 3> 3: v3 ASC, <slot 1> 1: v1 ASC\n" +
                    "  |  pre agg functions: [, sum(3: v3), ], [, avg(3: v3), ], [, count(3: v3), ]\n" +
                    "  |  offset: 0");
        }
        /* if window operators like below , cannot be optimized, because node3 share same sort group with node4
             5:ANALYTIC
            |  functions: [, row_number(), ]
            |  partition by: 2: v2, 3: v3
            |  order by: 1: v1 ASC
            |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            |
            4:ANALYTIC
            |  functions: [, sum(3: v3), ], [, avg(3: v3), ], [, count(3: v3), ]
            |  partition by: 2: v2, 3: v3
            |
            3:ANALYTIC
            |  functions: [, lead(3: v3, 1, 0), ]
            |  partition by: 2: v2
            |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING
        */
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (partition by v2, v3 order by v1) as rk, " +
                    " sum(v3) over (partition by v2, v3) as _sum, avg(v3) over (partition by v2, v3) as _avg, " +
                    "count(v3) over (partition by v2, v3) as _count," +
                    "lead(v3,1,0) over (partition by v2, v3)" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "PARTITION-TOP-N");
        }
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testRankingWindowPreAggWithPartitionLimitPushDown() throws Exception {
        FeConstants.runningUnitTest = true;
        // row_number
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (partition by v3 order by v2) as rk, " +
                    " sum(v3) over (partition by v3) as _sum, avg(v3) over (partition by v3) as _avg, " +
                    "count(v3) over (partition by v3) as _count" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "1:PARTITION-TOP-N\n" +
                    "  |  partition by: 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  pre agg functions: [, sum(3: v3), ], [, avg(3: v3), ], [, count(3: v3), ]\n" +
                    "  |  offset: 0");
        }
        // rank
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        rank() over (partition by v3 order by v2) as rk, " +
                    " sum(v3) over (partition by v3) as _sum, avg(v3) over (partition by v3) as _avg, " +
                    "count(v3) over (partition by v3) as _count" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:PARTITION-TOP-N\n" +
                    "  |  type: RANK\n" +
                    "  |  partition by: 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  pre agg functions: [, sum(3: v3), ], [, avg(3: v3), ], [, count(3: v3), ]\n" +
                    "  |  offset: 0");
        }
        // Support multi partition by.
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (partition by v2, v3 order by v1) as rk, " +
                    " sum(v3) over (partition by v2, v3) as _sum, avg(v3) over (partition by v2,v3) as _avg, " +
                    "count(v3) over (partition by v2, v3) as _count" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:PARTITION-TOP-N\n" +
                    "  |  partition by: 2: v2 , 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 2> 2: v2 ASC, <slot 3> 3: v3 ASC, <slot 1> 1: v1 ASC\n" +
                    "  |  pre agg functions: [, sum(3: v3), ], [, avg(3: v3), ], [, count(3: v3), ]\n" +
                    "  |  offset: 0");
        }
        /* if window operators like below , cannot be optimized, because node3 share same sort group with node4
             5:ANALYTIC
            |  functions: [, row_number(), ]
            |  partition by: 2: v2, 3: v3
            |  order by: 1: v1 ASC
            |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            |
            4:ANALYTIC
            |  functions: [, sum(3: v3), ], [, avg(3: v3), ], [, count(3: v3), ]
            |  partition by: 2: v2, 3: v3
            |
            3:ANALYTIC
            |  functions: [, lead(3: v3, 1, 0), ]
            |  partition by: 2: v2
            |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING
        */
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (partition by v2, v3 order by v1) as rk, " +
                    " sum(v3) over (partition by v2, v3) as _sum, avg(v3) over (partition by v2, v3) as _avg, " +
                    "count(v3) over (partition by v2, v3) as _count," +
                    "lead(v3,1,0) over (partition by v2, v3)" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 4;";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "PARTITION-TOP-N");
        }
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testRankingWindowPreAggNotInSameSortGroup() throws Exception {
        FeConstants.runningUnitTest = true;
        // The agg window and the rank window have the same partition expressions as a SET, but they do
        // not share a sort group, so the pre-Agg optimization must be skipped instead of hitting an
        // assertion. The plain rank push-down still applies, hence a PARTITION-TOP-N without pre agg.
        // NOTE: the agg window has to be listed first, otherwise the rank window does not end up on
        // top of it and neither push-down rule matches the plan shape.

        // Partition expressions in a different order: WindowTransformer groups sort columns by an
        // ordered prefix, so the two windows land in different sort groups.
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        sum(v3) over (partition by v3, v2) as _sum, " +
                    "        row_number() over (partition by v2, v3 order by v1) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  4:PARTITION-TOP-N\n" +
                    "  |  partition by: 2: v2 , 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 2> 2: v2 ASC, <slot 3> 3: v3 ASC, <slot 1> 1: v1 ASC\n" +
                    "  |  offset: 0");
            assertNotContains(plan, "pre agg functions");
        }
        // Same, through PushDownLimitRankingWindowRule.
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        sum(v3) over (partition by v3, v2) as _sum, " +
                    "        row_number() over (partition by v2, v3 order by v1) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  4:PARTITION-TOP-N\n" +
                    "  |  partition by: 2: v2 , 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 2> 2: v2 ASC, <slot 3> 3: v3 ASC, <slot 1> 1: v1 ASC\n" +
                    "  |  offset: 0");
            assertNotContains(plan, "pre agg functions");
        }
        // A hash-partitioned window is never placed in a sort group at all.
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        sum(v3) over ([hash] partition by v3) as _sum, " +
                    "        row_number() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  3:PARTITION-TOP-N\n" +
                    "  |  partition by: 3: v3 \n" +
                    "  |  partition limit: 4\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");
            assertNotContains(plan, "pre agg functions");
        }
        // The query reported in issue #76711: window_partition_mode=2 makes the agg window
        // hash-partitioned while the rank window stays sort-based.
        {
            String sql = "select /*+ SET_VAR(window_partition_mode=2) */ * from (\n" +
                    "    select *, " +
                    "        sum(v3) over (partition by v3) as _sum, " +
                    "        row_number() over (partition by v3 order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk = 1;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  3:PARTITION-TOP-N\n" +
                    "  |  partition by: 3: v3 \n" +
                    "  |  partition limit: 1\n" +
                    "  |  order by: <slot 3> 3: v3 ASC, <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");
            assertNotContains(plan, "pre agg functions");
        }
        FeConstants.runningUnitTest = false;
    }

    // Splitting a DISTINCT call into a local and a merge call loses the deduplication.
    @Test
    public void testRankingWindowPreAggSkipsDistinct() throws Exception {
        FeConstants.runningUnitTest = true;
        for (String agg : List.of("count(distinct v3)", "sum(distinct v3)", "avg(distinct v3)", "array_agg(distinct v3)")) {
            for (boolean rewriteDistinct : List.of(true, false)) {
                for (String tail : List.of("where rk <= 4", "order by rk limit 4")) {
                    String sql = "select /*+ SET_VAR(enable_distinct_agg_over_window=" + rewriteDistinct + ") */ * from (\n" +
                            "    select v2, " +
                            "        sum(v1) over (partition by v2) as _sum, " +
                            "        " + agg + " over (partition by v2) as _distinct, " +
                            "        row_number() over (partition by v2 order by v1) as rk " +
                            "    from t0\n" +
                            ") sub_t0\n" + tail;
                    assertNotContains(getFragmentPlan(sql), "pre agg functions");
                    // The same query without DISTINCT is still split.
                    assertContains(getFragmentPlan(sql.replace("distinct v3", "v3")), "pre agg functions");
                }
            }
        }
        FeConstants.runningUnitTest = false;
    }

    // TODO:support this case later
    @Test
    public void testRankingWindowWithoutPartitionCanNotPushDown() throws Exception {
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (order by v2) as rk, " +
                    " sum(v3) over (order by v2 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) as _sum, " +
                    "avg(v3) over (order by v2 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) as _avg, " +
                    "count(v3) over (order by v2 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) as _count" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <=4";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "PARTITION-TOP-N");
        }

        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        row_number() over (order by v2) as rk, " +
                    " sum(v3) over (order by v2 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) as _sum, " +
                    "avg(v3) over (order by v2 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) as _avg, " +
                    "count(v3) over (order by v2 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) as _count" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by rk limit 4;";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "PARTITION-TOP-N");
        }
    }

    @Test
    public void testCumeWindowFunctionCommon() throws Exception {
        FeConstants.runningUnitTest = true;
        {
            // Windowing clause not allowed with CUME_DIST and PERCENT_RANK.
            String sql = "select v1, v2, cume_dist() " +
                    "over (partition by v1 order by v2 rows between 1 preceding and 1 following) as cd from t0";
            starRocksAssert.query(sql).analysisError("Windowing clause not allowed");

            sql = "select v1, v2, percent_rank() " +
                    "over (partition by v1 order by v2 rows between 1 preceding and 1 following) as pr from t0";
            starRocksAssert.query(sql).analysisError("Windowing clause not allowed");

            // Normal case.
            sql = "select v1, v2, cume_dist() over (partition by v1 order by v2) as cd from t0";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  2:ANALYTIC\n" +
                    "  |  functions: [, cume_dist(), ]\n" +
                    "  |  partition by: 1: v1\n" +
                    "  |  order by: 2: v2 ASC\n" +
                    "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

            sql = "select v1, v2, percent_rank() over (partition by v1 order by v2) as pr from t0";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  2:ANALYTIC\n" +
                    "  |  functions: [, percent_rank(), ]\n" +
                    "  |  partition by: 1: v1\n" +
                    "  |  order by: 2: v2 ASC\n" +
                    "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
        }
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testCumeWindowWithoutPartitionPredicate() throws Exception {
        FeConstants.runningUnitTest = true;
        {
            // Cannot be optimized, the result of cume_dist() and percent_rank() is double.
            // They need partition_count and peer_group_count to calculate.
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        cume_dist() over (order by v2) as cd " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where cd <= 4;";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "TOP-N");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        percent_rank() over (order by v2) as pr " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where pr <= 4;";
            plan = getFragmentPlan(sql);
            assertNotContains(plan, "TOP-N");
        }
        {
            // Cannot be optimized, Share the same sort group with rank().
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        cume_dist() over (order by v2) as cd, " +
                    "        rank() over (order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where cd <= 4;";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "TOP-N");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        rank() over (order by v2) as rk, " +
                    "        cume_dist() over (order by v2) as cd " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where cd <= 4;";
            plan = getFragmentPlan(sql);
            assertNotContains(plan, "TOP-N");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        percent_rank() over (order by v2) as pr, " +
                    "        rank() over (order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where pr <= 4;";
            plan = getFragmentPlan(sql);
            assertNotContains(plan, "TOP-N");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        rank() over (order by v2) as rk, " +
                    "        percent_rank() over (order by v2) as pr " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where pr <= 4;";
            plan = getFragmentPlan(sql);
            assertNotContains(plan, "TOP-N");
        }
        {
            // Cannot be optimized and do not share the same sort group with row_number().
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        cume_dist() over (order by v3) as cd," +
                    "        row_number() over (order by v2) as rk" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:SORT\n" +
                    "  |  order by: <slot 3> 3: v3 ASC\n" +
                    "  |  offset: 0");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        percent_rank() over (order by v3) as pr," +
                    "        row_number() over (order by v2) as rk" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where rk <= 4;";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  1:SORT\n" +
                    "  |  order by: <slot 3> 3: v3 ASC\n" +
                    "  |  offset: 0");
        }
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testCumeWindowWithoutPartitionLimit() throws Exception {
        FeConstants.runningUnitTest = true;
        {
            // Cannot be optimized.
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        cume_dist() over (order by v2) as cd " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by cd limit 5;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:SORT\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        percent_rank() over (order by v2) as pr " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by pr limit 5;";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  1:SORT\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");
        }
        {
            // Cannot be optimized and share the same sort group with rank().
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        cume_dist() over (order by v2) as cd, " +
                    "        rank() over (order by v2) as rk " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by cd limit 5";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:SORT\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        rank() over (order by v2) as rk, " +
                    "        cume_dist() over (order by v2) as cd " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by cd limit 5";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  1:SORT\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        percent_rank() over (order by v2) as pr, " +
                    "        sum(v1) over (order by v2) as sm " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by pr limit 5";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  1:SORT\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        sum(v1) over (order by v2) as sm, " +
                    "        percent_rank() over (order by v2) as pr " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by pr limit 5";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  1:SORT\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");
        }
        {
            // Cannot be optimized and two window function do not share the same sort group.
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        sum(v1) over (order by v3) as sm, " +
                    "        cume_dist() over (order by v2) as cd" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by cd,sm limit 100,1";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  4:SORT\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        sum(v1) over (order by v3) as sm, " +
                    "        percent_rank() over (order by v2) as pr" +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by pr,sm limit 100,1";
            plan = getFragmentPlan(sql);
            assertContains(plan, "  4:SORT\n" +
                    "  |  order by: <slot 2> 2: v2 ASC\n" +
                    "  |  offset: 0");
        }
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testCumeWindowWithPartition() throws Exception {
        FeConstants.runningUnitTest = true;
        // Predicate.
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        cume_dist() over (partition by v3 order by v2) as cd " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where cd <= 4;";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "PARTITION-TOP-N");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        cume_dist() over (partition by v3 order by v2) as cd " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where cd < 4;";
            plan = getFragmentPlan(sql);
            assertNotContains(plan, "PARTITION-TOP-N");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        percent_rank() over (partition by v3 order by v2) as pr " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where pr <= 4;";
            plan = getFragmentPlan(sql);
            assertNotContains(plan, "PARTITION-TOP-N");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        percent_rank() over (partition by v3 order by v2) as pr " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "where pr < 4;";
            plan = getFragmentPlan(sql);
            assertNotContains(plan, "PARTITION-TOP-N");
        }
        // Limit.
        {
            String sql = "select * from (\n" +
                    "    select *, " +
                    "        cume_dist() over (partition by v3 order by v2) as cd " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by cd limit 5";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "PARTITION-TOP-N");

            sql = "select * from (\n" +
                    "    select *, " +
                    "        percent_rank() over (partition by v3 order by v2) as pr " +
                    "    from t0\n" +
                    ") sub_t0\n" +
                    "order by pr limit 5";
            plan = getFragmentPlan(sql);
            assertNotContains(plan, "PARTITION-TOP-N");
        }
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testRuntimeFilterPushWithoutPartition() throws Exception {
        String sql = "select * from " +
                "(select v1, sum(v2) over (order by v2 desc) as sum1 from t0) a," +
                "(select v1 from t0 where v1 = 1) b " +
                "where a.v1 = b.v1";

        String plan = getVerboseExplain(sql);
        assertContains(plan, "3:ANALYTIC\n" +
                "  |  functions: [, sum[([2: v2, BIGINT, true]); args: BIGINT; result: BIGINT; " +
                "args nullable: true; result nullable: true], ]\n" +
                "  |  order by: [2: v2, BIGINT, true] DESC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  cardinality: 1\n" +
                "  |  probe runtime filters:\n" +
                "  |  - filter_id = 0, probe_expr = (1: v1)");
    }

    @Test
    public void testRuntimeFilterPushWithRightPartition() throws Exception {
        String sql = "select * from " +
                "(select v1, sum(v2) over (partition by v1 order by v2 desc) as sum1 from t0) a," +
                "(select v1 from t0 where v1 = 1) b " +
                "where a.v1 = b.v1";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "1:SORT\n"
                + "  |  order by: [1, BIGINT, true] ASC, [2, BIGINT, true] DESC\n"
                + "  |  analytic partition by: [1: v1, BIGINT, true]\n"
                + "  |  offset: 0\n"
                + "  |  cardinality: 1\n"
                + "  |  \n"
                + "  0:OlapScanNode\n"
                + "     table: t0, rollup: t0\n"
                + "     preAggregation: on\n"
                + "     Predicates: [1: v1, BIGINT, true] = 1, [1: v1, BIGINT, true] IS NOT NULL\n"
                + "     partitionsRatio=0/1, tabletsRatio=0/0\n"
                + "     tabletList=\n"
                + "     actualRows=0, avgRowSize=2.0\n"
                + "     cardinality: 1\n"
                + "     probe runtime filters:\n"
                + "     - filter_id = 0, probe_expr = (1: v1)");
    }

    @Test
    public void testRuntimeFilterPushWithOtherPartition() throws Exception {
        String sql = "select * from " +
                "(select v1, v3, sum(v2) over (partition by v3 order by v2 desc) as sum1 from t0) a," +
                "(select v1 from t0 where v1 = 1) b " +
                "where a.v1 = b.v1";

        String plan = getVerboseExplain(sql);
        assertContains(plan, "  2:ANALYTIC\n" +
                "  |  functions: [, sum[([2: v2, BIGINT, true]); args: BIGINT; " +
                "result: BIGINT; args nullable: true; result nullable: true], ]\n" +
                "  |  partition by: [3: v3, BIGINT, true]\n" +
                "  |  order by: [2: v2, BIGINT, true] DESC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  cardinality: 1\n" +
                "  |  probe runtime filters:\n" +
                "  |  - filter_id = 0, probe_expr = (1: v1)");
    }

    @Test
    public void testHashBasedWindowTest() throws Exception {
        {
            String sql = "select sum(v1) over ([hash] partition by v1,v2 )," +
                    "sum(v1/v3) over ([hash] partition by v1,v2 ) " +
                    "from t0";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:ANALYTIC\n" +
                    "  |  functions: [, sum(1: v1), ], [, sum(CAST(1: v1 AS DOUBLE) / CAST(3: v3 AS DOUBLE)), ]\n" +
                    "  |  partition by: 1: v1, 2: v2\n" +
                    "  |  useHashBasedPartition");
        }
        {
            String sql = "select sum(v1) over ( partition by v1,v2 )," +
                    "sum(v1/v3) over ([hash] partition by v1,v2 ) " +
                    "from t0";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  4:ANALYTIC\n" +
                    "  |  functions: [, sum(1: v1), ]\n" +
                    "  |  partition by: 1: v1, 2: v2");
            assertContains(plan, "  1:ANALYTIC\n" +
                    "  |  functions: [, sum(CAST(1: v1 AS DOUBLE) / CAST(3: v3 AS DOUBLE)), ]\n" +
                    "  |  partition by: 1: v1, 2: v2\n" +
                    "  |  useHashBasedPartition");
        }
        {
            String sql = "select sum(v1) over ([hash] partition by v1 )," +
                    "sum(v1/v3) over ([hash] partition by v1,v2 ) " +
                    "from t0";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  3:ANALYTIC\n" +
                    "  |  functions: [, sum(1: v1), ]\n" +
                    "  |  partition by: 1: v1\n" +
                    "  |  useHashBasedPartition");
            assertContains(plan, "  1:ANALYTIC\n" +
                    "  |  functions: [, sum(CAST(1: v1 AS DOUBLE) / CAST(3: v3 AS DOUBLE)), ]\n" +
                    "  |  partition by: 1: v1, 2: v2\n" +
                    "  |  useHashBasedPartition");
        }
    }

    @Test
    public void testOneTablet() throws Exception {
        {
            String sql = "select v1 from (" +
                    "select v1, dense_rank() over (partition by v1 order by v3) rk from t0" +
                    ") temp " +
                    "where rk = 1 " +
                    "group by v1";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  2:ANALYTIC\n" +
                    "  |  functions: [, dense_rank(), ]\n" +
                    "  |  partition by: 1: v1\n" +
                    "  |  order by: 3: v3 ASC\n" +
                    "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                    "  |  \n" +
                    "  1:SORT\n" +
                    "  |  order by: <slot 1> 1: v1 ASC, <slot 3> 3: v3 ASC\n" +
                    "  |  analytic partition by: 1: v1\n" +
                    "  |  offset: 0\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: t0");
            assertContains(plan, "  5:AGGREGATE (update finalize)\n" +
                    "  |  group by: 1: v1\n" +
                    "  |  \n" +
                    "  4:Project\n" +
                    "  |  <slot 1> : 1: v1");
        }
        {
            String sql = "select v1 from (" +
                    "select v1, dense_rank() over (partition by v1, v2 order by v3) rk from t0" +
                    ") temp " +
                    "where rk = 1 " +
                    "group by v1";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  2:ANALYTIC\n" +
                    "  |  functions: [, dense_rank(), ]\n" +
                    "  |  partition by: 1: v1, 2: v2\n" +
                    "  |  order by: 3: v3 ASC\n" +
                    "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                    "  |  \n" +
                    "  1:SORT\n" +
                    "  |  order by: <slot 1> 1: v1 ASC, <slot 2> 2: v2 ASC, <slot 3> 3: v3 ASC\n" +
                    "  |  analytic partition by: 1: v1, 2: v2\n" +
                    "  |  offset: 0\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: t0");
            assertContains(plan, "  7:AGGREGATE (merge finalize)\n" +
                    "  |  group by: 1: v1\n" +
                    "  |  \n" +
                    "  6:EXCHANGE");
        }
    }

    @Test
    public void testWindowWithHaving() throws Exception {
        String sql =
                "    select *, " +
                        "        row_number() over (PARTITION BY v1 order by v2) as rk " +
                        "    from t0 where v1 > 1 and v2 > 1 having rk = 1;\n";
        SemanticException e = assertThrows(SemanticException.class, () -> getFragmentPlan(sql));
        assertTrue(e.getMessage().contains("HAVING clause cannot contain window function"), e.getMessage());
    }

    @Test
    public void testApproxTopK() throws Exception {
        {
            String sql = "select approx_top_k(L_LINENUMBER) over() from lineitem";
            getFragmentPlan(sql);
            sql = "select approx_top_k(L_LINENUMBER, 10000) over() from lineitem";
            getFragmentPlan(sql);
            sql = "select approx_top_k(L_LINENUMBER, 100, 10000) over() from lineitem";
            getFragmentPlan(sql);
            sql = "select approx_top_k(L_LINENUMBER, 10000, 10000) over() from lineitem";
            getFragmentPlan(sql);
            sql = "select approx_top_k(L_LINENUMBER, 1, 1) over() from lineitem";
            getFragmentPlan(sql);
        }
        {
            Exception exception = Assertions.assertThrows(SemanticException.class, () -> {
                String sql = "select approx_top_k(L_LINENUMBER, '10001') over() from lineitem";
                getFragmentPlan(sql);
            });
            String expectedMessage = "The second parameter of APPROX_TOP_K must be a constant positive integer";
            String actualMessage = exception.getMessage();
            Assertions.assertTrue(actualMessage.contains(expectedMessage));
        }
        {
            Exception exception = Assertions.assertThrows(SemanticException.class, () -> {
                String sql = "select approx_top_k(L_LINENUMBER, 1, '11111') over() from lineitem";
                getFragmentPlan(sql);
            });
            String expectedMessage = "The third parameter of APPROX_TOP_K must be a constant positive integer";
            String actualMessage = exception.getMessage();
            Assertions.assertTrue(actualMessage.contains(expectedMessage));
        }
        {
            Exception exception = Assertions.assertThrows(SemanticException.class, () -> {
                String sql = "select approx_top_k(L_LINENUMBER, 100001) over() from lineitem";
                getFragmentPlan(sql);
            });
            String expectedMessage = "The maximum number of the second parameter is 100000";
            String actualMessage = exception.getMessage();
            Assertions.assertTrue(actualMessage.contains(expectedMessage));
        }
        {
            Exception exception = Assertions.assertThrows(SemanticException.class, () -> {
                String sql = "select approx_top_k(L_LINENUMBER, 0) over() from lineitem";
                getFragmentPlan(sql);
            });
            String expectedMessage = "The second parameter of APPROX_TOP_K must be a constant positive integer";
            String actualMessage = exception.getMessage();
            Assertions.assertTrue(actualMessage.contains(expectedMessage));
        }
        {
            Exception exception = Assertions.assertThrows(SemanticException.class, () -> {
                String sql = "select approx_top_k(L_LINENUMBER, 1, 100001) over() from lineitem";
                getFragmentPlan(sql);
            });
            String expectedMessage = "The maximum number of the third parameter is 100000";
            String actualMessage = exception.getMessage();
            Assertions.assertTrue(actualMessage.contains(expectedMessage));
        }
        {
            Exception exception = Assertions.assertThrows(SemanticException.class, () -> {
                String sql = "select approx_top_k(L_LINENUMBER, 1, -1) over() from lineitem";
                getFragmentPlan(sql);
            });
            String expectedMessage = "The third parameter of APPROX_TOP_K must be a constant positive integer";
            String actualMessage = exception.getMessage();
            Assertions.assertTrue(actualMessage.contains(expectedMessage));
        }
        {
            Exception exception = Assertions.assertThrows(SemanticException.class, () -> {
                String sql = "select approx_top_k(L_LINENUMBER, 100, 99) over() from lineitem";
                getFragmentPlan(sql);
            });
            String expectedMessage = "The second parameter must be smaller than or equal to the third parameter";
            String actualMessage = exception.getMessage();
            Assertions.assertTrue(actualMessage.contains(expectedMessage));
        }
        {
            Exception exception = Assertions.assertThrows(IllegalStateException.class, () -> {
                String sql =
                        "select approx_top_k(L_LINENUMBER, 10000, 10000) over(order by L_LINESTATUS) from lineitem";
                getFragmentPlan(sql);
            });
            String expectedMessage = "Unexpected order by clause for approx_top_k()";
            String actualMessage = exception.getMessage();
            Assertions.assertEquals(expectedMessage, actualMessage);
        }
    }

    @Test
    public void testWindowColumnReuse() throws Exception {
        String sql = "select *, row_number() over(partition by concat(v1, '_', v2) " +
                "order by cast(v3 as bigint)) from t0";
        String plan = getCostExplain(sql);
        assertContains(plan, "  1:Project\n" +
                "  |  output columns:\n" +
                "  |  3 <-> [3: v3, BIGINT, true]\n" +
                "  |  4 <-> [1: v1, BIGINT, true]\n" +
                "  |  5 <-> [2: v2, BIGINT, true]\n" +
                "  |  6 <-> clone([3: v3, BIGINT, true])\n" +
                "  |  7 <-> concat[(cast([1: v1, BIGINT, true] as VARCHAR), '_', " +
                "cast([2: v2, BIGINT, true] as VARCHAR)); args: VARCHAR; result: VARCHAR; " +
                "args nullable: true; result nullable: true]\n" +
                "  |  cardinality: 1");
    }

    @Test
    public void testSkewPartition() throws Exception {
        String sql = "select *, " +
                "sum(v1) over(partition by v2 order by v3), " +
                "avg(v1) over(partition by v2 order by v3), " +
                "max(v1) over(partition by v2 order by v3), " +
                "min(v1) over(partition by v2 order by v3) " +
                "from t0";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  2:ANALYTIC\n" +
                "  |  functions: [, sum(1: v1), ], [, avg(1: v1), ], [, max(1: v1), ], [, min(1: v1), ]\n" +
                "  |  partition by: 2: v2\n" +
                "  |  order by: 3: v3 ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  \n" +
                "  1:SORT");

        sql = "select *, " +
                "sum(v1) over([skewed]partition by v2 order by v3), " +
                "avg(v1) over(partition by v2 order by v3), " +
                "max(v1) over(partition by v2 order by v3), " +
                "min(v1) over(partition by v2 order by v3) " +
                "from t0";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  2:ANALYTIC\n" +
                "  |  functions: [, sum(1: v1), ], [, avg(1: v1), ], [, max(1: v1), ], [, min(1: v1), ]\n" +
                "  |  partition by: 2: v2\n" +
                "  |  order by: 3: v3 ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  isSkewed\n" +
                "  |  \n" +
                "  1:SORT");

        sql = "select *, " +
                "sum(v1) over(partition by v2 order by v3), " +
                "avg(v1) over([skewed]partition by v2 order by v3), " +
                "max(v1) over(partition by v2 order by v3), " +
                "min(v1) over(partition by v2 order by v3) " +
                "from t0";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  2:ANALYTIC\n" +
                "  |  functions: [, sum(1: v1), ], [, avg(1: v1), ], [, max(1: v1), ], [, min(1: v1), ]\n" +
                "  |  partition by: 2: v2\n" +
                "  |  order by: 3: v3 ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  isSkewed\n" +
                "  |  \n" +
                "  1:SORT");

        sql = "select *, " +
                "sum(v1) over(partition by v2 order by v3), " +
                "avg(v1) over(partition by v2 order by v3), " +
                "max(v1) over([skewed]partition by v2 order by v3), " +
                "min(v1) over(partition by v2 order by v3) " +
                "from t0";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  2:ANALYTIC\n" +
                "  |  functions: [, sum(1: v1), ], [, avg(1: v1), ], [, max(1: v1), ], [, min(1: v1), ]\n" +
                "  |  partition by: 2: v2\n" +
                "  |  order by: 3: v3 ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  isSkewed\n" +
                "  |  \n" +
                "  1:SORT");

        sql = "select *, " +
                "sum(v1) over(partition by v2 order by v3), " +
                "avg(v1) over(partition by v2 order by v3), " +
                "max(v1) over(partition by v2 order by v3), " +
                "min(v1) over([skewed]partition by v2 order by v3) " +
                "from t0";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  2:ANALYTIC\n" +
                "  |  functions: [, sum(1: v1), ], [, avg(1: v1), ], [, max(1: v1), ], [, min(1: v1), ]\n" +
                "  |  partition by: 2: v2\n" +
                "  |  order by: 3: v3 ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  isSkewed\n" +
                "  |  \n" +
                "  1:SORT");

        sql = "select *, " +
                "sum(v1) over([skewed]partition by v2 order by v3), " +
                "avg(v1) over([skewed]partition by v2 order by v3), " +
                "max(v1) over([skewed]partition by v2 order by v3), " +
                "min(v1) over([skewed]partition by v2 order by v3) " +
                "from t0";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  2:ANALYTIC\n" +
                "  |  functions: [, sum(1: v1), ], [, avg(1: v1), ], [, max(1: v1), ], [, min(1: v1), ]\n" +
                "  |  partition by: 2: v2\n" +
                "  |  order by: 3: v3 ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  isSkewed\n" +
                "  |  \n" +
                "  1:SORT");
    }
        
    @Test
    public void testWindowOutputColumnNullCheck() throws Exception {
        String sql = "select t1a, t1b, t1c, count(t1d) over (partition by t1d) " +
                "from test_all_type_not_null";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  2:ANALYTIC\n" +
                "  |  functions: [, count[([4: t1d, BIGINT, false]); args: BIGINT; result: BIGINT; " +
                "args nullable: false; result nullable: false], ]\n" +
                "  |  partition by: [4: t1d, BIGINT, false]\n" +
                "  |  cardinality: 1");
        assertContains(plan, "  3:Project\n" +
                "  |  output columns:\n" +
                "  |  1 <-> [1: t1a, VARCHAR, false]\n" +
                "  |  2 <-> [2: t1b, SMALLINT, false]\n" +
                "  |  3 <-> [3: t1c, INT, false]\n" +
                "  |  11 <-> [11: count(4: t1d), BIGINT, false]\n" +
                "  |  cardinality: 1");

        plan = getDescTbl(sql);
        final String[] plans = plan.split("TSlotDescriptor");
        int reached = 0;
        for (String detail : plans) {
            if (detail.contains("id:11, parent:3")) {
                assertContains("isNullable:false");
                reached = reached | 1;
            }
            if (detail.contains("id:11, parent:5")) {
                assertContains("isNullable:false");
                reached = reached | 2;
            }
        }
        Assertions.assertEquals(reached, 3);
    }

    @Test
    public void testPruneSubfieldAfterWindow() throws Exception {
        String sql = "select array_length(v3) from (select v3, row_number() over (order by v2) row_num from tarray) t " +
                "where row_num = 1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  6:Project\n" +
                "  |  <slot 5> : 6: array_length\n" +
                "  |  \n" +
                "  5:SELECT\n" +
                "  |  predicates: 4: row_number() = 1\n" +
                "  |  \n" +
                "  4:ANALYTIC\n" +
                "  |  functions: [, row_number(), ]\n" +
                "  |  order by: 2: v2 ASC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  \n" +
                "  3:MERGING-EXCHANGE");
    }

    @Test
    public void testOrderByConstant() throws Exception {
        String sql = "with cc as (select *, 1 as a from t0) select v1, row_number() over (order by a) from cc";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "4:ANALYTIC\n" +
                "  |  functions: [, row_number(), ]\n" +
                "  |  order by: 9: a ASC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
    }

    @Test
    public void testFirstLastValueReverse() throws Exception {
        String sql =
                "select v1,v2,v3, first_value(v3) over (partition by v1 order by v2" +
                        " rows between current row and unbounded following) from t0";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "2:ANALYTIC\n" +
                "  |  functions: [, last_value(3: v3), ]\n" +
                "  |  partition by: 1: v1\n" +
                "  |  order by: 2: v2 DESC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  \n" +
                "  1:SORT\n" +
                "  |  order by: <slot 1> 1: v1 ASC, <slot 2> 2: v2 DESC");

        sql =
                "select v1,v2,v3, last_value(v3) over (partition by v1 order by v2" +
                        " rows between current row and unbounded following) from t0";
        plan = getFragmentPlan(sql);
        assertContains(plan, "2:ANALYTIC\n" +
                "  |  functions: [, first_value(3: v3), ]\n" +
                "  |  partition by: 1: v1\n" +
                "  |  order by: 2: v2 DESC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  \n" +
                "  1:SORT\n" +
                "  |  order by: <slot 1> 1: v1 ASC, <slot 2> 2: v2 DESC");
    }

    @Test
    public void testFirstLastValueReverseKeepsDecimalType() throws Exception {
        String decimal64Slice = "ret_type:TTypeDesc(types:[TTypeNode(type:SCALAR, " +
                "scalar_type:TScalarType(type:DECIMAL64, precision:10, scale:2))])";
        String decimal128Slice = "ret_type:TTypeDesc(types:[TTypeNode(type:SCALAR, " +
                "scalar_type:TScalarType(type:DECIMAL128, precision:38, scale:10))])";
        String[] sqls = {
                "select first_value(id_decimal ignore nulls) over (partition by t1c order by id_datetime" +
                        " rows between current row and unbounded following) from test_all_type",
                "select first_value(id_decimal) over (partition by t1c order by id_datetime" +
                        " rows between 1 preceding and unbounded following) from test_all_type",
                "select last_value(id_decimal ignore nulls) over (partition by t1c order by id_datetime" +
                        " rows between current row and unbounded following) from test_all_type",
        };
        for (String sql : sqls) {
            String plan = getThriftPlan(sql);
            assertContains(plan, decimal64Slice);
            assertNotContains(plan, "precision:-1");
        }

        String sql = "select first_value(case when t1c = 14 then cast(id_decimal as decimal(38, 10)) end ignore nulls)" +
                " over (partition by t1b order by id_datetime, t1c" +
                " rows between current row and unbounded following) from test_all_type";
        String plan = getThriftPlan(sql);
        assertContains(plan, "fn:TFunction(name:TFunctionName(function_name:last_value)");
        assertContains(plan, decimal128Slice);
        assertNotContains(plan, "precision:-1");

        sql = "select first_value([id_decimal] ignore nulls) over (partition by t1c order by id_datetime" +
                " rows between current row and unbounded following) from test_all_type";
        plan = getThriftPlan(sql);
        assertContains(plan, "fn:TFunction(name:TFunctionName(function_name:last_value)");
        // BE builds the result column from ret_type; the array argument keeps the analyzer's signature.
        assertContains(plan, "ret_type:TTypeDesc(types:[TTypeNode(type:ARRAY), TTypeNode(type:SCALAR, " +
                "scalar_type:TScalarType(type:DECIMAL64, precision:10, scale:2))])");
    }

    @Test
    public void testFirstLastValueReverseIsStableAcrossReplanning() throws Exception {
        // INSERT OVERWRITE and MV refresh plan the same analyzed statement more than once. Reversing the
        // window must not rename the function in the AST, or the second plan reverses it back.
        String[] sqls = {
                "select v1, v2, first_value(v3 ignore nulls) over (partition by v1 order by v2" +
                        " rows between current row and unbounded following) from t0",
                "select v1, v2, last_value(v3) over (partition by v1 order by v2" +
                        " rows between current row and unbounded following) from t0",
        };
        String[] expects = {
                "functions: [, last_value(3: v3), ]",
                "functions: [, first_value(3: v3), ]",
        };
        for (int i = 0; i < sqls.length; i++) {
            StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sqls[i], connectContext);
            String first = StatementPlanner.plan(stmt, connectContext).getExplainString(TExplainLevel.NORMAL);
            String second = StatementPlanner.plan(stmt, connectContext).getExplainString(TExplainLevel.NORMAL);
            assertContains(first, expects[i]);
            assertContains(first, "order by: 2: v2 DESC");
            Assertions.assertEquals(first, second);
        }
    }

    @Test
    public void testFirstValueIgnoreNulls() throws Exception {
        String sql =
                "select v1,v2,v3, first_value(v3 ignore nulls) over (partition by v1 order by v2" +
                        " rows between unbounded PRECEDING and unbounded following) from t0";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "window: ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING");
    }

    @Test
    public void testLeadLagUsingArrayAsParameterType() throws Exception {

        String sql = "select  v1, v2," +
                " lead(a1) over(partition by v1 order by v2),\n" +
                " lag(a1) over(partition by v1 order by v2),\n" +
                " lead(a1 ignore nulls) over(partition by v1 order by v2),\n" +
                " lag(a1 ignore nulls) over(partition by v1 order by v2),\n" +
                " first_value(a1) over(partition by v1 order by v2),\n" +
                " last_value(a1) over(partition by v1 order by v2),\n" +
                " first_value(a1 ignore nulls) over(partition by v1 order by v2),\n" +
                " last_value(a1 ignore nulls) over(partition by v1 order by v2)\n" +
                "from s1;";
        String plan = getVerboseExplain(sql);
        // Verify output columns (projected window functions) to align with current explain format
        Assertions.assertTrue(plan.contains(
                "Output Exprs:1: v1 | 2: v2 | 5: lead(3: a1, 1, null) | 7: lag(3: a1, 1, null)"), plan);
        Assertions.assertTrue(plan.contains("|  5 <-> [5: lead(3: a1, 1, null), ARRAY<VARCHAR>, true]"), plan);
        Assertions.assertTrue(plan.contains("|  7 <-> [7: lag(3: a1, 1, null), ARRAY<VARCHAR>, true]"), plan);
        // Verify windows for lead/lag and first/last_value
        Assertions.assertTrue(plan.contains("window: ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING"), plan);
        Assertions.assertTrue(plan.contains("window: ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING"), plan);
        Assertions.assertTrue(plan.contains("window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"), plan);
    }

    @Test
    public void testFirstValueIgnoreNullsAndFirstValueMerging() throws Exception {

        String sql = "select  \n" +
                "  v1, v2,\n" +
                "  first_value(v2 ignore nulls) over(order by v1, v2),\n" +
                "  first_value(v2) over(order by v1, v2)\n" +
                "from s1;";

        ExecPlan execPlan = getExecPlan(sql);
        List<AnalyticEvalNode> analyticNodes = new ArrayList<>();
        execPlan.getTopFragment().getPlanRoot().collect(AnalyticEvalNode.class, analyticNodes);
        Assertions.assertFalse(analyticNodes.isEmpty());
        // The default ORDER BY window is RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW.
        // Normal first_value can be rewritten to ROWS, but first_value IGNORE NULLS must keep RANGE
        // because peer rows can change the first non-null value. They therefore should not merge.
        Assertions.assertEquals(1, analyticNodes.get(0).getAnalyticFnCalls().size());
    }

    @Test
    public void testFirstValueValueRange() throws Exception {

        String sql = "select v1,v2,v3,\n" +
                "      first_value(v3 ignore nulls) \n" +
                "      \tover(partition by v1 order by v2 range between UNBOUNDED preceding and current row)\n" +
                "from t0;";

        ExecPlan execPlan = getExecPlan(sql);
        List<AnalyticEvalNode> analyticNodes = new ArrayList<>();
        execPlan.getTopFragment().getPlanRoot().collect(AnalyticEvalNode.class, analyticNodes);
        Assertions.assertFalse(analyticNodes.isEmpty());
    }

    @Test
    public void testFirstLastValueRangeOffsetNotRewriteToRows() throws Exception {
        String firstValueSql = "select first_value(v3) over(" +
                "partition by v1 order by v2 range between 10 preceding and current row) from t0";
        String firstValuePlan = getFragmentPlan(firstValueSql);
        assertContains(firstValuePlan, "window: RANGE BETWEEN 10 PRECEDING AND CURRENT ROW");

        String lastValueSql = "select last_value(v3) over(" +
                "partition by v1 order by v2 range between current row and 10 following) from t0";
        String lastValuePlan = getFragmentPlan(lastValueSql);
        assertContains(lastValuePlan, "window: RANGE BETWEEN CURRENT ROW AND 10 FOLLOWING");
    }

    @Test
    public void testFirstLastValueRangeRewriteToRowsOnlyWhenEquivalent() throws Exception {
        String firstValuePlan = getFragmentPlan(
                "select first_value(v3) over(partition by v1 order by v2) from t0");
        assertContains(firstValuePlan, "window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

        String lastValuePlan = getFragmentPlan(
                "select last_value(v3) over(partition by v1 order by v2) from t0");
        assertContains(lastValuePlan, "window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

        String firstValueIgnoreNullsPlan = getFragmentPlan(
                "select first_value(v3 ignore nulls) over(partition by v1 order by v2) from t0");
        assertContains(firstValueIgnoreNullsPlan, "window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

        String currentRowPeerFramePlan = getFragmentPlan(
                "select first_value(v3) over(" +
                        "partition by v1 order by v2 range between current row and current row) from t0");
        assertContains(currentRowPeerFramePlan, "window: RANGE BETWEEN CURRENT ROW AND CURRENT ROW");

        String fullPartitionPlan = getFragmentPlan(
                "select last_value(v3 ignore nulls) over(" +
                        "partition by v1 order by v2 range between unbounded preceding and unbounded following) from t0");
        assertContains(fullPartitionPlan, "window: ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING");
    }

    @Test
    public void testRowNumberWithAggregate() throws Exception {
        // Test for issue: row_number() with count(*) and max() in SELECT with GROUP BY
        // This tests that aggregate columns are not pruned when window operator is above aggregate
        starRocksAssert.getCtx().getSessionVariable().setOptimizerExecuteTimeout(300000);
        String sql = "SELECT row_number() OVER(ORDER BY v1) as rid, " +
                "count(*) as s_num, max(v2) as m_date " +
                "FROM s1 GROUP BY v1, v2";

        String plan = getFragmentPlan(sql);

        assertContains(plan, "  2:Project\n" +
                "  |  <slot 1> : 1: v1\n" +
                "  |  <slot 5> : 5: count\n" +
                "  |  <slot 6> : 2: v2\n" +
                "  |  \n" +
                "  1:AGGREGATE (update finalize)\n" +
                "  |  output: count(*)\n" +
                "  |  group by: 1: v1, 2: v2");
        assertContains(plan, "  6:Project\n" +
                "  |  <slot 5> : 5: count\n" +
                "  |  <slot 6> : 6: max\n" +
                "  |  <slot 7> : 7: row_number()\n" +
                "  |  \n" +
                "  5:ANALYTIC\n" +
                "  |  functions: [, row_number(), ]\n" +
                "  |  order by: 1: v1 ASC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
    }

    @Test
    public void testRowNumberWithMultipleAggregates() throws Exception {
        // Test multiple aggregates with row_number to ensure all are preserved
        String sql = "SELECT row_number() OVER(ORDER BY v1) as rid, " +
                "count(*) as cnt, max(v2) as max_v2, min(v2) as min_v2, sum(v2) as sum_v2 " +
                "FROM s1 GROUP BY v1, v2";

        String plan = getFragmentPlan(sql);

        // Verify all aggregate functions are present in the plan
        assertContains(plan, "  2:Project\n" +
                "  |  <slot 1> : 1: v1\n" +
                "  |  <slot 5> : 5: count\n" +
                "  |  <slot 6> : clone(2: v2)\n" +
                "  |  <slot 7> : 2: v2\n" +
                "  |  <slot 8> : 8: sum\n" +
                "  |  \n" +
                "  1:AGGREGATE (update finalize)\n" +
                "  |  output: count(*), sum(2: v2)\n" +
                "  |  group by: 1: v1, 2: v2");

        assertContains(plan, "  6:Project\n" +
                "  |  <slot 5> : 5: count\n" +
                "  |  <slot 6> : 6: max\n" +
                "  |  <slot 7> : 7: min\n" +
                "  |  <slot 8> : 8: sum\n" +
                "  |  <slot 9> : 9: row_number()\n" +
                "  |  \n" +
                "  5:ANALYTIC\n" +
                "  |  functions: [, row_number(), ]\n" +
                "  |  order by: 1: v1 ASC\n" +
                "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
    }

    @Test
    public void testArrayAggDistinctWindowMarksNonRewrittenTypesDistinct() throws Exception {
        starRocksAssert.withTable("CREATE TABLE t_aad (k INT, g INT, dt DATE, ts DATETIME, j JSON, a ARRAY<INT>, " +
                "v BIGINT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES (\"replication_num\" = \"1\")");
        try {
            // array_agg_distinct only covers boolean, numeric, string and date arguments. Other types keep the
            // generic array_agg window function, which removes duplicates only when the function is marked distinct.
            for (String col : List.of("cast(ts as time)", "j", "a")) {
                String plan =
                        getThriftPlan("select k, array_agg(distinct " + col + ") over (partition by g) from t_aad");
                assertNotContains(plan, "array_agg_distinct");
                assertContains(plan, "function_name:array_agg)");
                assertContains(plan, "is_distinct:true");
            }
            String plan = getThriftPlan("select k, array_agg(distinct j) over (partition by g order by k) from t_aad");
            assertContains(plan, "is_distinct:true");
            // numeric and date arguments are rewritten to array_agg_distinct
            for (String col : List.of("v", "dt", "ts")) {
                plan = getThriftPlan("select k, array_agg(distinct " + col + ") over (partition by g) from t_aad");
                assertContains(plan, "array_agg_distinct");
                plan = getThriftPlan(
                        "select k, array_agg(distinct " + col + ") over (partition by g order by k) from t_aad");
                assertContains(plan, "array_agg_distinct");
            }
            // without DISTINCT nothing is marked
            plan = getThriftPlan("select k, array_agg(dt) over (partition by g) from t_aad");
            assertNotContains(plan, "is_distinct:true");
        } finally {
            starRocksAssert.dropTable("t_aad");
        }
    }

    @Test
    public void testRangeFramesWithDifferentIntervals() throws Exception {
        String sql = "select sum(t1c) over (order by id_date range between interval %s preceding and current row), " +
                "sum(t1c) over (order by id_date range between interval %s preceding and current row) " +
                "from test_all_type";
        for (String[] pair : new String[][] { {"1 day", "7 day"}, {"1 day", "1 month"}}) {
            String plan = getFragmentPlan(String.format(sql, pair[0], pair[1]));
            Assertions.assertEquals(2, StringUtils.countMatches(plan, ":ANALYTIC"), plan);
        }
        // the same interval still shares one operator
        String plan = getFragmentPlan(String.format(sql, "1 day", "1 DAY"));
        Assertions.assertEquals(1, StringUtils.countMatches(plan, ":ANALYTIC"), plan);
    }
}
