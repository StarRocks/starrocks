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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class EliminateConstantValueTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        FeConstants.runningUnitTest = true;
    }

    @AfterAll
    public static void afterClass() {
        PlanTestBase.afterClass();
    }

    @Test
    public void testWithCrossJoin() throws Exception {
        {
            String sql = "select t1.L_ORDERKEY, t1.L_PARTKEY, t2.col " +
                    "from lineitem_partition t1 join (select '2000-01-01' as col) t2 on true ";
            String plan = getFragmentPlan(sql);
            PlanTestBase.assertContains(plan, "  1:Project\n" +
                    "  |  <slot 1> : 1: L_ORDERKEY\n" +
                    "  |  <slot 2> : 2: L_PARTKEY\n" +
                    "  |  <slot 20> : '2000-01-01'\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: lineitem_partition");
        }
        {
            String sql = "select t1.*, t2.col from lineitem_partition t1 join (select '2000-01-01' as col) t2 on true ";
            String plan = getFragmentPlan(sql);
            PlanTestBase.assertContains(plan, "  1:Project\n" +
                    "  |  <slot 1> : 1: L_ORDERKEY\n" +
                    "  |  <slot 2> : 2: L_PARTKEY\n" +
                    "  |  <slot 3> : 3: L_SUPPKEY\n" +
                    "  |  <slot 4> : 4: L_LINENUMBER\n" +
                    "  |  <slot 5> : 5: L_QUANTITY\n" +
                    "  |  <slot 6> : 6: L_EXTENDEDPRICE\n" +
                    "  |  <slot 7> : 7: L_DISCOUNT\n" +
                    "  |  <slot 8> : 8: L_TAX\n" +
                    "  |  <slot 9> : 9: L_RETURNFLAG\n" +
                    "  |  <slot 10> : 10: L_LINESTATUS\n" +
                    "  |  <slot 11> : 11: L_SHIPDATE\n" +
                    "  |  <slot 12> : 12: L_COMMITDATE\n" +
                    "  |  <slot 13> : 13: L_RECEIPTDATE\n" +
                    "  |  <slot 14> : 14: L_SHIPINSTRUCT\n" +
                    "  |  <slot 15> : 15: L_SHIPMODE\n" +
                    "  |  <slot 16> : 16: L_COMMENT\n" +
                    "  |  <slot 17> : 17: PAD\n" +
                    "  |  <slot 20> : '2000-01-01'\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: lineitem_partitio");
        }
    }

    @Test
    public void testWithInnerJoin() throws Exception {
        {
            String sql = "select t1.L_ORDERKEY, t1.L_PARTKEY, t2.col " +
                    "from lineitem_partition t1 join (select '2000-01-01' as col) t2 on true ";
            String plan = getFragmentPlan(sql);
            PlanTestBase.assertContains(plan, "  1:Project\n" +
                    "  |  <slot 1> : 1: L_ORDERKEY\n" +
                    "  |  <slot 2> : 2: L_PARTKEY\n" +
                    "  |  <slot 20> : '2000-01-01'\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: lineitem_partition");
        }

        // join on single column
        {
            String sql = "select t1.L_ORDERKEY, t1.L_PARTKEY, t2.col " +
                    "from lineitem_partition t1 join (select '2000-01-01' as col) t2 on t1.L_SHIPDATE = t2.col";
            String plan = getFragmentPlan(sql);
            PlanTestBase.assertContains(plan, "  1:Project\n" +
                    "  |  <slot 1> : 1: L_ORDERKEY\n" +
                    "  |  <slot 2> : 2: L_PARTKEY\n" +
                    "  |  <slot 20> : '2000-01-01'\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: lineitem_partition\n" +
                    "     PREAGGREGATION: ON\n" +
                    "     PREDICATES: 11: L_SHIPDATE = '2000-01-01'");
        }

        // join on multi columns
        {
            String sql = "select t1.L_ORDERKEY, t1.L_PARTKEY, t2.col1, t2.col2 " +
                    "from lineitem_partition t1 join (select '2000-01-01' as col1, 'key1' as col2) t2 " +
                    "on t1.L_SHIPDATE = t2.col1 and t1.L_PARTKEY = t2.col2;";
            String plan = getFragmentPlan(sql);
            PlanTestBase.assertContains(plan, "  1:Project\n" +
                    "  |  <slot 1> : 1: L_ORDERKEY\n" +
                    "  |  <slot 2> : 2: L_PARTKEY\n" +
                    "  |  <slot 21> : '2000-01-01'\n" +
                    "  |  <slot 22> : 'key1'\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: lineitem_partition\n" +
                    "     PREAGGREGATION: ON\n" +
                    "     PREDICATES: 11: L_SHIPDATE = '2000-01-01', CAST(2: L_PARTKEY AS VARCHAR(1048576)) = 'key1'");
        }
    }

    @Test
    public void testWithLeftOuterJoin() throws Exception {
        {
            String sql = "select t1.L_ORDERKEY, t1.L_PARTKEY, t2.col " +
                    "from lineitem_partition t1 left outer join (select '2000-01-01' as col) t2 on true ";
            String plan = getFragmentPlan(sql);
            PlanTestBase.assertContains(plan, "  1:Project\n" +
                    "  |  <slot 1> : 1: L_ORDERKEY\n" +
                    "  |  <slot 2> : 2: L_PARTKEY\n" +
                    "  |  <slot 19> : '2000-01-01'\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: lineitem_partition");
        }

        // join on single column
        {
            String sql = "select t1.L_ORDERKEY, t1.L_PARTKEY, t2.col " +
                    "from lineitem_partition t1 left outer join (select '2000-01-01' as col) t2 on t1.L_SHIPDATE = t2.col";
            String plan = getFragmentPlan(sql);
            PlanTestBase.assertContains(plan, "  1:Project\n" +
                    "  |  <slot 1> : 1: L_ORDERKEY\n" +
                    "  |  <slot 2> : 2: L_PARTKEY\n" +
                    "  |  <slot 19> : CASE WHEN CAST(11: L_SHIPDATE AS DATETIME) = CAST('2000-01-01' AS DATETIME) " +
                    "THEN '2000-01-01' ELSE NULL END\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: lineitem_partition");
        }

        // join on multi columns
        {
            String sql = "select t1.L_ORDERKEY, t1.L_PARTKEY, t2.col1, t2.col2 " +
                    "from lineitem_partition t1 left outer join (select '2000-01-01' as col1, 'key1' as col2) t2 " +
                    "on t1.L_SHIPDATE = t2.col1 and t1.L_PARTKEY = t2.col2;";
            String plan = getFragmentPlan(sql);
            PlanTestBase.assertContains(plan, "  1:Project\n" +
                    "  |  <slot 1> : 1: L_ORDERKEY\n" +
                    "  |  <slot 2> : 2: L_PARTKEY\n" +
                    "  |  <slot 19> : CASE WHEN 25: expr THEN '2000-01-01' ELSE NULL END\n" +
                    "  |  <slot 20> : CASE WHEN 25: expr THEN 'key1' ELSE NULL END\n" +
                    "  |  common expressions:\n" +
                    "  |  <slot 21> : CAST(11: L_SHIPDATE AS DATETIME)\n" +
                    "  |  <slot 22> : CAST(2: L_PARTKEY AS VARCHAR(1048576))\n" +
                    "  |  <slot 23> : 21: cast = CAST('2000-01-01' AS DATETIME)\n" +
                    "  |  <slot 24> : 22: cast = 'key1'\n" +
                    "  |  <slot 25> : (23: expr) AND (24: expr)\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: lineitem_partition");
        }

        // left outer join with predicate referencing constant-side column (IS NULL)
        {
            String sql = "select t1.L_ORDERKEY, t1.L_PARTKEY, t2.col " +
                    "from lineitem_partition t1 left outer join (select '2000-01-01' as col) t2 on t1.L_SHIPDATE = t2.col " +
                    "where t2.col IS NULL";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:Project\n" +
                    "  |  <slot 1> : 1: L_ORDERKEY\n" +
                    "  |  <slot 2> : 2: L_PARTKEY\n" +
                    "  |  <slot 19> : CASE WHEN CAST(11: L_SHIPDATE AS DATETIME) = CAST('2000-01-01' AS DATETIME) " +
                    "THEN '2000-01-01' ELSE NULL END\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: lineitem_partition\n" +
                    "     PREAGGREGATION: ON\n" +
                    "     PREDICATES: (11: L_SHIPDATE != '2000-01-01') OR (11: L_SHIPDATE IS NULL)");
        }

        {
            String sql = "WITH this_tbl AS (\n" +
                    "     SELECT 'ST000' AS station\n" +
                    " ),\n" +
                    " source_tbl AS (\n" +
                    "     SELECT 'ST001' AS station\n" +
                    " ),\n" +
                    " ranked AS (\n" +
                    "     SELECT *,\n" +
                    "            ROW_NUMBER() OVER (PARTITION BY station ORDER BY station) AS rn\n" +
                    "     FROM source_tbl\n" +
                    " ),\n" +
                    " best AS (\n" +
                    "     SELECT station FROM ranked WHERE rn = 1\n" +
                    " )\n" +
                    " SELECT b.station, t.station\n" +
                    " FROM best b\n" +
                    " LEFT JOIN this_tbl t ON b.station = t.station\n" +
                    " WHERE t.station IS NULL";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:Project\n" +
                    "  |  <slot 5> : 5: station\n" +
                    "  |  <slot 8> : CASE WHEN 5: station = 'ST000' THEN 'ST000' ELSE NULL END\n" +
                    "  |  \n" +
                    "  6:SELECT\n" +
                    "  |  predicates: 6: row_number() = 1\n" +
                    "  |  \n" +
                    "  5:ANALYTIC\n" +
                    "  |  functions: [, row_number(), ]\n" +
                    "  |  partition by: 5: station\n" +
                    "  |  order by: 5: station ASC\n" +
                    "  |  window: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                    "  |  \n" +
                    "  4:SORT\n" +
                    "  |  order by: <slot 5> 5: station ASC\n" +
                    "  |  analytic partition by: 5: station\n" +
                    "  |  offset: 0\n" +
                    "  |  \n" +
                    "  3:SELECT\n" +
                    "  |  predicates: if(5: station = 'ST000', 'ST000', NULL) IS NULL");
        }
    }

    @Test
    public void testWithRightOuterJoin1() throws Exception {
        // right outer join which constant operators are in right side cannot be eliminated.
        String sql = "select t1.L_ORDERKEY, t1.L_PARTKEY, t2.col " +
                "from lineitem_partition t1 right outer join (select '2000-01-01' as col) t2 on true ";
        String plan = getFragmentPlan(sql);
        PlanTestBase.assertContains(plan, "  4:NESTLOOP JOIN\n" +
                "  |  join op: RIGHT OUTER JOIN\n" +
                "  |  colocate: false, reason: \n" +
                "  |  \n" +
                "  |----3:Project\n" +
                "  |    |  <slot 22> : 1\n" +
                "  |    |  \n" +
                "  |    2:UNION\n" +
                "  |       constant exprs: \n" +
                "  |           NULL");
    }

    @Test
    public void testWithRightOuterJoin2() throws Exception {
        {
            String sql = "select t1.L_ORDERKEY, t1.L_PARTKEY, t2.col " +
                    "from (select '2000-01-01' as col) t2 right outer join lineitem_partition t1 on true ";
            String plan = getFragmentPlan(sql);
            PlanTestBase.assertContains(plan, "  1:Project\n" +
                    "  |  <slot 2> : '2000-01-01'\n" +
                    "  |  <slot 3> : 3: L_ORDERKEY\n" +
                    "  |  <slot 4> : 4: L_PARTKEY\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: lineitem_partition");
        }

        // join on single column
        {
            String sql = "select t1.L_ORDERKEY, t1.L_PARTKEY, t2.col " +
                    "from (select '2000-01-01' as col) t2 right outer join lineitem_partition t1 on t1.L_SHIPDATE = t2.col";
            String plan = getFragmentPlan(sql);
            PlanTestBase.assertContains(plan, "  1:Project\n" +
                    "  |  <slot 2> : CASE WHEN CAST(13: L_SHIPDATE AS DATETIME) = CAST('2000-01-01' AS DATETIME) " +
                    "THEN '2000-01-01' ELSE NULL END\n" +
                    "  |  <slot 3> : 3: L_ORDERKEY\n" +
                    "  |  <slot 4> : 4: L_PARTKEY\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: lineitem_partition\n" +
                    "     PREAGGREGATION: ON");
        }

        // right outer join with predicate referencing constant-side column (IS NULL)
        {
            String sql = "select t1.L_ORDERKEY, t1.L_PARTKEY, t2.col " +
                    "from (select '2000-01-01' as col) t2 right outer join lineitem_partition t1 on t1.L_SHIPDATE = t2.col " +
                    "where t2.col IS NULL";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  1:Project\n" +
                    "  |  <slot 2> : CASE WHEN CAST(13: L_SHIPDATE AS DATETIME) = CAST('2000-01-01' AS DATETIME) " +
                    "THEN '2000-01-01' ELSE NULL END\n" +
                    "  |  <slot 3> : 3: L_ORDERKEY\n" +
                    "  |  <slot 4> : 4: L_PARTKEY\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: lineitem_partition\n" +
                    "     PREAGGREGATION: ON\n" +
                    "     PREDICATES: (13: L_SHIPDATE != '2000-01-01') OR (13: L_SHIPDATE IS NULL)");
        }
    }

    @Test
    public void testWithLeftSemiJoin() throws Exception {
        String sql = "select * " +
                "from (select '2000-01-01' as col) t2 left semi join lineitem_partition t1 on t1.L_SHIPDATE = t2.col";
        String plan = getFragmentPlan(sql);
        PlanTestBase.assertContains(plan, "4:NESTLOOP JOIN\n" +
                "  |  join op: LEFT SEMI JOIN\n" +
                "  |  colocate: false, reason: \n" +
                "  |  other join predicates: 13: L_SHIPDATE = '2000-01-01'");
    }

    @Test
    public void testWithRightSemiJoin() throws Exception {
        String sql = "select * " +
                "from (select '2000-01-01' as col) t2 right semi join lineitem_partition t1 on t1.L_SHIPDATE = t2.col";
        String plan = getFragmentPlan(sql);
        PlanTestBase.assertContains(plan, "  5:HASH JOIN\n" +
                "  |  join op: LEFT SEMI JOIN (BROADCAST)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 20: cast = 21: cast");
    }

    @Test
    public void testJoinWithMultiRows() throws Exception {
        String sql = "select t1.L_ORDERKEY, t1.L_PARTKEY, t2.col " +
                "from lineitem_partition t1 join (select '2000-01-01' as col union all select '2000-01-01' as col) t2 on true ";
        String plan = getFragmentPlan(sql);
        PlanTestBase.assertContains(plan, "  3:NESTLOOP JOIN\n" +
                "  |  join op: CROSS JOIN\n" +
                "  |  colocate: false, reason: ");
    }

    // An uncorrelated scalar subquery is computed once: a non-deterministic value stays on the single-row side of the
    // join and is referenced by slot, instead of being inlined into a per-row scan predicate or projection.
    @Test
    public void testNonDeterministicSingleValueNotInlined() throws Exception {
        String plan = getFragmentPlan("select * from t0 where v1 = 1 or (select sleep(3)) is not null");
        assertContains(plan, "other join predicates: (1: v1 = 1) OR (5: sleep IS NOT NULL)");
        assertContains(plan, "<slot 5> : sleep(3)");

        plan = getFragmentPlan("select * from t0 where v1 = 1 or (select rand()) > 0.5");
        assertContains(plan, "other join predicates: (1: v1 = 1) OR (5: rand > 0.5)");
        assertContains(plan, "<slot 5> : rand()");

        plan = getFragmentPlan("select t0.v1, t.c from t0 join (select uuid() as c) t on true");
        assertContains(plan, "join op: CROSS JOIN");
        assertContains(plan, "<slot 5> : uuid()");

        plan = getFragmentPlan("select t0.v1, t.c from t0 join (select sleep(1) + 1 as c) t on true");
        assertContains(plan, "join op: CROSS JOIN");
        assertContains(plan, "<slot 5> : CAST(sleep(1) AS SMALLINT) + 1");
    }

    @Test
    public void testDeterministicSingleValueStillInlined() throws Exception {
        String plan = getFragmentPlan("select * from t0 where v1 = 1 or (select abs(-3)) > v2");
        assertContains(plan, "PREDICATES: (1: v1 = 1) OR (2: v2 < CAST(abs(-3) AS BIGINT))");
        assertNotContains(plan, "NESTLOOP JOIN");
    }
}
