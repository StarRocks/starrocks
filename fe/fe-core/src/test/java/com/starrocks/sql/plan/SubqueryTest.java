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
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.analyzer.SemanticException;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

public class SubqueryTest extends PlanTestBase {

    @Test
    public void testCorrelatedSubqueryWithEqualsExpressions() throws Exception {
        String sql = "select t0.v1 from t0 where (t0.v2 in (select t1.v4 from t1 where t0.v3 + t1.v5 = 1)) is NULL";
        String plan = getFragmentPlan(sql);
        Assertions.assertTrue(plan.contains("15:NESTLOOP JOIN\n" +
                "  |  join op: INNER JOIN\n" +
                "  |  colocate: false, reason: \n" +
                "  |  other predicates: 3: v3 + 11: v5 = 1, if(((2: v2 IS NULL) AND (17: expr)) " +
                "OR ((13: countNotNulls < 12: countRows) AND (((17: expr) AND (2: v2 IS NOT NULL)) " +
                "AND (8: v4 IS NULL))), TRUE, FALSE)\n" +
                "  |    common sub expr:\n" +
                "  |    <slot 16> : (14: expr) OR (15: expr)\n" +
                "  |    <slot 17> : NOT (16: expr)\n" +
                "  |    <slot 14> : 12: countRows IS NULL\n" +
                "  |    <slot 15> : 12: countRows = 0"), plan);
        assertContains(plan, "8:HASH JOIN\n" +
                "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 2: v2 = 8: v4\n" +
                "  |  other join predicates: 3: v3 + 9: v5 = 1");
    }

    @Test
    public void testCountConstantWithSubquery() throws Exception {
        String sql = "SELECT 1 FROM (SELECT COUNT(1) FROM t0 WHERE false) t;";
        String thriftPlan = getThriftPlan(sql);
        Assertions.assertTrue(thriftPlan.contains("function_name:count"));
    }

    @Test
    public void testSubqueryGatherJoin() throws Exception {
        String sql = "select t1.v5 from (select * from t0 limit 1) as x inner join t1 on x.v1 = t1.v4";
        String plan = getFragmentPlan(sql);
        assertContains(plan, " OUTPUT EXPRS:\n"
                + "  PARTITION: RANDOM\n"
                + "\n"
                + "  STREAM DATA SINK\n"
                + "    EXCHANGE ID: 02\n"
                + "    UNPARTITIONED\n"
                + "\n"
                + "  1:OlapScanNode\n"
                + "     TABLE: t0");
    }

    @Test
    public void testSubqueryBroadJoin() throws Exception {
        String sql = "select t1.v5 from t0 inner join[broadcast] t1 on cast(t0.v1 as int) = cast(t1.v4 as int)";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  |  equal join conjunct: 7: cast = 8: cast\n");
        assertContains(plan, "<slot 7> : CAST(1: v1 AS INT)");
        assertContains(plan, "<slot 8> : CAST(4: v4 AS INT)");
    }

    @Test
    public void testMultiScalarSubquery() throws Exception {
        String sql = "SELECT CASE \n"
                + "    WHEN (SELECT count(*) FROM t1 WHERE v4 BETWEEN 1 AND 20) > 74219\n"
                + "    THEN ( \n"
                + "        SELECT avg(v7) FROM t2 WHERE v7 BETWEEN 1 AND 20\n"
                + "        )\n"
                + "    ELSE (\n"
                + "        SELECT avg(v8) FROM t2 WHERE v8 BETWEEN 1 AND 20\n"
                + "        ) END AS bucket1\n"
                + "FROM t0\n"
                + "WHERE v1 = 1;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  12:Project\n"
                + "  |  <slot 13> : 13: count\n"
                + "  |  <slot 18> : 17: avg\n"
                + "  |  \n"
                + "  11:NESTLOOP JOIN\n"
                + "  |  join op: CROSS JOIN\n"
                + "  |  colocate: false, reason: \n"
                + "  |  \n"
                + "  |----10:EXCHANGE\n"
                + "  |    \n"
                + "  7:Project\n");
        assertContains(plan, "  STREAM DATA SINK\n"
                + "    EXCHANGE ID: 15\n"
                + "    UNPARTITIONED\n"
                + "\n"
                + "  14:AGGREGATE (update finalize)\n"
                + "  |  output: avg(5: v8)\n");
    }

    @Test
    public void testBetweenScalarSubqueryAttachApplyOnlyOnce() throws Exception {
        String sql = "with table_dt as (select if(v4 > 10, 10, v4) as v_date from t1) " +
                "select v1 from t0 where (select v_date from table_dt) between 1 and 2";
        String plan = getFragmentPlan(sql);
        assertEquals(1, StringUtils.countMatches(plan, "ASSERT NUMBER OF ROWS"));
    }

    @Test
    public void testSubqueryLimit() throws Exception {
        String sql = "select * from t0 where 2 = (select v4 from t1 limit 1);";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "4:SELECT\n" +
                "  |  predicates: 4: v4 = 2\n" +
                "  |  \n" +
                "  3:ASSERT NUMBER OF ROWS\n" +
                "  |  assert number of rows: LE 1");
    }

    @Test
    public void testUnionSubqueryDefaultLimit() throws Exception {
        connectContext.getSessionVariable().setSqlSelectLimit(2);
        String sql = "select * from (select * from t0 union all select * from t0) xx limit 10;";
        String plan = getFragmentPlan(sql);
        connectContext.getSessionVariable().setSqlSelectLimit(SessionVariable.DEFAULT_SELECT_LIMIT);
        assertContains(plan, "RESULT SINK\n" +
                "\n" +
                "  5:EXCHANGE\n" +
                "     limit: 10");
        assertContains(plan, "  0:UNION\n" +
                "  |  limit: 10\n" +
                "  |  \n" +
                "  |----4:EXCHANGE\n" +
                "  |       limit: 10\n" +
                "  |    \n" +
                "  2:EXCHANGE\n" +
                "     limit: 10\n");
    }

    @Test
    public void testExistsRewrite() throws Exception {
        String sql =
                "select count(*) FROM  test.join1 WHERE  EXISTS (select max(id) from test.join2 where join2.id = join1.id)";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "LEFT SEMI JOIN");
    }

    @Test
    public void testMultiNotExistPredicatePushDown() throws Exception {
        FeConstants.runningUnitTest = true;
        connectContext.setDatabase("test");

        String sql =
                "select * from join1 where join1.dt > 1 and NOT EXISTS " +
                        "(select * from join1 as a where join1.dt = 1 and a.id = join1.id)" +
                        "and NOT EXISTS (select * from join1 as a where join1.dt = 2 and a.id = join1.id);";
        String plan = getFragmentPlan(sql);

        assertContains(plan, "5:HASH JOIN\n" +
                "  |  join op: LEFT ANTI JOIN (COLOCATE)\n" +
                "  |  colocate: true\n" +
                "  |  equal join conjunct: 2: id = 9: id\n" +
                "  |  other join predicates: 1: dt = 2");
        assertContains(plan, "2:HASH JOIN\n" +
                "  |  join op: LEFT ANTI JOIN (COLOCATE)\n" +
                "  |  colocate: true\n" +
                "  |  equal join conjunct: 2: id = 5: id\n" +
                "  |  other join predicates: 1: dt = 1");
        assertContains(plan, "0:OlapScanNode\n" +
                "     TABLE: join1\n" +
                "     PREAGGREGATION: ON\n" +
                "     PREDICATES: 1: dt > 1");
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testAssertWithJoin() throws Exception {
        String sql =
                "SELECT max(1) FROM t0 WHERE 1 = (SELECT t1.v4 FROM t0, t1 WHERE t1.v4 IN (SELECT t1.v4 FROM  t1))";
        String plan = getFragmentPlan(sql);
        assertContains(plan, ("11:Project\n" +
                "  |  <slot 7> : 7: v4\n" +
                "  |  \n" +
                "  10:HASH JOIN\n" +
                "  |  join op: LEFT SEMI JOIN (BROADCAST)"));
    }

    @Test
    public void testCorrelatedSubQuery() {
        String sql =
                "select count(*) from t2 where (select v4 from t1 where (select v1 from t0 where t2.v7 = 1) = 1)  = 1";
        Throwable exception = assertThrows(SemanticException.class, () -> getFragmentPlan(sql));
        assertThat(exception.getMessage(), containsString("Column '`test`.`t2`.`v7`' cannot be resolved"));
    }

    @Test
    public void testConstScalarSubQuery() throws Exception {
        String sql = "select * from t0 where 2 = (select v4 from t1)";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "4:SELECT\n" +
                "  |  predicates: 4: v4 = 2\n" +
                "  |  \n" +
                "  3:ASSERT NUMBER OF ROWS");
        assertContains(plan, "1:OlapScanNode\n" +
                "     TABLE: t1\n" +
                "     PREAGGREGATION: ON\n" +
                "     partitions=0/1");
    }

    @Test
    public void testOuterColumnInSubqueryWindow() throws Exception {
        // an outer column in a window function of a subquery was planned inside the subquery and failed late with
        // "missing statistic of col" or "Invalid plan"
        String[] sqls = {
                "select (select sum(t0.v2) over () from t1 limit 1) from t0",
                "select (select sum(v4 + t0.v2) over (partition by v5) from t1 limit 1) from t0",
                "select (select row_number() over (partition by t0.v2) from t1 limit 1) from t0",
                "select (select row_number() over (order by t0.v2) from t1 limit 1) from t0",
                "select (select row_number() over (order by t0.v2 + v5) from t1 limit 1) from t0",
                "select (select v4 from t1 order by sum(t0.v2) over () limit 1) from t0",
                "select (select v4 from t1 order by row_number() over (order by t0.v2) limit 1) from t0",
                "select * from t0 where v1 in (select row_number() over (partition by t0.v2) from t1)",
                "select * from t0 where exists (select lag(t0.v3) over (order by v4) from t1)",
        };
        for (String sql : sqls) {
            assertExceptionMsgContains(sql, "Only support use correlated columns in the where clause of subqueries");
        }

        assertContains(getFragmentPlan("select (select sum(v4) over (partition by v5 order by v6 + 1) " +
                "from t1 limit 1) from t0"), "ASSERT NUMBER OF ROWS");
        assertContains(getFragmentPlan("select * from t0 where v1 in " +
                "(select row_number() over (partition by v5) from t1 where t1.v6 > 1)"), "LEFT SEMI JOIN");
        assertContains(getFragmentPlan("select v1, sum(v2) over (partition by v3 order by v1 + 1) from t0 " +
                "where v1 in (select v4 from t1)"), "ANALYTIC");
    }

    @Test
    public void testOuterColumnInSubqueryOrderBy() throws Exception {
        // an outer column in the ORDER BY of a subquery was planned inside the subquery and failed late with
        // "missing statistic of col"
        String[] sqls = {
                "select * from t0 where v1 in (select v4 from t1 order by t0.v2 limit 10)",
                "select * from t0 where v1 not in (select v4 from t1 order by t0.v2 limit 10)",
                "select * from t0 where exists (select v4 from t1 order by t0.v2 limit 10)",
                "select * from t0 where v1 = (select v4 from t1 order by t0.v2 limit 1)",
                "select (select v4 from t1 order by t0.v2 limit 1) from t0",
                "select (select v4 from t1 order by t0.v2 + v5 desc limit 1) from t0",
                // a window over an expression rebuilds the expression mapping before the ORDER BY
                "select (select sum(v4) over (order by v5 + 1) from t1 order by t0.v2 limit 1) from t0",
                "select (select sum(v4) over (partition by v5 + 1) from t1 order by t0.v2 limit 1) from t0",
                "select * from t0 where v1 in (select sum(v4) over (order by v5 + 1) from t1 order by t0.v2 limit 10)",
                // an outer column grouped or aggregated in the subquery
                "select (select sum(v4) from t1 group by t0.v2 order by t0.v2 limit 1) from t0",
                "select (select sum(v4) from t1 order by sum(t0.v2) limit 1) from t0",
        };
        for (String sql : sqls) {
            assertExceptionMsgContains(sql, "Only support use correlated columns in the where clause of subqueries");
        }

        assertContains(getFragmentPlan("select * from t0 where v1 in (select v4 from t1 order by v5 limit 10)"),
                "LEFT SEMI JOIN");
        assertContains(getFragmentPlan("select (select v4 from t1 order by v4 + v5 limit 1) from t0"),
                "ASSERT NUMBER OF ROWS");
        assertContains(getFragmentPlan("select v1 from t0 where v2 in (select v4 from t1) order by v3 limit 5"),
                "LEFT SEMI JOIN");
        assertContains(getFragmentPlan("select (select sum(v4) from t1 order by sum(v5) limit 1) from t0"),
                "ASSERT NUMBER OF ROWS");
        assertContains(getFragmentPlan(
                "select (select sum(v4) over (order by v5 + 1) from t1 order by v4 limit 1) from t0"),
                "ASSERT NUMBER OF ROWS");
    }

    @Test
    public void testCorrelatedComplexInSubQuery() throws Exception {
        String sql = "SELECT v4  FROM t1\n" +
                "WHERE ( (\"1969-12-09 14:18:03\") IN (\n" +
                "          SELECT t2.v8 FROM t2 WHERE (t1.v5) = (t2.v9))\n" +
                "    ) IS NULL\n";
        // a constant on the left of an IN subquery used as a value is planned like a column
        assertContains(getFragmentPlan(sql), "countRows");
    }

    @Test
    public void testInSubQueryWithAggAndPredicate() throws Exception {
        FeConstants.runningUnitTest = true;
        {
            String sql = "SELECT DISTINCT 1\n" +
                    "FROM test_all_type\n" +
                    "WHERE (t1a IN \n" +
                    "   (\n" +
                    "      SELECT v1\n" +
                    "      FROM t0\n" +
                    "   )\n" +
                    ")IS NULL";

            String plan = getFragmentPlan(sql);
            assertContains(plan, "17:Project\n" +
                    "  |  <slot 15> : 1\n" +
                    "  |  \n" +
                    "  16:NESTLOOP JOIN\n" +
                    "  |  join op: INNER JOIN\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  other join predicates: CASE WHEN");
        }
        {
            String sql = "SELECT DISTINCT 1\n" +
                    "FROM test_all_type\n" +
                    "WHERE t1a IN \n" +
                    "   (\n" +
                    "      SELECT v1\n" +
                    "      FROM t0\n" +
                    "   )\n" +
                    "IS NULL";

            String plan = getFragmentPlan(sql);
            assertContains(plan, "17:Project\n" +
                    "  |  <slot 15> : 1\n" +
                    "  |  \n" +
                    "  16:NESTLOOP JOIN\n" +
                    "  |  join op: INNER JOIN\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  other join predicates: CASE WHEN ");
        }
        {
            String sql = "SELECT DISTINCT(t1d)\n" +
                    "FROM test_all_type\n" +
                    "WHERE (t1a IN \n" +
                    "   (\n" +
                    "      SELECT v1\n" +
                    "      FROM t0\n" +
                    "   )\n" +
                    ")IS NULL";

            String plan = getFragmentPlan(sql);
            assertContains(plan, "  17:Project\n" +
                    "  |  <slot 4> : 4: t1d\n" +
                    "  |  \n" +
                    "  16:NESTLOOP JOIN\n" +
                    "  |  join op: INNER JOIN\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  other join predicates: CASE WHEN ");
        }
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testCTEAnchorProperty() throws Exception {
        String sql = "explain SELECT\n" +
                "max (t0_2.v1 IN (SELECT t0_2.v1 FROM  t0 AS t0_2 where abs(2) < 1) )\n" +
                "FROM\n" +
                "  t0 AS t0_2\n" +
                "GROUP BY\n" +
                "  ( CAST(t0_2.v1 AS INT) - NULL ) IN (SELECT subt0.v1  FROM  t1 " +
                "AS t1_3 RIGHT ANTI JOIN t0 subt0 ON t1_3.v5 = subt0.v1 ),\n" +
                "  t0_2.v1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  30:HASH JOIN\n" +
                "  |  join op: LEFT OUTER JOIN (BUCKET_SHUFFLE(S))\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 1: v1 = 16: v1\n" +
                "  |  \n" +
                "  |----29:AGGREGATE (merge finalize)");
    }

    @Test
    public void testHavingSubquery() throws Exception {
        String sql = "SELECT \n" +
                "  LPAD('x', 1878790738, '') \n" +
                "FROM \n" +
                "  t1 AS t1_104, \n" +
                "  t2 AS t2_105\n" +
                "GROUP BY \n" +
                "  t2_105.v7, \n" +
                "  t2_105.v8 \n" +
                "HAVING \n" +
                "  (\n" +
                "    (\n" +
                "      MIN(\n" +
                "        (t2_105.v9) IN (\n" +
                "          (\n" +
                "            SELECT \n" +
                "              t1_104.v4 \n" +
                "            FROM \n" +
                "              t1 AS t1_104 \n" +
                "            WHERE \n" +
                "              (t2_105.v8) IN ('')\n" +
                "          )\n" +
                "        )\n" +
                "      )\n" +
                "    ) IS NULL\n" +
                "  );";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "20:HASH JOIN\n" +
                "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 6: v9 = 13: v4\n" +
                "  |  other join predicates: CAST(5: v8 AS VARCHAR(1048576)) = ''\n" +
                "  |  \n" +
                "  |----19:EXCHANGE");
        assertContains(plan, "13:NESTLOOP JOIN\n" +
                "  |  join op: LEFT OUTER JOIN\n" +
                "  |  colocate: false, reason: \n" +
                "  |  other join predicates: CAST(5: v8 AS VARCHAR(1048576)) = ''");
    }

    @Test
    public void testComplexInAndExistsPredicate() throws Exception {
        String sql = "select * from t0 where t0.v1 in (select v4 from t1) " +
                "or (t0.v2=0 and t0.v1 in (select v7 from t2));";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  24:HASH JOIN\n" +
                "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 1: v1 = 12: v7");
        assertContains(plan, "  9:HASH JOIN\n" +
                "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 1: v1 = 16: v4");

        sql = "select * from t0 where exists (select v4 from t1) " +
                "or (t0.v2=0 and exists (select v7 from t2));";
        plan = getFragmentPlan(sql);
        assertContains(plan, "  13:NESTLOOP JOIN\n" +
                "  |  join op: INNER JOIN\n" +
                "  |  colocate: false, reason: \n" +
                "  |  other join predicates: (7: expr) OR ((2: v2 = 0) AND (12: COUNT(1) > 0))");
    }

    @Test
    public void testSubqueryReorder() throws Exception {
        String sql = "select * from t0 join t1 on t0.v3 = t1.v6 where t1.v5 > (select t2.v7 from t2);";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  6:NESTLOOP JOIN\n" +
                "  |  join op: INNER JOIN\n" +
                "  |  colocate: false, reason: \n" +
                "  |  other join predicates: 5: v5 > 7: v7\n" +
                "  |  \n" +
                "  |----5:EXCHANGE\n" +
                "  |    \n" +
                "  1:OlapScanNode\n" +
                "     TABLE: t1");
    }

    @Test
    public void testMultiSubqueryReorder() throws Exception {
        String sql = "select * from t0 join t1 on t0.v3 = t1.v6 " +
                "where t1.v5 > (select t2.v7 from t2) and t1.v4 < (select t3.v10 from t3);";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  15:HASH JOIN\n" +
                "  |  join op: INNER JOIN (BROADCAST)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 3: v3 = 6: v6\n" +
                "  |  \n" +
                "  |----14:EXCHANGE\n" +
                "  |    \n" +
                "  0:OlapScanNode\n" +
                "     TABLE: t0");
        assertContains(plan, "  12:NESTLOOP JOIN\n" +
                "  |  join op: INNER JOIN\n" +
                "  |  colocate: false, reason: \n" +
                "  |  other join predicates: 4: v4 < 11: v10\n" +
                "  |  \n" +
                "  |----11:EXCHANGE\n" +
                "  |    \n" +
                "  7:Project\n" +
                "  |  <slot 4> : 4: v4\n" +
                "  |  <slot 5> : 5: v5\n" +
                "  |  <slot 6> : 6: v6\n" +
                "  |  \n" +
                "  6:NESTLOOP JOIN\n" +
                "  |  join op: INNER JOIN\n" +
                "  |  colocate: false, reason: \n" +
                "  |  other join predicates: 5: v5 > 7: v7\n" +
                "  |  \n" +
                "  |----5:EXCHANGE\n" +
                "  |    \n" +
                "  1:OlapScanNode\n" +
                "     TABLE: t1");
    }

    @Test
    public void testCorrelatedScalarNonAggSubqueryByWhereClause() throws Exception {
        {
            String sql = "SELECT * FROM t0\n" +
                    "WHERE t0.v2 > (\n" +
                    "      SELECT t1.v5 FROM t1\n" +
                    "      WHERE t0.v1 = t1.v4\n" +
                    ");";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:Project\n" +
                    "  |  <slot 1> : 1: v1\n" +
                    "  |  <slot 2> : 2: v2\n" +
                    "  |  <slot 3> : 3: v3\n" +
                    "  |  \n" +
                    "  6:SELECT\n" +
                    "  |  predicates: 2: v2 > 7: v5\n" +
                    "  |  \n" +
                    "  5:Project\n" +
                    "  |  <slot 1> : 1: v1\n" +
                    "  |  <slot 2> : 2: v2\n" +
                    "  |  <slot 3> : 3: v3\n" +
                    "  |  <slot 7> : 9: anyValue\n" +
                    "  |  <slot 10> : assert_true((8: countRows IS NULL) OR (8: countRows <= 1), " +
                    "'correlate scalar subquery result must 1 row')\n" +
                    "  |  \n" +
                    "  4:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 4: v4");
            assertContains(plan, "  2:AGGREGATE (update finalize)\n" +
                    "  |  output: count(1), any_value(5: v5)\n" +
                    "  |  group by: 4: v4");
        }
        {
            String sql = "SELECT * FROM t0\n" +
                    "WHERE t0.v2 > (\n" +
                    "      SELECT t1.v5 FROM t1\n" +
                    "      WHERE t0.v1 = t1.v4 and t1.v4 = 10 and t1.v5 < 2\n" +
                    ");";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:Project\n" +
                    "  |  <slot 1> : 1: v1\n" +
                    "  |  <slot 2> : 2: v2\n" +
                    "  |  <slot 3> : 3: v3\n" +
                    "  |  \n" +
                    "  6:SELECT\n" +
                    "  |  predicates: 2: v2 > 7: v5\n" +
                    "  |  \n" +
                    "  5:Project\n" +
                    "  |  <slot 1> : 1: v1\n" +
                    "  |  <slot 2> : 2: v2\n" +
                    "  |  <slot 3> : 3: v3\n" +
                    "  |  <slot 7> : 9: anyValue\n" +
                    "  |  <slot 10> : assert_true((8: countRows IS NULL) OR (8: countRows <= 1), " +
                    "'correlate scalar subquery result must 1 row')\n" +
                    "  |  \n" +
                    "  4:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 4: v4");
            assertContains(plan, "2:AGGREGATE (update finalize)\n" +
                    "  |  output: count(1), any_value(5: v5)\n" +
                    "  |  group by: 4: v4\n" +
                    "  |  \n" +
                    "  1:OlapScanNode\n" +
                    "     TABLE: t1\n" +
                    "     PREAGGREGATION: ON\n" +
                    "     PREDICATES: 4: v4 = 10, 5: v5 < 2\n" +
                    "     partitions=0/1\n" +
                    "     rollup: t1\n" +
                    "     tabletRatio=0/0\n" +
                    "     tabletList=\n" +
                    "     cardinality=1\n" +
                    "     avgRowSize=2.0\n");
        }
        {
            connectContext.getSessionVariable().setNewPlanerAggStage(2);
            String sql = "select l.id_decimal from test_all_type l \n" +
                    "where l.id_decimal > (\n" +
                    "    select r.id_decimal from test_all_type_not_null r\n" +
                    "    where l.t1a = r.t1a\n" +
                    ");";
            String plan = getVerboseExplain(sql);
            assertContains(plan,
                    "args: DECIMAL64; result: DECIMAL64(10,2); args nullable: false; result nullable: true");
            assertContains(plan, "  7:Project\n" +
                    "  |  output columns:\n" +
                    "  |  10 <-> [10: id_decimal, DECIMAL64(10,2), true]\n" +
                    "  |  21 <-> [23: anyValue, DECIMAL64(10,2), true]");
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    public void testCorrelatedScalarNonAggSubqueryBySelectClause() throws Exception {
        {
            String sql = "SELECT t0.*, (\n" +
                    "      SELECT t1.v5 FROM t1\n" +
                    "      WHERE t0.v1 = t1.v4\n" +
                    ") as t1_v5 FROM t0;";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "5:Project\n" +
                    "  |  <slot 1> : 1: v1\n" +
                    "  |  <slot 2> : 2: v2\n" +
                    "  |  <slot 3> : 3: v3\n" +
                    "  |  <slot 7> : 9: anyValue\n" +
                    "  |  <slot 10> : assert_true((8: countRows IS NULL) OR (8: countRows <= 1), " +
                    "'correlate scalar subquery result must 1 row')\n" +
                    "  |  \n" +
                    "  4:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 4: v4");
            assertContains(plan, "2:AGGREGATE (update finalize)\n" +
                    "  |  output: count(1), any_value(5: v5)\n" +
                    "  |  group by: 4: v4");
        }
    }

    @Test
    public void testCorrelatedScalarNonAggSubqueryByHavingClause() throws Exception {
        {
            String sql = "SELECT v1, SUM(v2) FROM t0\n" +
                    "GROUP BY v1\n" +
                    "HAVING SUM(v2) > (\n" +
                    "      SELECT t1.v5 FROM t1\n" +
                    "      WHERE t0.v1 = t1.v4\n" +
                    ");";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "9:Project\n" +
                    "  |  <slot 1> : 1: v1\n" +
                    "  |  <slot 4> : 4: sum\n" +
                    "  |  \n" +
                    "  8:SELECT\n" +
                    "  |  predicates: 4: sum > 8: v5\n" +
                    "  |  \n" +
                    "  7:Project\n" +
                    "  |  <slot 1> : 1: v1\n" +
                    "  |  <slot 4> : 4: sum\n" +
                    "  |  <slot 8> : 10: anyValue\n" +
                    "  |  <slot 11> : assert_true((9: countRows IS NULL) OR (9: countRows <= 1), " +
                    "'correlate scalar subquery result must 1 row')\n" +
                    "  |  \n" +
                    "  6:HASH JOIN\n" +
                    "  |  join op: RIGHT OUTER JOIN (PARTITIONED)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 5: v4 = 1: v1");
            assertContains(plan, "1:AGGREGATE (update finalize)\n" +
                    "  |  output: count(1), any_value(6: v5)\n" +
                    "  |  group by: 5: v4");
        }
    }

    @Test
    public void testCorrelatedScalarNonAggSubqueryWithExpression() throws Exception {
        String sql = "SELECT \n" +
                "  subt0.v1 \n" +
                "FROM \n" +
                "  (\n" +
                "    SELECT \n" +
                "      t0.v1\n" +
                "    FROM \n" +
                "      t0 \n" +
                "    WHERE \n" +
                "      (\n" +
                "          SELECT \n" +
                "            t2.v7 \n" +
                "          FROM \n" +
                "            t2 \n" +
                "          WHERE \n" +
                "            t0.v2 = 284082749\n" +
                "      ) >= 1\n" +
                "  ) subt0;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "2:AGGREGATE (update finalize)\n" +
                "  |  output: count(1), any_value(4: v7)\n" +
                "  |  group by: \n" +
                "  |  \n" +
                "  1:OlapScanNode\n" +
                "     TABLE: t2");
        sql = "SELECT \n" +
                "  subt0.v1 \n" +
                "FROM \n" +
                "  (\n" +
                "    SELECT \n" +
                "      t0.v1\n" +
                "    FROM \n" +
                "      t0 \n" +
                "    WHERE \n" +
                "      (\n" +
                "          SELECT \n" +
                "            t2.v7 \n" +
                "          FROM \n" +
                "            t2 \n" +
                "          WHERE \n" +
                "            t0.v2 = t2.v8 + 1\n" +
                "      ) >= 1\n" +
                "  ) subt0;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "2:AGGREGATE (update finalize)\n" +
                "  |  output: count(1), any_value(4: v7)\n" +
                "  |  group by: 8: add\n" +
                "  |  \n" +
                "  1:Project\n" +
                "  |  <slot 4> : 4: v7\n" +
                "  |  <slot 8> : 5: v8 + 1");
    }

    @Test
    public void testCorrelationScalarSubqueryWithNonEQPredicate() throws Exception {
        String sql = "SELECT v1, SUM(v2) FROM t0\n" +
                "GROUP BY v1\n" +
                "HAVING SUM(v2) > (\n" +
                "      SELECT t1.v5 FROM t1\n" +
                "      WHERE nullif(false, t0.v1 < 0)\n" +
                ");";
        String plan = getFragmentPlan(sql);
        // the predicate only reads the outer column, so it filters the distinct outer values
        assertContains(plan, "predicates: nullif(FALSE, 14: v1 < 0)");
        assertContains(plan, "assert_true((9: countRows IS NULL) OR (9: countRows <= 1), " +
                "'correlate scalar subquery result must 1 row')");
        assertContains(plan, "equal join conjunct: 14: v1 <=> 12: v1");
    }

    @Test
    public void testNonEQCorrelatedScalarAggSubquery() throws Exception {
        String sql = "select v1, (select count(*) from t1 where t1.v4 = t0.v1 and t1.v5 < t0.v2) c from t0";
        String plan = getFragmentPlan(sql);
        // count is 0, not NULL, for outer rows without a qualifying inner row
        assertContains(plan, "  15:Project\n" +
                "  |  <slot 1> : 9: v1\n" +
                "  |  <slot 8> : ifnull(7: count, 0)\n" +
                "  |  \n" +
                "  14:HASH JOIN\n" +
                "  |  join op: RIGHT OUTER JOIN (BUCKET_SHUFFLE(S))\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 12: v1 <=> 9: v1\n" +
                "  |  equal join conjunct: 13: v2 <=> 10: v2");
        assertContains(plan, "  10:AGGREGATE (update finalize)\n" +
                "  |  output: count(*)\n" +
                "  |  group by: 12: v1, 13: v2\n" +
                "  |  \n" +
                "  9:HASH JOIN\n" +
                "  |  join op: INNER JOIN (BROADCAST)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 12: v1 = 4: v4\n" +
                "  |  other join predicates: 5: v5 < 13: v2");
        // the outer input is shared by the outer side and the distinct correlation values
        assertContains(plan, "MultiCastDataSinks");
    }

    @Test
    public void testCorrelatedCountLikeAggSubqueryOnEmptyInput() throws Exception {
        {
            String sql = "select v1, (select count_if(v6 > 0) from t1 where t1.v4 = t0.v1 and t1.v5 < t0.v2) c " +
                    "from t0";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "ifnull(8: count_if, 0)");
        }
        {
            // equality-only correlation
            String sql = "select v1, (select count_if(v6 > 0) from t1 where t1.v4 = t0.v1) c from t0";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "ifnull(8: count_if, 0)");
        }
        {
            // the empty result of bitmap_union is an empty bitmap, not NULL
            String sql = "select v1, bitmap_to_string((select bitmap_union(to_bitmap(v6)) from t1 " +
                    "where t1.v4 = t0.v1 and t1.v5 < t0.v2)) c from t0";
            Throwable exception = assertThrows(SemanticException.class, () -> getFragmentPlan(sql));
            assertThat(exception.getMessage(), containsString("Not support Non-EQ correlated predicate"));
        }
        {
            // the empty result of an agg-state combinator depends on the aggregate function, e.g. 0 for count_merge
            String sql = "select v1, (select count_merge(count_state(v6)) from t1 " +
                    "where t1.v4 = t0.v1 and t1.v5 < t0.v2) c from t0";
            Throwable exception = assertThrows(SemanticException.class, () -> getFragmentPlan(sql));
            assertThat(exception.getMessage(), containsString("Not support Non-EQ correlated predicate"));
        }
    }

    @Test
    public void testCorrelatedCountSubqueryWithHaving() throws Exception {
        // HAVING is evaluated on the normalized count, so a row it rejects returns NULL, not 0, and an empty input
        // returns 0 only when HAVING accepts it
        {
            String sql = "select v1, (select count(*) from t1 where t1.v4 = t0.v1 having count(*) > 1) c from t0";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "<slot 8> : CASE WHEN 9: ifnull > 1 THEN 9: ifnull ELSE NULL END");
            assertContains(plan, "<slot 9> : ifnull(7: count, 0)");
            assertNotContains(plan, "having: 7: count > 1");
        }
        {
            String sql = "select v1, (select count_if(v6 > 0) from t1 where t1.v4 = t0.v1 " +
                    "having count_if(v6 > 0) = 0) c from t0";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "<slot 9> : CASE WHEN 10: ifnull = 0 THEN 10: ifnull ELSE NULL END");
            assertContains(plan, "<slot 10> : ifnull(8: count_if, 0)");
        }
        {
            // A correlated HAVING is rejected, even without ONLY_FULL_GROUP_BY, so the HAVING moved into the
            // subquery output above is never correlated.
            long sqlMode = connectContext.getSessionVariable().getSqlMode();
            try {
                connectContext.getSessionVariable().setSqlMode(0);
                String sql = "select v1, (select count_if(v6 > 0) from t1 where t1.v4 = t0.v1 " +
                        "having count_if(v6 > 0) = t0.v2) c from t0";
                Throwable exception = assertThrows(Exception.class, () -> getFragmentPlan(sql));
                assertThat(exception.getMessage(),
                        containsString("Only support use correlated columns in the where clause of subqueries"));
            } finally {
                connectContext.getSessionVariable().setSqlMode(sqlMode);
            }
        }
    }

    @Test
    public void testNonEQCorrelatedExistsSubqueryOutsideWhereConjuncts() throws Exception {
        {
            String sql = "select v1, exists (select 1 from t1 where t1.v4 = t0.v1 and t1.v5 > t0.v2) e from t0";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "<slot 8> : 9: countRows IS NOT NULL");
            assertContains(plan, "equal join conjunct: 13: v1 = 4: v4\n" +
                    "  |  other join predicates: 5: v5 > 14: v2");
        }
        {
            String sql = "select v1, case when not exists (select 1 from t1 where t1.v4 = t0.v1 and t1.v5 <> t0.v2) " +
                    "then 1 else 0 end from t0";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "<slot 9> : if(NOT (10: countRows IS NOT NULL), 1, 0)");
            assertContains(plan, "other join predicates: 5: v5 != 15: v2");
        }
        {
            // no equality at all
            String sql = "select * from t0 where v3 > 0 or exists (select 1 from t1 where t1.v4 < t0.v1)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  13:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BUCKET_SHUFFLE(S))\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 10: v1 <=> 13: v1\n" +
                    "  |  other predicates: (12: v3 > 0) OR (9: countRows IS NOT NULL)");
            assertContains(plan, "  11:NESTLOOP JOIN\n" +
                    "  |    |  join op: INNER JOIN\n" +
                    "  |    |  colocate: false, reason: \n" +
                    "  |    |  other join predicates: 4: v4 < 13: v1");
        }
    }

    @Test
    public void testNonEQCorrelatedScalarSubquery() throws Exception {
        String sql = "select v1, (select v6 from t1 where t1.v4 = t0.v1 and t1.v5 < t0.v2) c from t0";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "<slot 7> : 9: anyValue");
        assertContains(plan, "assert_true((8: countRows IS NULL) OR (8: countRows <= 1), " +
                "'correlate scalar subquery result must 1 row')");
        assertContains(plan, "equal join conjunct: 14: v1 <=> 11: v1\n" +
                "  |  equal join conjunct: 15: v2 <=> 12: v2");
    }

    @Test
    public void testNonEQCorrelatedInSubqueryOutsideWhereConjuncts() {
        String sql = "select v1, v2 in (select v5 from t1 where t1.v4 = t0.v1 and t1.v6 < t0.v3) from t0";
        Throwable exception = assertThrows(SemanticException.class, () -> getFragmentPlan(sql));
        assertThat(exception.getMessage(), containsString("Not support Non-EQ correlated predicate"));
    }

    @Test
    public void testOnClauseCorrelatedScalarAggSubquery() throws Exception {
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = (select count(*) from t1 where t0.v2 = t1.v5)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  8:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason:");
            assertContains(plan, "  5:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 2: v2 = 8: v5\n" +
                    "  |  other predicates: 1: v1 = ifnull(10: count, 0)");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on (select count(*) from t0 where t0.v2 = t1.v5) = t1.v5";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  8:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: ");
            assertContains(plan, "  5:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 5: v5 = 8: v2\n" +
                    "  |  other predicates: ifnull(10: count, 0) = 5: v5");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = (select count(*) from t1 where t0.v2 = t1.v5) + t1.v6";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  8:NESTLOOP JOIN\n" +
                    "  |  join op: INNER JOIN\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  other join predicates: 1: v1 = 11: count + 6: v6");
            assertContains(plan, "  4:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 2: v2 = 8: v5");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = t1.v4 " +
                    "and t0.v3 = (select count(*) from t1 where t0.v2 = t1.v5)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  8:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 4: v4 = 1: v1");
            assertContains(plan, "  5:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 2: v2 = 8: v5\n" +
                    "  |  other predicates: 3: v3 = ifnull(10: count, 0)");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on (select count(*) from t0 where t0.v2 = t1.v5) + t0.v3 = t1.v5";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  8:NESTLOOP JOIN\n" +
                    "  |  join op: INNER JOIN\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  other join predicates: 11: count + 3: v3 = 5: v5");
            assertContains(plan, "  4:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 5: v5 = 8: v2");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = (select count(*) from t1 where t0.v2 = t1.v5 and t0.v3 = t1.v6)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  8:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: ");
            assertContains(plan, "HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 2: v2 = 8: v5\n" +
                    "  |  equal join conjunct: 3: v3 = 9: v6\n" +
                    "  |  other predicates: 1: v1 = ifnull(10: count, 0)");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = (select count(*) from t1 where t0.v2 = t1.v5) " +
                    "and t1.v6 = (select max(v7) from t2 where t2.v8 = t0.v1)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  13:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 16: max = 6: v6");
            assertContains(plan, "  9:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 13: v8");
            assertContains(plan, "  4:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 2: v2 = 8: v5\n" +
                    "  |  other predicates: 1: v1 = ifnull(10: count, 0)");
        }
    }

    @Test
    public void testOnClauseCorrelatedScalarNonAggSubquery() throws Exception {
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = (select v4 from t1 where t0.v2 = t1.v5)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  10:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: ");
            assertContains(plan, "  5:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 2: v2 = 8: v5");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = t1.v4 " +
                    "and t0.v3 = (select v4 from t1 where t0.v2 = t1.v5)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  10:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 4: v4 = 1: v1");
            assertContains(plan, "  5:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 2: v2 = 8: v5");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = (select v4 from t1 where t0.v2 = t1.v5 and t1.v5 = 10 and t1.v6 != 3)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  11:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: ");
            assertContains(plan, "HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 2: v2 = 8: v5");
            assertContains(plan, "OlapScanNode\n" +
                    "     TABLE: t1\n" +
                    "     PREAGGREGATION: ON\n" +
                    "     PREDICATES: 8: v5 = 10, 9: v6 != 3\n");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on (select v1 from t0,t2 where t0.v2 = t1.v5 and t0.v2 = t2.v7) * 2 = t1.v4";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  16:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: ");
            assertContains(plan, "11:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BUCKET_SHUFFLE(S))\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 5: v5 = 8: v2");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = t1.v4 " +
                    "and t0.v3 = (select v4 from t1 where t0.v2 = t1.v5) " +
                    "and t1.v6 = (select v8 from t2 where t2.v9 = t0.v3)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  15:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 4: v4\n" +
                    "  |  equal join conjunct: 14: v8 = 6: v6");
            assertContains(plan, "  9:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 3: v3 = 13: v9");
            assertContains(plan, "  4:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 2: v2 = 8: v5");
        }
    }

    @Test
    public void testOnClauseNonCorrelatedScalarAggSubquery() throws Exception {
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(false);
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = (select count(*) from t3 join t4)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  16:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason:");
            assertContains(plan, "  12:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 13: count");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on (select count(*) from t3) = t1.v5";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  9:NESTLOOP JOIN\n"
                    + "  |  join op: CROSS JOIN\n"
                    + "  |  colocate: false, reason: ");
            assertContains(plan, "  6:HASH JOIN\n"
                    + "  |  join op: INNER JOIN (BROADCAST)\n"
                    + "  |  colocate: false, reason: \n"
                    + "  |  equal join conjunct: 5: v5 = 10: count");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = (select count(*) from t1)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  9:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: ");
            assertContains(plan, "  5:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 10: count");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = (select count(*) from t0)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  9:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: ");
            assertContains(plan, "  5:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 10: count");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = t1.v4 " +
                    "and t0.v3 = (select count(*) from t0)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  9:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 4: v4");
            assertContains(plan, "  5:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 3: v3 = 10: count");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = t1.v4 " +
                    "and t0.v3 = (select count(*) from t0) " +
                    "and t1.v5 != (select count(*) from t2)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  15:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 4: v4");
            assertContains(plan, "  5:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 3: v3 = 10: count");
            assertContains(plan, "  12:NESTLOOP JOIN\n" +
                    "  |  join op: INNER JOIN\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  other join predicates: 5: v5 != 15: count");
        }
    }

    @Test
    public void testOnClauseNonCorrelatedScalarNonAggSubquery() throws Exception {
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = (select t2.v8 from t2 where t2.v7 = 10)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  11:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: ");
            assertContains(plan, "  7:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 8: v8");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = (select t2.v7 + t3.v10 from t2 join t3)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  14:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: ");
            assertContains(plan, "  10:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 13: expr");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = t1.v4 " +
                    "and t0.v3 = (select t2.v8 from t2 where t2.v7 = 10)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  11:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 4: v4");
            assertContains(plan, "  7:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 3: v3 = 8: v8");
        }
        {
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = t1.v4 " +
                    "and t0.v3 = (select t2.v8 from t2 where t2.v7 = 10) " +
                    "and t0.v2 = (select t2.v9 from t2 where t2.v8 < 100)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  19:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 4: v4");
            assertContains(plan, "  15:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 2: v2 = 13: v9");
            assertContains(plan, "  7:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 3: v3 = 8: v8");
        }
    }

    @Test
    public void testOnClauseExistentialSubquery() throws Exception {
        {
            // Uncorrelated 1
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = t1.v4 " +
                    "and t0.v1 = (exists (select v7 from t2 where t2.v8 = 1))";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  12:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BUCKET_SHUFFLE(S))\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 4: v4");
            assertContains(plan, "  8:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (PARTITIONED)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 13: cast");
        }
        {
            // Uncorrelated 2
            String sql = "select * from t0 " +
                    "join t1 on " +
                    "t0.v1 = (exists (select v7 from t2 where t2.v8 = 1))";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  11:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: ");
            assertContains(plan, "HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 13: cast");
        }
        {
            // Uncorrelated 3, multi subqueries
            String sql = "select * from t0 " +
                    "join t1 on " +
                    "t0.v1 = (not exists (select v7 from t2 where t2.v8 = 1)) " +
                    "and t1.v4 = (exists(select v10 from t3 where t3.v11 < 5))";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  19:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: ");
            assertContains(plan, "HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 20: cast");
            assertContains(plan, "HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 4: v4 = 19: cast");
        }
        {
            // correlated 1
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = t1.v4 " +
                    "and t0.v1 = (exists (select v7 from t2 where t2.v8 = t1.v5))";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  8:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 4: v4 = 1: v1\n" +
                    "  |  equal join conjunct: 12: cast = 1: v1");
            assertContains(plan, "  4:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 5: v5 = 8: v8\n" +
                    "  |  other predicates: CAST(11: countRows IS NOT NULL AS BIGINT) IS NOT NULL");
        }
        {
            // correlated 2
            String sql = "select * from t0 " +
                    "join t1 on " +
                    "t0.v1 = (exists (select v7 from t2 where t2.v8 = t1.v5))";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  8:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 12: cast = 1: v1");
            assertContains(plan, "  4:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 5: v5 = 8: v8\n" +
                    "  |  other predicates: CAST(11: countRows IS NOT NULL AS BIGINT) IS NOT NULL");
        }
        {
            // correlated 3, multi subqueries
            String sql = "select * from t0 " +
                    "join t1 on " +
                    "t0.v1 = (exists (select v7 from t2 where t2.v8 = t1.v5)) " +
                    "and t0.v2 = (not exists(select v11 from t3 where t3.v10 = t0.v1))";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 17: cast = 1: v1");
            assertContains(plan, "  4:HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 5: v5 = 8: v8\n" +
                    "  |  other predicates: CAST(15: countRows IS NOT NULL AS BIGINT) IS NOT NULL");
            assertContains(plan, "HASH JOIN\n" +
                    "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 11: v10\n" +
                    "  |  other predicates: 2: v2 = CAST(16: countRows IS NULL AS BIGINT)");
        }
    }

    @Test
    public void testOnClauseQuantifiedSubquery() throws Exception {
        {
            // Uncorrelated 1
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = t1.v4 " +
                    "and t0.v1 in (select v7 from t2 where t2.v8 = 1)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  9:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BUCKET_SHUFFLE(S))\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 4: v4");
            assertContains(plan, "  5:HASH JOIN\n" +
                    "  |  join op: LEFT SEMI JOIN (PARTITIONED)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 7: v7");
        }
        {
            // Uncorrelated 2
            String sql = "select * from t0 " +
                    "join t1 on " +
                    "t0.v1 in (select v7 from t2)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: ");
            assertContains(plan, "  3:HASH JOIN\n" +
                    "  |  join op: LEFT SEMI JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 7: v7");
        }
        {
            // Uncorrelated 3, multi subqueries
            String sql = "select * from t0 " +
                    "join t1 on " +
                    "t0.v1 not in (select v7 from t2) " +
                    "and t0.v2 in (select v8 from t2)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  11:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason:");
            assertContains(plan, "7:HASH JOIN\n" +
                    "  |  join op: LEFT SEMI JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 2: v2 = 12: v8");
            assertContains(plan, "3:HASH JOIN\n" +
                    "  |  join op: NULL AWARE LEFT ANTI JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 7: v7");
        }
        {
            // correlated 1
            String sql = "select * from t0 " +
                    "join t1 on t0.v1 = t1.v4 " +
                    "and t0.v1 in (select v7 from t2 where t2.v9 = t0.v3)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 4: v4");
            assertContains(plan, "  3:HASH JOIN\n" +
                    "  |  join op: LEFT SEMI JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 7: v7\n" +
                    "  |  equal join conjunct: 3: v3 = 9: v9");
        }
        {
            // correlated 2
            String sql = "select * from t0 " +
                    "join t1 on " +
                    "t0.v1 in (select v7 from t2 where t2.v9 = t0.v3)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason:");
            assertContains(plan, "  3:HASH JOIN\n" +
                    "  |  join op: LEFT SEMI JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 7: v7\n" +
                    "  |  equal join conjunct: 3: v3 = 9: v9");
        }
        {
            // correlated 3, multi subqueries
            String sql = "select * from t0 " +
                    "join t1 on " +
                    "t0.v1 in (select v7 from t2 where t2.v9 = t0.v3) " +
                    "and t0.v2 not in (select v8 from t2 where t2.v9 = t0.v2)";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  11:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: ");
            assertContains(plan, "7:HASH JOIN\n" +
                    "  |  join op: NULL AWARE LEFT ANTI JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 2: v2 = 12: v8\n" +
                    "  |  other join predicates: 13: v9 = 2: v2");
            assertContains(plan, "3:HASH JOIN\n" +
                    "  |  join op: LEFT SEMI JOIN (BROADCAST)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 1: v1 = 7: v7\n" +
                    "  |  equal join conjunct: 3: v3 = 9: v9");
        }
    }

    @Test
    public void testOnClauseNotSupportedCases() {
        assertExceptionMsgContains("select * from t0 " +
                        "join t1 on (select v1 from t0 where t0.v2 = t1.v5) = (select v4 from t1 where t0.v2 = t1.v5)",
                "contains more than one subquery");

        assertExceptionMsgContains("select * from t0 " +
                        "join t1 on 1 = (select count(*) from t2 where t0.v1 = t2.v7 and t1.v4 = t2.v7)",
                "referencing columns from more than one table");

        assertExceptionMsgContains("select * from t0 " +
                        "join t1 on 1 = (select count(*) from t2 where t0.v1 = t2.v7 and t1.v4 = t2.v7)",
                "referencing columns from more than one table");

        assertExceptionMsgContains("select * from t0 " +
                        "join t1 on t0.v1 in (select t2.v7 from t2 where t1.v5 = t2.v8)",
                "referencing columns from more than one table");
    }

    @Test
    public void testWherePredicateSubqueryElimination() throws Exception {
        {
            String sql = "select * from t0 where 1 < 1 and v2 = (select v4 from t1);";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "v4");
        }
        {
            String sql = "select * from t0 where 1 = 1 or v2 = (select v4 from t1);";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "v4");
        }
        {
            String sql = "select * from t0 where v1 = 'a' or (1 = 2 and v2 = (select v4 from t1));";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "v4");
        }
        {
            String sql = "select * from t0 where v1 = 'a' and (1 < 2 or v2 = (select v4 from t1));";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "v4");
        }
        {
            String sql =
                    "select * from t0 where v1 = 'a' and (1 < 2 or v2 = (select v4 from t1)) " +
                            "and exists(select v5 from t1 where t0.v3 = t1.v6);";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "v3");
            assertContains(plan, "v6");
            assertNotContains(plan, "v4");
        }
        {
            String sql =
                    "select * from t0 where v1 = 'a' and (1 < 2 and v2 = (select v4 from t1)) " +
                            "and ( 2 != 3  or exists(select v5 from t1 where t0.v3 = t1.v6));";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "v2");
            assertContains(plan, "v4");
            assertNotContains(plan, "v5");
            assertNotContains(plan, "v6");
        }
    }

    @Test
    public void testOnPredicateSubqueryElimination() throws Exception {
        {
            String sql = "select * from t0 join t3 " +
                    "on 1 < 1 and v2 = (select v4 from t1);";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "v4");
        }
        {
            String sql = "select * from t0 join t3 " +
                    "on 1 = 1 or v2 = (select v4 from t1);";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "v4");
        }
        {
            String sql = "select * from t0 join t3 " +
                    "on v1 = 'a' or (1 = 2 and v2 = (select v4 from t1));";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "v4");
        }
        {
            String sql = "select * from t0 join t3 " +
                    "on v1 = 'a' and (1 < 2 or v2 = (select v4 from t1));";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "v4");
        }
        {
            String sql =
                    "select * from t0 where v1 = 'a' and (1 < 2 or v2 = (select v4 from t1)) " +
                            "and exists(select v5 from t1 where t0.v3 = t1.v6);";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "v3");
            assertContains(plan, "v6");
            assertNotContains(plan, "v4");
        }
        {
            String sql =
                    "select * from t0 where v1 = 'a' and (1 < 2 and v2 = (select v4 from t1)) " +
                            "and ( 2 != 3  or exists(select v5 from t1 where t0.v3 = t1.v6));";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "v2");
            assertContains(plan, "v4");
            assertNotContains(plan, "v5");
            assertNotContains(plan, "v6");
        }
    }

    @Test
    public void testHavingPredicateSubqueryElimination() throws Exception {
        {
            String sql = "select v1 from t0 group by v1 " +
                    "having 1 < 1 and sum(v2) = (select v4 from t1);";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "v4");
        }
        {
            String sql = "select v1 from t0 group by v1 " +
                    "having 1 = 1 or sum(v2) = (select v4 from t1);";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "v4");
        }
        {
            String sql = "select v1 from t0 group by v1 " +
                    "having v1 = 'a' or (1 = 2 and max(v2) = (select v4 from t1));";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "v4");
        }
        {
            String sql = "select v1 from t0 group by v1 " +
                    "having v1 = 'a' and (1 < 2 or avg(v2) = (select v4 from t1));";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "v4");
        }
        {
            String sql = "select v1 from t0 group by v1 " +
                    "having v1 = 'a' and (1 < 2 or max(v2) = (select v4 from t1)) " +
                    "and max(v3) = (select max(v5) from t1 where t0.v1 = t1.v6);";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "v3");
            assertContains(plan, "v6");
            assertNotContains(plan, "v4");
        }
        {
            String sql = "select v1 from t0 group by v1 " +
                    "having v1 = 'a' and (1 < 2 and max(v2) = (select v4 from t1)) " +
                    "and ( 2 != 3  or exists(select v5 from t1 where t0.v1 = t1.v6));";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "v2");
            assertContains(plan, "v4");
            assertNotContains(plan, "v5");
            assertNotContains(plan, "v6");
        }
    }

    @Test
    public void testPushDownAssertProject() throws Exception {
        String sql = "select (select 1 from t2) from t0";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 04\n" +
                "    UNPARTITIONED\n" +
                "\n" +
                "  3:Project\n" +
                "  |  <slot 7> : 1\n" +
                "  |  \n" +
                "  2:OlapScanNode\n" +
                "     TABLE: t2");
    }

    @Test
    public void testSubqueryTypeRewrite() throws Exception {
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(false);
        {
            String sql =
                    "select nullif((select max(v4) from t1), (select min(v6) from t1))";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:Project\n"
                    + "  |  <slot 12> : nullif(6: max, 10: min)");
        }
        {
            String sql =
                    "select nullif((select max(v4) from t1), (select avg(v6) from t1))";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:Project\n"
                    + "  |  <slot 12> : nullif(CAST(6: max AS DOUBLE), 10: avg)");
        }
        {
            String sql =
                    "select ifnull((select max(v4) from t1), (select min(v6) from t1))";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:Project\n" +
                    "  |  <slot 12> : ifnull(6: max, 10: min)");
        }
        {
            String sql =
                    "select ifnull((select max(v4) from t1), (select avg(v6) from t1))";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:Project\n" +
                    "  |  <slot 12> : ifnull(CAST(6: max AS DOUBLE), 10: avg)");
        }
        {
            String sql =
                    "select ifnull((select max(v4) from t1), (select min(v6) from t1))";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:Project\n" +
                    "  |  <slot 12> : ifnull(6: max, 10: min)");
        }
        {
            String sql =
                    "select coalesce((select max(v4) from t1), (select any_value(v5) from t1), (select min(v6) from t1))";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  12:Project\n" +
                    "  |  <slot 17> : coalesce(6: max, 11: any_value, 15: min)");
        }
        {
            String sql =
                    "select coalesce((select max(v4) from t1), (select avg(v5) from t1), (select min(v6) from t1))";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  12:Project\n" +
                    "  |  <slot 17> : coalesce(CAST(6: max AS DOUBLE), 11: avg, CAST(15: min AS DOUBLE))");
        }
        {
            String sql =
                    "select case " +
                            "when(select count(*) from t2) > 10 then (select max(v4) from t1) " +
                            "else (select min(v6) from t1) " +
                            "end c";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  13:Project\n" +
                    "  |  <slot 17> : if(11: count > 10, 16: max, 5: min)");
        }
        {
            String sql =
                    "select case " +
                            "when(select count(*) from t2) > 10 then (select max(v4) from t1) " +
                            "else (select avg(v6) from t1) " +
                            "end c";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  13:Project\n" +
                    "  |  <slot 17> : if(11: count > 10, CAST(16: max AS DOUBLE), 5: avg)");
        }
        {
            String sql =
                    "select case " +
                            "when(select count(*) from t2) > 10 then (select max(v4) from t1) " +
                            "when(select count(*) from t3) > 20 then (select any_value(v5) from t1) " +
                            "else (select min(v6) from t1) " +
                            "end c";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  24:Project\n" +
                    "  |  <slot 27> : CASE WHEN 11: count > 10 THEN 16: max WHEN 21: count > 20 " +
                    "THEN 26: any_value ELSE 5: min END");
        }
        {
            String sql =
                    "select case " +
                            "when(select count(*) from t2) > 10 then (select max(v4) from t1) " +
                            "when(select count(*) from t3) > 20 then (select avg(v5) from t1) " +
                            "else (select min(v6) from t1) " +
                            "end c";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  24:Project\n" +
                    "  |  <slot 27> : CASE WHEN 11: count > 10 THEN CAST(16: max AS DOUBLE) " +
                    "WHEN 21: count > 20 THEN 26: avg ELSE CAST(5: min AS DOUBLE) END");
        }
    }

    @Test
    public void testSubqueryTypeCast() throws Exception {
        String sql = "select * from test_all_type where t1a like (select t1a from test_all_type_not_null);";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "5:NESTLOOP JOIN\n" +
                "  |  join op: INNER JOIN\n" +
                "  |  colocate: false, reason: \n" +
                "  |  other join predicates: 1: t1a LIKE 11: t1a");
    }

    @Test
    public void testSubqueryMissLimit() throws Exception {
        String sql = "select * from t0 limit 1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "limit: 1");

        sql = "select * from (select * from t0 limit 1) t";
        plan = getFragmentPlan(sql);
        assertContains(plan, "limit: 1");

        sql = "(select * from t0 limit 1)";
        plan = getFragmentPlan(sql);
        assertContains(plan, "limit: 1");

        sql = "(select * from t0) limit 1";
        plan = getFragmentPlan(sql);
        assertContains(plan, "limit: 1");

        sql = "((select * from t0) limit 2) limit 1";
        plan = getFragmentPlan(sql);
        assertContains(plan, "limit: 1");

        sql = "((select * from t0) limit 1) limit 2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "limit: 1");

        sql = "((select * from t0) limit 1) order by v1 limit 2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:1: v1 | 2: v2 | 3: v3\n" +
                "  PARTITION: UNPARTITIONED\n" +
                "\n" +
                "  RESULT SINK\n" +
                "\n" +
                "  2:TOP-N\n" +
                "  |  order by: <slot 1> 1: v1 ASC\n" +
                "  |  offset: 0\n" +
                "  |  limit: 2\n" +
                "  |  \n" +
                "  1:EXCHANGE\n" +
                "     limit: 1\n" +
                "\n" +
                "PLAN FRAGMENT 1\n" +
                " OUTPUT EXPRS:\n" +
                "  PARTITION: RANDOM\n" +
                "\n" +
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
                "     limit: 1");

        sql = "((select * from t0) limit 2) order by v1 limit 1";
        plan = getFragmentPlan(sql);
        assertContains(plan, "PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:1: v1 | 2: v2 | 3: v3\n" +
                "  PARTITION: UNPARTITIONED\n" +
                "\n" +
                "  RESULT SINK\n" +
                "\n" +
                "  2:TOP-N\n" +
                "  |  order by: <slot 1> 1: v1 ASC\n" +
                "  |  offset: 0\n" +
                "  |  limit: 1\n" +
                "  |  \n" +
                "  1:EXCHANGE\n" +
                "     limit: 2\n" +
                "\n" +
                "PLAN FRAGMENT 1\n" +
                " OUTPUT EXPRS:\n" +
                "  PARTITION: RANDOM\n" +
                "\n" +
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
                "     limit: 2");
    }

    @Test
    public void testSubqueryElimination() throws Exception {
        {
            // Two tables
            String sql = "select * from t0, t1 " +
                    "where t0.v1 = t1.v4 " +
                    "and t0.v2 < 5 and t1.v5 > 10 " +
                    "and t0.v3 < (" +
                    "    select max(v6) from t1 where t0.v1 = t1.v4 and t1.v5 > 10 " +
                    ")";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:SELECT\n" +
                    "  |  predicates: 3: v3 < 12: max\n" +
                    "  |  \n" +
                    "  6:ANALYTIC\n" +
                    "  |  functions: [, max(6: v6), ]\n" +
                    "  |  partition by: 1: v1\n" +
                    "  |  \n" +
                    "  5:SORT\n" +
                    "  |  order by: <slot 1> 1: v1 ASC\n" +
                    "  |  analytic partition by: 1: v1\n" +
                    "  |  offset: 0");
        }
        {
            // Three tables
            String sql = "select * from t0, t1, t2 " +
                    "where t0.v1 = t1.v4 and t1.v4 = t2.v7 " +
                    "and t0.v2 < 5 and t1.v5 > 10 and t2.v8 < 15 " +
                    "and t0.v3 < (" +
                    "    select max(v6) from t1, t2 where t0.v1 = t1.v4 and t1.v4 = t2.v7 and t1.v5 > 10 and t2.v8 < 15" +
                    ")";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  10:SELECT\n" +
                    "  |  predicates: 3: v3 < 18: max\n" +
                    "  |  \n" +
                    "  9:ANALYTIC\n" +
                    "  |  functions: [, max(6: v6), ]\n" +
                    "  |  partition by: 1: v1\n" +
                    "  |  \n" +
                    "  8:SORT\n" +
                    "  |  order by: <slot 1> 1: v1 ASC\n" +
                    "  |  analytic partition by: 1: v1\n" +
                    "  |  offset: 0");
        }
        {
            // Multi correlated conjuncts
            String sql = "select * from t0, t1 " +
                    "where t0.v1 = t1.v4 and t0.v3 = t1.v6 " +
                    "and t0.v2 < 5 and t1.v5 > 10 " +
                    "and t0.v3 < (" +
                    "    select max(v6) from t1 " +
                    "    where t0.v1 = t1.v4 and t0.v3 = t1.v6 " +
                    "    and t1.v5 > 10 " +
                    ")";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:SELECT\n" +
                    "  |  predicates: 3: v3 < 12: max\n" +
                    "  |  \n" +
                    "  6:ANALYTIC\n" +
                    "  |  functions: [, max(6: v6), ]\n" +
                    "  |  partition by: 1: v1, 3: v3\n" +
                    "  |  \n" +
                    "  5:SORT\n" +
                    "  |  order by: <slot 1> 1: v1 ASC, <slot 3> 3: v3 ASC\n" +
                    "  |  analytic partition by: 1: v1, 3: v3\n" +
                    "  |  offset: 0");
        }
        {
            // Argument of aggregate function is complex expr
            String sql = "select * from t0, t1 " +
                    "where t0.v1 = t1.v4 " +
                    "and t0.v2 < 5 and t1.v5 > 10 " +
                    "and t0.v3 < (" +
                    "    select max(v5 / v6 % v4) from t1 where t0.v1 = t1.v4 and t1.v5 > 10 " +
                    ")";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  7:SELECT\n" +
                    "  |  predicates: CAST(3: v3 AS DOUBLE) < 13: max\n" +
                    "  |  \n" +
                    "  6:ANALYTIC\n" +
                    "  |  functions: [, max((CAST(5: v5 AS DOUBLE) / CAST(6: v6 AS DOUBLE)) % CAST(4: v4 AS DOUBLE)), ]\n" +
                    "  |  partition by: 1: v1\n" +
                    "  |  \n" +
                    "  5:SORT\n" +
                    "  |  order by: <slot 1> 1: v1 ASC\n" +
                    "  |  analytic partition by: 1: v1\n" +
                    "  |  offset: 0");
        }
        {
            // Aggregate itself is in another expr
            String sql = "select *, t0.v1 * t0.v2 " +
                    "from t0, t1, t2 " +
                    "where t0.v1 = t1.v4 and t1.v4 = t2.v7 " +
                    "and t0.v2 < 5 and t1.v5 > 10 and t2.v8 > 20 " +
                    "and t0.v3 < (" +
                    "    select max(v9 * 3) /19 from t1, t2 " +
                    "    where t0.v1 = t1.v4 and t1.v4 = t2.v7 and t1.v5 > 10 and t2.v8 > 20" +
                    ")";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  10:SELECT\n" +
                    "  |  predicates: CAST(3: v3 AS DOUBLE) < CAST(21: max AS DOUBLE) / 19.0\n" +
                    "  |  \n" +
                    "  9:ANALYTIC\n" +
                    "  |  functions: [, max(9: v9 * 3), ]\n" +
                    "  |  partition by: 1: v1\n" +
                    "  |  \n" +
                    "  8:SORT\n" +
                    "  |  order by: <slot 1> 1: v1 ASC\n" +
                    "  |  analytic partition by: 1: v1\n" +
                    "  |  offset: 0");
        }
        {
            // Multi-aggregate functions
            String sql = "select * from t0, t1, t2 " +
                    "where t0.v1 = t1.v4 and t1.v4 = t2.v7 " +
                    "and t0.v2 < 5 and t1.v5 > 10 and t2.v8 > 20 " +
                    "and t0.v3 < (" +
                    "    select max(v9)/min(v9%v8) from t1, t2 where t0.v1 = t1.v4 and t1.v4 = t2.v7" +
                    "    and t1.v5 > 10 and t2.v8 > 20" +
                    ")";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "  10:SELECT\n" +
                    "  |  predicates: CAST(3: v3 AS DOUBLE) < CAST(21: max AS DOUBLE) / CAST(22: min AS DOUBLE)\n" +
                    "  |  \n" +
                    "  9:ANALYTIC\n" +
                    "  |  functions: [, max(9: v9), ], [, min(9: v9 % 8: v8), ]\n" +
                    "  |  partition by: 1: v1\n" +
                    "  |  \n" +
                    "  8:SORT\n" +
                    "  |  order by: <slot 1> 1: v1 ASC\n" +
                    "  |  analytic partition by: 1: v1\n" +
                    "  |  offset: 0");
        }
    }

    @Test
    public void testSubqueryCannotElimination() throws Exception {
        {
            // Non-correlated
            String sql = "select * from t0, t1 " +
                    "where t0.v1 = t1.v4 " +
                    "and t0.v2 < 5 and t1.v5 > 10 " +
                    "and t0.v3 < (" +
                    "    select max(v6) from t0, t1 where t0.v1 = t1.v4 " +
                    "    and t0.v2 < 5 and t1.v5 > 10 " +
                    ")";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "ANALYTIC");
        }
        {
            // Subquery miss predicates
            String sql = "select * from t0, t1 " +
                    "where t0.v1 = t1.v4 " +
                    "and t0.v2 < 5 and t1.v5 > 10 " +
                    "and t0.v3 < (" +
                    "    select max(v6) from t1 where t0.v1 = t1.v4" +
                    ")";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "ANALYTIC");
        }
        {
            // Subquery has more predicates
            String sql = "select * from t0, t1 " +
                    "where t0.v1 = t1.v4 " +
                    "and t0.v2 < 5 and t1.v5 > 10 " +
                    "and t0.v3 < (" +
                    "    select max(v6) from t1 where t0.v1 = t1.v4 " +
                    "    and t1.v5 > 10 and t1.v5 < 15" +
                    ")";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "ANALYTIC");
        }
        {
            // Outer block missing correlated conjunct
            String sql = "select * from t0, t1 " +
                    "where t0.v2 < 5 and t1.v5 > 10 " +
                    "and t0.v3 < (" +
                    "    select max(v6) from t1 where t0.v1 = t1.v4 and t1.v5 > 10 " +
                    ")";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "ANALYTIC");
        }
        {
            // Join types other than cross join
            String sql = "select * from t0 left outer join t1 on t0.v1 = t1.v4 " +
                    "where t0.v2 < 5 and t1.v5 > 10 " +
                    "and t0.v3 < (" +
                    "    select max(v6) from t1 where t0.v1 = t1.v4 and t1.v5 > 10 " +
                    ")";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "ANALYTIC");
        }
        {
            // Aggregate with distinct
            String sql = "select * from t0, t1 " +
                    "where t0.v1 = t1.v4 " +
                    "and t0.v2 < 5 and t1.v5 > 10 " +
                    "and t0.v3 < (" +
                    "    select sum(distinct(v6)) from t1 where t0.v1 = t1.v4 and t1.v5 > 10 " +
                    ")";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "ANALYTIC");
        }
        {
            // Aggregate function without window version
            String sql = "select * from t0, t1 " +
                    "where t0.v1 = t1.v4 " +
                    "and t0.v2 < 5 and t1.v5 > 10 " +
                    "and t0.v3 < (" +
                    "    select any_value(v6) from t1 where t0.v1 = t1.v4 and t1.v5 > 10 " +
                    ")";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "ANALYTIC");
        }
        {
            // Same tables
            String sql = "select * from t0, t0 as t1 " +
                    "where t0.v1 = t1.v1 " +
                    "and t0.v2 < 5 and t1.v2 > 10 " +
                    "and t0.v3 < (" +
                    "    select max(t1.v3) from t0 as t1 " +
                    "    where t0.v1 = t1.v1 and t1.v2 > 10" +
                    ")";
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "ANALYTIC");
        }
    }

    @Test
    public void testNestSubquery() throws Exception {
        String sql = "select * from t0 where exists (select * from t1 where t0.v1 in (select v7 from t2));";
        assertExceptionMsgContains(sql, "Getting analyzing error. Detail message: Unsupported complex nested in-subquery.");

        sql = "select * from t0 where exists (select * from t1 where t0.v1 = (select v7 from t2));";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "11:HASH JOIN\n" +
                "  |  join op: LEFT SEMI JOIN (BROADCAST)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 1: v1 = 10: v7");
    }

    @Test
    public void testCorrelatedPredicateRewrite_1() throws Exception {

        String sql = "select v1 from t0 where v1 = 1 or v2 in (select v4 from t1 where v2 = v4 and v5 = 1)";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  |----15:AGGREGATE (merge finalize)\n" +
                "  |    |  group by: 8: v4\n" +
                "  |    |  \n" +
                "  |    14:EXCHANGE");
        assertContains(plan, "9:HASH JOIN\n" +
                "  |  join op: RIGHT OUTER JOIN (BUCKET_SHUFFLE(S))\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 10: v4 = 2: v2\n" +
                "  |  \n" +
                "  |----8:EXCHANGE\n" +
                "  |    \n" +
                "  6:AGGREGATE (merge finalize)\n" +
                "  |  output: count(11: countRows), count(12: countNotNulls)\n" +
                "  |  group by: 10: v4\n" +
                "  |  \n" +
                "  5:EXCHANGE");
    }

    @Test
    public void testCorrelatedPredicateRewrite_2() throws Exception {
        String sql = "select v1 from t0 where v1 in (select v5 from t1 where v1 = v5 and v4 = 3) " +
                "or v2 in (select v4 from t1 where v2 = v4 and v5 = 1)";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "  |----32:AGGREGATE (merge finalize)\n" +
                "  |    |  group by: 12: v4\n" +
                "  |    |  \n" +
                "  |    31:EXCHANGE");
        assertContains(plan, "  27:Project\n" +
                "  |  <slot 1> : 1: v1\n" +
                "  |  <slot 2> : 2: v2\n" +
                "  |  <slot 7> : 7: expr\n" +
                "  |  <slot 15> : 15: countRows\n" +
                "  |  <slot 16> : 16: countNotNulls\n" +
                "  |  \n" +
                "  26:HASH JOIN\n" +
                "  |  join op: RIGHT OUTER JOIN (BUCKET_SHUFFLE(S))\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 14: v4 = 2: v2\n" +
                "  |  \n" +
                "  |----25:EXCHANGE\n" +
                "  |    \n" +
                "  6:AGGREGATE (merge finalize)\n" +
                "  |  output: count(15: countRows), count(16: countNotNulls)\n" +
                "  |  group by: 14: v4\n" +
                "  |  \n" +
                "  5:EXCHANGE");
    }

    @Test
    public void testCaseWhenSubquery1() throws Exception {
        String sql = "with tmp as (select 8 id, 'season' type1, 'a.season' pretype, 'season' ranktype from dual ) " +
                "select case when id = abs(0) then 'a' " +
                "else concat( case when a.pretype is not null then CONCAT(',', a.ranktype) " +
                "else null end, " +
                "case when exists (select 1 from tmp) then (select type1 from tmp) " +
                "else null end) end from tmp a;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "Project\n"
                + "  |  <slot 25> : if(8 = abs(0), 'a', concat(',season', if(26: COUNT(1) > 0, 'season', NULL)))");
    }

    @Test
    public void testCaseWhenSubquery2() throws Exception {
        String sql = "with tmp as (select 8 id, 'season' type1, 'a.season' pretype, 'season' ranktype from dual ) " +
                "select case when id = abs(0) then 'a' else case when exists (select 1 from tmp) " +
                "then (select type1 from tmp) > (select pretype from tmp) else null end end from tmp a;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "Project\n"
                + "  |  <slot 32> : if(8 = abs(0), 'a', CAST(if(33: COUNT(1) > 0, TRUE, NULL) AS VARCHAR))");
    }

    // we can enable this  test after support constant in sub-query
    //    @Test
    //    public void testCaseWhenSubquery3() throws Exception {
    //        String sql = "with tmp as (select 8 id, 'season' type1, 'a.season' pretype, 'season' ranktype from dual ) " +
    //                "select case when id = abs(0) then 'a' else " +
    //                "case when exists (select 1 from tmp) then id in (select id > (select type1 from tmp) from tmp )" +
    //                " else null end end from tmp a;";
    //        Pair<String, ExecPlan> pair = UtFrameUtils.getPlanAndFragment(connectContext, sql);
    //        assertContains(pair.first, "CTEAnchor(cteid=2)");
    //    }

    @Test
    public void testHavingSubqueryNoGroupMode() throws Exception {
        // When ONLY_FULL_GROUP_BY is disabled (sql_mode=0), correlated subqueries in HAVING
        // referencing non-GROUP-BY outer columns should be allowed.
        // The non-GROUP-BY column is implicitly wrapped with any_value().
        String sql = "select v3 from t0 group by v2 having 1 > (select v4 from t1 where t0.v1 = t1.v5)";
        long sqlMode = connectContext.getSessionVariable().getSqlMode();
        try {
            connectContext.getSessionVariable().setSqlMode(0);
            String plan = getFragmentPlan(sql);
            assertContains(plan, "any_value");
        } finally {
            connectContext.getSessionVariable().setSqlMode(sqlMode);
        }
    }

    @Test
    public void testCorrelatedSubqueryNonGroupByColumnNoFullGroupBy() throws Exception {
        // Issue #70996: When ONLY_FULL_GROUP_BY is disabled, correlated subqueries in SELECT
        // referencing non-GROUP-BY outer columns should be allowed.
        long sqlMode = connectContext.getSessionVariable().getSqlMode();
        try {
            connectContext.getSessionVariable().setSqlMode(0);

            // Basic case: single non-GROUP-BY column in subquery correlation
            {
                String sql = "SELECT v1, MAX(v2), " +
                        "(SELECT COUNT(*) FROM t1 WHERE t1.v4 = t0.v1 AND t1.v5 = t0.v3) AS cnt " +
                        "FROM t0 GROUP BY v1";
                String plan = getFragmentPlan(sql);
                // v3 is not in GROUP BY, should be projected through aggregate via any_value
                assertContains(plan, "any_value");
            }

            // Multiple non-GROUP-BY columns in subquery correlation
            {
                String sql = "SELECT v1, MAX(v2), " +
                        "(SELECT COUNT(*) FROM t1 WHERE t1.v4 = t0.v2 AND t1.v5 = t0.v3) AS cnt " +
                        "FROM t0 GROUP BY v1";
                String plan = getFragmentPlan(sql);
                assertContains(plan, "any_value");
            }

            // GROUP-BY column + non-GROUP-BY column in same subquery correlation
            {
                String sql = "SELECT v1, SUM(v2), " +
                        "(SELECT COUNT(*) FROM t1 WHERE t1.v4 = t0.v1 AND t1.v5 = t0.v3) AS cnt " +
                        "FROM t0 GROUP BY v1";
                String plan = getFragmentPlan(sql);
                // v1 is in GROUP BY (no wrapping needed), v3 is not (needs any_value)
                assertContains(plan, "any_value");
            }
        } finally {
            connectContext.getSessionVariable().setSqlMode(sqlMode);
        }
    }

    @Test
    public void testCorrelatedSubqueryNonGroupByColumnFullGroupByRejects() {
        // When ONLY_FULL_GROUP_BY is ON (default), correlated subqueries referencing
        // non-GROUP-BY outer columns should still be rejected.
        long sqlMode = connectContext.getSessionVariable().getSqlMode();
        try {
            connectContext.getSessionVariable().setSqlMode(SqlModeHelper.MODE_ONLY_FULL_GROUP_BY);
            String sql = "SELECT v1, MAX(v2), " +
                    "(SELECT COUNT(*) FROM t1 WHERE t1.v4 = t0.v1 AND t1.v5 = t0.v3) AS cnt " +
                    "FROM t0 GROUP BY v1";
            assertThrows(SemanticException.class, () -> getFragmentPlan(sql));
        } finally {
            connectContext.getSessionVariable().setSqlMode(sqlMode);
        }
    }

    @Test
    public void testComplexCorrelationPredicateInSubquery1() throws Exception {
        String sql = "select v2 in (select v5 from t1 where (t0.v1 IS NULL) = (t1.v4 IS NULL)) from t0";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  1:Project\n" +
                "  |  <slot 5> : 5: v5\n" +
                "  |  <slot 8> : 4: v4 IS NULL\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     TABLE: t1");
    }

    @Test
    public void testComplexCorrelationPredicateNotInSubquery2() {
        String sql = "select v2 not in (select v5 from t1 where t0.v1 = t1.v4 + t0.v1) from t0";
        Assertions.assertThrows(SemanticException.class,
                () -> getFragmentPlan(sql),
                "IN subquery not supported the correlation predicate of the" +
                        " WHERE clause that used multiple outer-table columns at the same time.\n");
    }

    @Test
    public void testUnsupportedInSubquery() {
        String sql = "select * from t0 left join t1 on v1 in (select v7 from t2 where v4 = v8) or v1 < v5;";
        try {
            getFragmentPlan(sql);
            fail("sql should fail");
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().contains("referencing columns from more than one table"), e.getMessage());
        }

        sql = "select * from t0 left join t1 on v1 + v4 in (select v7 from t2) or v1 < v5;";
        try {
            getFragmentPlan(sql);
            fail("sql should fail");
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().contains("referencing columns from more than one table"), e.getMessage());
        }
    }

    @Test
    public void testUnsupportedExistSubquery() {
        String sql = "select * from t0 left join t1 on exists (select v7 from t2 where v1 = v4) or v1 < v5;";
        try {
            getFragmentPlan(sql);
            fail("sql should fail");
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().contains("referencing columns from more than one table"), e.getMessage());
        }
    }

    @Test
    public void testUnionRelationSubquery() throws Exception {
        String sql = "select * from t0 where v2 = 1 and v1 not in (select v4 from t1 union all select v7 from t2);";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "7:HASH JOIN\n" +
                "  |  join op: NULL AWARE LEFT ANTI JOIN (BROADCAST)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 1: v1 = 10: v4");

        sql = "select * from t0 where v2 = 1 and v1 not in ((select v4 from t1 union all select v7 from t2));";
        plan = getFragmentPlan(sql);
        assertContains(plan, "7:HASH JOIN\n" +
                "  |  join op: NULL AWARE LEFT ANTI JOIN (BROADCAST)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 1: v1 = 10: v4");
    }

    @Test
    public void testScalarCountSubquery() throws Exception {
        String sql = "SELECT t0.*, (" +
                "      SELECT count(t1.v5) FROM t1" +
                "      WHERE t0.v1 = t1.v4" +
                ") as t1_v5 FROM t0;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, " <slot 8> : ifnull(7: count, 0)");

        sql = "SELECT t0.*, (" +
                "      SELECT count(t1.v5) + 2 FROM t1" +
                "      WHERE t0.v1 = t1.v4" +
                ") as t1_v5 FROM t0;";
        plan = getFragmentPlan(sql);
        assertContains(plan, " <slot 9> : ifnull(7: count, 0) + 2");

        sql = "SELECT t0.* "
                + " FROM t0"
                + " WHERE t0.v2 = ("
                + "      SELECT if(count(t1.v5) > 0, 'a', 'b') FROM t1"
                + "      WHERE t0.v1 = t1.v4)";
        plan = getFragmentPlan(sql);
        assertContains(plan, "CAST(2: v2 AS VARCHAR(1048576)) = if(ifnull(7: count, 0) > 0, 'a', 'b')");
    }

    @Test
    public void testOneRowCTE1() throws Exception {
        String sql = "WITH from_dt AS (SELECT '20250209' AS dt) "
                + "SELECT * FROM t0 WHERE v1 > (SELECT dt FROM from_dt);";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "PREDICATES: 1: v1 > 20250209");
    }

    @Test
    public void testOneRowCTE2() throws Exception {
        try {
            connectContext.getSessionVariable().setCboCTERuseRatio(0);
            connectContext.getSessionVariable().setOptimizerExecuteTimeout(-1);
            String sql = "WITH from_dt AS (SELECT '20250209' AS dt) "
                    + "SELECT * FROM ( "
                    + " (SELECT * FROM t0 WHERE v1 > (SELECT dt FROM from_dt)) x1 JOIN "
                    + " (SELECT * FROM t1 WHERE v4 > (SELECT dt FROM from_dt)) x2"
                    + ");";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "PREDICATES: 10: v4 > 20250209");
            assertContains(plan, "PREDICATES: 3: v1 > 20250209");
        } finally {
            connectContext.getSessionVariable().setCboCTERuseRatio(1.5);
        }
    }

    @Test
    public void testOrderBySubquery() throws Exception {
        String sql = "SELECT t0.* "
                + " FROM t0"
                + " left join t1 x1 on t0.v2 = x1.v4 and x1.v6 = (select v8 from t2 where v9 = 1 order by v8 limit 1, 1) "
                + " left join t1 xx1 on x1.v5 = xx1.v5 and xx1.v6 = (select v8 from t2 where v9 = 1 order by v8 limit 1) ";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "ASSERT NUMBER OF ROWS");
    }

    @Test
    public void testAssertRowsRelationOutputIsNullable() throws Exception {
        // ASSERT_ROWS fills a NULL row when its input is empty, so a NOT NULL column read through it is nullable.
        // The assert here sits on a gather exchange over an aggregation (SELECT DISTINCT ... LIMIT 1).
        String sql = "select max(t1c) from ASSERT_ROWS(select distinct t1c from test_all_type_not_null limit 1) a " +
                "cross join (values (1), (2)) b(x)";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ASSERT NUMBER OF ROWS");
        assertContains(plan, "args: INT; result: INT; args nullable: true; result nullable: true");
        assertNotContains(plan, "args nullable: false");

        sql = "select max(t1c) from ASSERT_ROWS(select t1c from test_all_type_not_null limit 1) a " +
                "cross join (values (1), (2)) b(x)";
        plan = getVerboseExplain(sql);
        assertNotContains(plan, "args nullable: false");
    }

    @Test
    public void testAssertRowsRelationDoesNotFoldConstant() throws Exception {
        // A constant read through ASSERT_ROWS is NULL on empty input, so neither the projection nor a predicate
        // above the assert may treat it as the constant.
        String sql = "select c, c is null from ASSERT_ROWS(" +
                "select 1 as c from test_all_type_not_null where t1a = \"x\" limit 1) a";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  4:Project\n" +
                "  |  <slot 12> : 11: expr\n" +
                "  |  <slot 13> : 11: expr IS NULL\n" +
                "  |  \n" +
                "  3:ASSERT NUMBER OF ROWS");
    }

    @Test
    public void testCorrelatedSubqueryWithSetOperationIsRejected() throws Exception {
        // RB-1433: the outer columns referenced in a set-operation branch were dropped from the subquery's
        // correlation, and the plan failed with "Invalid plan", missing statistics or an empty error.
        String[] sqls = {
                // v2 is hidden by the PIVOT, so it resolves to the outer t0
                "select v1 in (select v4 from t1 union all select v1 from t0 tr2 " +
                        "pivot (sum(v2) for (v2) in (8, 9)) where v2 + v1) from t0",
                "select v1 in (select 100 union all select v4 from t1 where t1.v4 = t0.v1) from t0",
                "select v1 from t0 where v1 in (select 100 union all select v4 from t1 where t1.v4 = t0.v1)",
                "select v1 from t0 where exists (select v4 from t1 intersect select v7 from t2 where t2.v7 > t0.v2)",
                "select v1 from t0 where v1 not in (select v4 from t1 except select v7 from t2 where t2.v8 = t0.v3)",
        };
        for (String sql : sqls) {
            Throwable exception = assertThrows(SemanticException.class, () -> getFragmentPlan(sql), sql);
            assertThat(sql, exception.getMessage(),
                    containsString("Correlated subquery with UNION, INTERSECT or EXCEPT is not supported"));
        }
        Throwable exception = assertThrows(SemanticException.class, () -> getFragmentPlan(sqls[0]));
        assertThat(exception.getMessage(), containsString(": v2 refers to the outer query"));

        // Not correlated through the set operation: still planned
        getFragmentPlan("select v1 in (select v4 from t1 union all select v7 from t2) from t0");
        getFragmentPlan("select v1 from t0 where v1 in (select v4 from t1 union all select v7 from t2)");
        String plan = getFragmentPlan("select v1 from t0 union all " +
                "select v4 from t1 where exists (select 1 from t2 where t2.v7 = t1.v4)");
        assertContains(plan, "LEFT SEMI JOIN");
    }
}
