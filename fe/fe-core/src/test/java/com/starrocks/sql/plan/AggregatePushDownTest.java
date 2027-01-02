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
import com.starrocks.utframe.UtFrameUtils;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

public class AggregatePushDownTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        FeConstants.runningUnitTest = true;
        starRocksAssert.withDatabase("test_window_db");
        starRocksAssert.withTable("CREATE TABLE if not exists trans\n" +
                "(\n" +
                "region VARCHAR(128)  NULL,\n" +
                "order_date DATE NOT NULL,\n" +
                "income DECIMAL128(10, 2) NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`region`, `order_date`)\n" +
                "COMMENT \"OLAP\"\n" +
                "DISTRIBUTED BY HASH(`region`, `order_date`) BUCKETS 128\n" +
                "PROPERTIES(\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ")");
        starRocksAssert.withTable("CREATE TABLE IF NOT EXISTS t_json_a (\n" +
                "  c0 INT NULL,\n" +
                "  c1 BIGINT NULL,\n" +
                "  c2 DATE NULL,\n" +
                "  c3 JSON NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(c0, c1)\n" +
                "DISTRIBUTED BY HASH(c0) BUCKETS 3\n" +
                "PROPERTIES(\n" +
                "\"replication_num\" = \"1\"\n" +
                ");");
        connectContext.getSessionVariable().setNewPlanerAggStage(1);
        connectContext.getSessionVariable().setCboPushDownAggregateMode(1);
        connectContext.getSessionVariable().setEnableRewriteSumByAssociativeRule(false);
        connectContext.getSessionVariable().setEnableEliminateAgg(false);
    }

    @Test
    public void testConstantKeyUnionBranchKeepsOnlyNonEmptyInput() throws Exception {
        // A group-by key can be erased without ever crossing a join: a UNION branch projecting a constant
        // (`select 1 as k ... group by k`) leaves the pushed aggregate with no grouping key, so it lands as a
        // scalar aggregate in every branch, which emits a row for an empty branch. It is pushed, but keeps its
        // row only for a non-empty branch, as the GROUP BY on the constant would.
        String constKeyUnion = getFragmentPlan(
                "select k, count(*) from (select 1 as k from t0 union all select 1 from t1) u group by k");
        Assertions.assertEquals(3, StringUtils.countMatches(constKeyUnion, ":AGGREGATE "), constKeyUnion);
        Assertions.assertEquals(2, StringUtils.countMatches(constKeyUnion, "having: "), constKeyUnion);

        String constKeySumUnion = getFragmentPlan(
                "select k, sum(v) from (select 1 as k, t0.v2 as v from t0, t1 union all select 2, v5 from t1) u " +
                        "group by k");
        Assertions.assertEquals(3, StringUtils.countMatches(constKeySumUnion, ":AGGREGATE "), constKeySumUnion);
        Assertions.assertEquals(2, StringUtils.countMatches(constKeySumUnion, "having: "), constKeySumUnion);

        // Sanity: a UNION whose key is a real column still pushes a count into both branches.
        String colKeyUnion = getFragmentPlan(
                "select k, count(*) from (select v1 as k from t0 union all select v4 from t1) u group by k");
        Assertions.assertEquals(3, StringUtils.countMatches(colKeyUnion, ":AGGREGATE "), colKeyUnion);
    }

    @Test
    public void testAggregatePushedBelowKeylessJoinKeepsOnlyNonEmptyInput() throws Exception {
        // An aggregate pushed with no grouping key is a scalar aggregate, which emits one row even when its
        // side is empty (count 0, sum / min / max NULL). Through a keyless join (CROSS JOIN, or an INNER JOIN
        // whose condition contributes no columns of that side) the row pairs with every row of the other
        // side, so `select t1.v4, max(t0.v2) from t0, t1 where <false on t0> group by t1.v4` returned one
        // (v4, NULL) group per t1.v4 instead of no rows (RB-1395). The aggregate is still pushed, but counts
        // its input rows and keeps its row only when the count is positive.
        for (String sql : List.of("select t1.v4, count(*) from t0, t1 group by t1.v4",
                "select t1.v4, max(t0.v2), sum(t0.v3) from t0, t1 group by t1.v4",
                "select t1.v4, min(t0.v2) from t0 inner join t1 on 1 = 1 group by t1.v4",
                "select t1.v4, count(*) from t0 inner join t1 on 1 = 1 group by t1.v4",
                "select t1.v4, max(t0.v2) from t0 join t1 on t0.v1 = 4 where t0.v3 < 0 group by t1.v4")) {
            String plan = getFragmentPlan(sql);
            Assertions.assertTrue(StringUtils.countMatches(plan, ":AGGREGATE ") >= 2, sql + "\n" + plan);
            Assertions.assertTrue(plan.matches("(?s).*\\|  having: \\d+: count > 0\n.*"), sql + "\n" + plan);
            // a count(*) of the query is the row count; otherwise one is added
            Assertions.assertEquals(sql.contains("count(*)") ? 0 : 1, StringUtils.countMatches(plan, "count(1)"),
                    sql + "\n" + plan);
        }

        // A constant key groups nothing on the pushed side either; the rewriter drops it and builds the same
        // row-count-guarded aggregate.
        for (String sql : List.of("select 1 + 1, count(*) from t0, t1 group by 1 + 1",
                "select 1 + 1, max(t0.v2) from t0, t1 group by 1 + 1")) {
            String plan = getFragmentPlan(sql);
            Assertions.assertEquals(2, StringUtils.countMatches(plan, ":AGGREGATE "), sql + "\n" + plan);
            Assertions.assertTrue(plan.matches("(?s).*\\|  having: \\d+: count > 0\n.*"), sql + "\n" + plan);
        }

        // Over a real equi-join the on-predicate column supplies the grouping key, and no row count is needed.
        String constGroupByEquiPlan =
                getFragmentPlan("select 1 + 1, count(*) from t0 join t1 on t0.v1 = t1.v4 group by 1 + 1");
        Assertions.assertEquals(2, StringUtils.countMatches(constGroupByEquiPlan, ":AGGREGATE "), constGroupByEquiPlan);
        assertNotContains(constGroupByEquiPlan, "having:");

        // A group-by expression spanning both sides of a keyless join is not ungrouped: the rewriter flattens
        // `t0.v1 + t1.v4` into its component columns before reaching the join, so child 0 keeps `v1` as its
        // grouping key and needs no row count.
        String derivedGroupByPlan =
                getFragmentPlan("select t0.v1 + t1.v4, count(*) from t0, t1 group by t0.v1 + t1.v4");
        Assertions.assertEquals(2, StringUtils.countMatches(derivedGroupByPlan, ":AGGREGATE "), derivedGroupByPlan);
        assertContains(derivedGroupByPlan, "output: count(*)\n  |  group by: 1: v1");
        assertNotContains(derivedGroupByPlan, "having:");

        // A grouped push down needs no row count either.
        String realJoinPlan =
                getFragmentPlan("select t1.v4, max(t0.v2) from t0 join t1 on t0.v1 = t1.v4 group by t1.v4");
        Assertions.assertEquals(2, StringUtils.countMatches(realJoinPlan, ":AGGREGATE "), realJoinPlan);
        assertNotContains(realJoinPlan, "having:");
    }

    @Test
    public void testCountPushedBelowSemiAntiJoin() throws Exception {
        // A semi/anti join only filters its preserved side: it neither duplicates those rows nor pads them
        // with NULLs, and it decides row by row on the on-predicate columns, which the pushed group-by set
        // always contains. sum(partial_count) over the surviving groups is therefore the true count.
        //
        // Rejecting these would not merely forgo a count push down. A count that cannot land on a side
        // aborts the whole push down for that side, so it would also cancel the sum/min/max push downs that
        // already worked below semi joins -- which is what regressed TPC-DS Q14 (its `ss_item_sk IN (...)`
        // becomes a LEFT SEMI JOIN).
        String semiPlan = getFragmentPlan(
                "select t0.v1, count(*) from t0 where t0.v1 in (select t1.v4 from t1) group by t0.v1");
        Assertions.assertEquals(2, StringUtils.countMatches(semiPlan, ":AGGREGATE "), semiPlan);

        String antiPlan = getFragmentPlan(
                "select t0.v1, count(*) from t0 where t0.v1 not in (select t1.v4 from t1) group by t0.v1");
        Assertions.assertEquals(2, StringUtils.countMatches(antiPlan, ":AGGREGATE "), antiPlan);

        String mixedPlan = getFragmentPlan(
                "select t0.v1, sum(t0.v2), count(*) from t0 where t0.v1 in (select t1.v4 from t1) group by t0.v1");
        Assertions.assertEquals(2, StringUtils.countMatches(mixedPlan, ":AGGREGATE "), mixedPlan);
    }

    @Test
    public void testCountNotLeftAboveJoinWhenOtherAggPushed() throws Exception {
        // Pushing ANY aggregation to a join child collapses that child to one row per group key.
        // count(*) is the only whitelisted function sensitive to that collapse, so if count() is
        // stripped from a side (because it may only land on one side of the join) the remaining
        // aggregations must not be pushed either -- otherwise the count() left above the join
        // counts the collapsed rows instead of the real join rows.
        //
        // t0 = {(1,10),(1,20)}, t1 = {(1),(1),(1)} joins to 6 rows: sum = 90, count = 6.
        // Collapsing t0 to a single (v1=1, sum=30) row would yield count = 3.
        String plan = getFragmentPlan(
                "select t0.v1, sum(t0.v2), count(*) from t0 join t1 on t0.v1 = t1.v4 group by t0.v1");
        Assertions.assertEquals(1, StringUtils.countMatches(plan, ":AGGREGATE "), plan);

        String leftJoinPlan = getFragmentPlan(
                "select t0.v1, sum(t1.v5), count(*) from t0 left join t1 on t0.v1 = t1.v4 group by t0.v1");
        Assertions.assertEquals(1, StringUtils.countMatches(leftJoinPlan, ":AGGREGATE "), leftJoinPlan);

        // Sanity: sum() alone is insensitive to the collapse, so it is still pushed below the join.
        String sumOnlyPlan = getFragmentPlan(
                "select t0.v1, sum(t0.v2) from t0 join t1 on t0.v1 = t1.v4 group by t0.v1");
        Assertions.assertEquals(2, StringUtils.countMatches(sumOnlyPlan, ":AGGREGATE "), sumOnlyPlan);
    }

    @Test
    public void testPushDownDisableOnBroadcastJoin() {
        connectContext.getSessionVariable().setCboPushDownAggregateOnBroadcastJoin(false);
        try {
            runFileUnitTest("optimized-plan/agg-pushdown-disable_on_broadcast_join");
        } finally {
            connectContext.getSessionVariable().setCboPushDownAggregateOnBroadcastJoin(true);
        }
    }

    @Test
    public void testPushDownEnableOnBroadcastJoin() {
        runFileUnitTest("optimized-plan/agg-pushdown-enable_on_broadcast_join");
    }

    @Test
    public void testPushDownPreAggDisableOnBroadcastJoin() {
        connectContext.getSessionVariable().setCboPushDownAggregateOnBroadcastJoin(false);
        connectContext.getSessionVariable().setCboPushDownAggregate("local");
        try {
            runFileUnitTest("optimized-plan/preagg-pushdown-disable_on_broadcast_join");
        } finally {
            connectContext.getSessionVariable().setCboPushDownAggregate("global");
            connectContext.getSessionVariable().setCboPushDownAggregateOnBroadcastJoin(true);
        }
    }

    @Test
    public void testPushDownPreAggEnableOnBroadcastJoin() {
        connectContext.getSessionVariable().setCboPushDownAggregate("local");
        try {
            runFileUnitTest("optimized-plan/preagg-pushdown-enable_on_broadcast_join");
        } finally {
            connectContext.getSessionVariable().setCboPushDownAggregate("global");
        }
    }

    @Test
    public void testPushDownDistinctAggBelowWindow()
            throws Exception {
        String q1 = "SELECT DISTINCT \n" +
                "  COALESCE(region, 'Other') AS region, \n" +
                "  order_date, \n" +
                "  SUM(income) OVER ( PARTITION BY  COALESCE(region, 'Other'), " +
                "   order_date) AS gp_income,  \n" +
                "  SUM(income) OVER ( PARTITION BY  COALESCE(region, 'Other'), " +
                "   MONTH(order_date) ORDER BY order_date) AS gp_income_MTD,\n" +
                "  SUM(income) OVER ( PARTITION BY  COALESCE(region, 'Other'), " +
                "   YEAR (order_date), QUARTER(order_date) ORDER BY order_date) AS gp_income_QTD,\n" +
                "  SUM(income) OVER ( PARTITION BY  COALESCE(region, 'Other'), " +
                "   YEAR (order_date) ORDER BY order_date) AS gp_income_YTD  \n" +
                "FROM  trans\n" +
                "where month(order_date)=1\n" +
                "order by region, order_date";
        String plan = UtFrameUtils.getVerboseFragmentPlan(connectContext, q1);
        Assertions.assertTrue(plan.contains("  1:AGGREGATE (update finalize)\n" +
                "  |  aggregate: sum[([3: income, DECIMAL128(10,2), false]); args: DECIMAL128; " +
                "result: DECIMAL128(38,2); args nullable: false; result nullable: true]\n" +
                "  |  group by: [1: region, VARCHAR, true], [2: order_date, DATE, false]\n"), plan);

        Assertions.assertTrue(plan.contains("  0:OlapScanNode\n" +
                "     table: trans, rollup: trans\n" +
                "     preAggregation: on\n" +
                "     Predicates: month[([2: order_date, DATE, false]); args: DATE; result: TINYINT; " +
                "args nullable: false; result nullable: false] = 1\n" +
                ""));
    }

    @Test
    public void testNotPushdownWithJsonType() throws Exception {
        String sql = "select /*+ SET_VAR(cbo_push_down_aggregate_mode=1) */ distinct " +
                "cast(json_query(a.c3, '$.\"14\"') as varchar) as v0 " +
                "from t_json_a a " +
                "where a.c0 = 1 and a.c1 in (" +
                "  select distinct v1 from t0 where v1 in (4)" +
                ")";
        String plan = UtFrameUtils.getVerboseFragmentPlan(connectContext, sql);
        assertContains(plan, "|----4:EXCHANGE\n" +
                "  |       distribution type: BROADCAST\n" +
                "  |       cardinality: 1\n" +
                "  |    \n" +
                "  1:Project\n" +
                "  |  output columns:\n" +
                "  |  2 <-> [2: c1, BIGINT, true]\n" +
                "  |  10 <-> json_query[([4: c3, JSON, true], '$.\"14\"'); args: JSON,VARCHAR; result: JSON; args nullable: " +
                "true; result nullable: true]\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     table: t_json_a, rollup: t_json_a");
    }

    @Test
    public void testPushDownDistinctAggBelowWindow_1() throws Exception {
        // unsupported window func ref cols from partition by cols
        String sql = "select distinct t1d from (select *, sum(t1e) over (partition by t1d) as cnt from test_all_type ) " +
                "t where cnt > 1 limit 10;";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "5:SELECT\n" +
                "  |  predicates: 11: sum(5: t1e) > 1.0\n" +
                "  |  \n" +
                "  4:ANALYTIC\n" +
                "  |  functions: [, sum(12: sum), ]\n" +
                "  |  partition by: 4: t1d\n" +
                "  |  \n" +
                "  3:SORT\n" +
                "  |  order by: <slot 4> 4: t1d ASC\n" +
                "  |  analytic partition by: 4: t1d\n" +
                "  |  offset: 0\n" +
                "  |  \n" +
                "  2:AGGREGATE (update finalize)\n" +
                "  |  output: sum(5: t1e)\n" +
                "  |  group by: 4: t1d\n" +
                "  |  \n" +
                "  1:EXCHANGE");
    }

    @Test
    public void testPushDownDistinctAggBelowWindow_2() throws Exception {
        // unsupported window func ref cols from partition by cols
        String sql = "select distinct t1d from (select *, sum(t1d) over (partition by t1d, t1e) as cnt from " +
                "test_all_type ) t where cnt > 1 limit 10;";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "4:ANALYTIC\n" +
                "  |  functions: [, sum(12: sum), ]\n" +
                "  |  partition by: 4: t1d, 5: t1e\n" +
                "  |  \n" +
                "  3:SORT\n" +
                "  |  order by: <slot 4> 4: t1d ASC, <slot 5> 5: t1e ASC\n" +
                "  |  analytic partition by: 4: t1d, 5: t1e\n" +
                "  |  offset: 0\n" +
                "  |  \n" +
                "  2:AGGREGATE (update finalize)\n" +
                "  |  output: sum(4: t1d)\n" +
                "  |  group by: 4: t1d, 5: t1e\n" +
                "  |  \n" +
                "  1:EXCHANGE");
    }

    @Test
    public void testPushDownDistinctAggBelowWindow_3() throws Exception {
        // unsupported window func ref cols from partition by cols
        String sql = "select distinct t1c from (select *, sum(t1d) over (partition by t1e order by t1d) as cnt from " +
                "test_all_type ) t where cnt > 1 limit 10;";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "2:AGGREGATE (update finalize)\n" +
                "  |  output: sum(4: t1d)\n" +
                "  |  group by: 3: t1c, 4: t1d, 5: t1e\n" +
                "  |  \n" +
                "  1:EXCHANGE");
    }

    @Test
    public void testNotPushDownDistinctAggBelowWindow_1() throws Exception {
        // unsupported count function
        String sql = "select distinct t1d from (select *, count(1) over (partition by t1d) as cnt from test_all_type ) " +
                "t where cnt > 1 limit 10;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "4:SELECT\n" +
                "  |  predicates: 11: count(1) > 1\n" +
                "  |  \n" +
                "  3:ANALYTIC\n" +
                "  |  functions: [, count(1), ]\n" +
                "  |  partition by: 4: t1d\n" +
                "  |  \n" +
                "  2:SORT\n" +
                "  |  order by: <slot 4> 4: t1d ASC\n" +
                "  |  analytic partition by: 4: t1d\n" +
                "  |  offset: 0\n" +
                "  |  \n" +
                "  1:EXCHANGE");
    }

    @Test
    public void testPruneColsAfterPushdownAgg_1() throws Exception {
        String sql = "select L_PARTKEY from lineitem_partition where L_SHIPDATE >= '1992-01-01' and L_SHIPDATE < '1993-01-01'";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "1:Project\n" +
                "  |  <slot 2> : 2: L_PARTKEY\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     TABLE: lineitem_partition\n" +
                "     PREAGGREGATION: ON\n" +
                "     partitions=1/7");
    }

    @Test
    public void testPruneColsAfterPushdownAgg_2() throws Exception {
        String sql = "select max(L_ORDERKEY), sum(2), L_PARTKEY from lineitem_partition " +
                "join t0 on L_PARTKEY = v1 " +
                "where L_SHIPDATE >= '1992-01-01' and L_SHIPDATE < '1993-01-01' group by L_PARTKEY";
        String plan = getFragmentPlan(sql);
        assertCContains(plan, "1:Project\n" +
                "  |  <slot 1> : 1: L_ORDERKEY\n" +
                "  |  <slot 2> : 2: L_PARTKEY\n" +
                "  |  <slot 26> : 2\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     TABLE: lineitem_partition\n" +
                "     PREAGGREGATION: ON\n" +
                "     partitions=1/7",
                "7:HASH JOIN\n" +
                        "  |  join op: INNER JOIN (BROADCAST)\n" +
                        "  |  colocate: false, reason: \n" +
                        "  |  equal join conjunct: 23: cast = 18: v1\n" +
                        "  |  \n" +
                        "  |----6:EXCHANGE\n" +
                        "  |    \n" +
                        "  4:Project\n" +
                        "  |  <slot 2> : 2: L_PARTKEY\n" +
                        "  |  <slot 23> : CAST(2: L_PARTKEY AS BIGINT)\n" +
                        "  |  <slot 24> : 24: max\n" +
                        "  |  <slot 25> : 25: sum\n" +
                        "  |  \n" +
                        "  3:AGGREGATE (update finalize)\n" +
                        "  |  output: sum(26: expr), max(1: L_ORDERKEY)\n" +
                        "  |  group by: 2: L_PARTKEY\n" +
                        "  |  \n" +
                        "  2:EXCHANGE");
    }

    @Test
    public void testPruneDistinctWindow() throws Exception {
        String sql = "select distinct t1c, t1d, t1g, amount " +
                " from (" +
                " select  t1b, t1c, t1d, t1g, id_date, \n" +
                "     sum(id_decimal)over(partition by t1c) as amount\n" +
                "from test_all_type_not_null) tt";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  5:ANALYTIC\n" +
                "  |  functions: [, sum[([12: sum, DECIMAL128(38,2), true]);" +
                " args: DECIMAL128; result: DECIMAL128(38,2); args nullable: true; result nullable: true], ]");
        assertContains(plan, "2:AGGREGATE (update finalize)");
    }

    @Test
    public void testPushDownWithNestedCaseWhenIfs() throws Exception {
        String sql = """
                WITH cte1 AS (
                  SELECT
                    t.t1d AS fk,
                    t.t1a AS cat,
                    CASE WHEN t.t1b = 1 THEN t.t1e ELSE t.t1f END AS cval
                  FROM test_all_type t
                ),
                cte2 AS (
                  SELECT a.cval, a.fk, a.cat
                  FROM cte1 a
                  LEFT JOIN t1 ON a.fk = t1.v4
                ),
                cte3 AS (
                  SELECT CASE WHEN c.cat THEN c.cval ELSE NULL END gval, c.fk
                  FROM cte2 c
                )
                SELECT SUM(gval)
                FROM cte3
                GROUP BY fk;
                """;
        String plan = getVerboseExplain(sql);
        assertContains(plan, "  2:AGGREGATE (update finalize)\n" +
                "  |  aggregate: sum[([21: cast, DOUBLE, true]); args: DOUBLE; result: DOUBLE; args nullable: true; result" +
                " nullable: true], sum[([6: t1f, DOUBLE, true]); args: DOUBLE; result: DOUBLE; args nullable: true; result" +
                " nullable: true]\n" +
                "  |  group by: [1: t1a, VARCHAR, true], [2: t1b, SMALLINT, true], [4: t1d, BIGINT, true]\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  1:Project\n" +
                "  |  output columns:\n" +
                "  |  1 <-> [1: t1a, VARCHAR, true]\n" +
                "  |  2 <-> [2: t1b, SMALLINT, true]\n" +
                "  |  4 <-> [4: t1d, BIGINT, true]\n" +
                "  |  6 <-> [6: t1f, DOUBLE, true]\n" +
                "  |  21 <-> cast([5: t1e, FLOAT, true] as DOUBLE)\n" +
                "  |  cardinality: 1\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     table: test_all_type, rollup: test_all_type\n" +
                "     preAggregation: on\n" +
                "     partitionsRatio=1/1, tabletsRatio=3/3\n" +
                "     tabletList=10140,10142,10144\n" +
                "     actualRows=0, avgRowSize=6.0\n" +
                "     cardinality: 1");

    }

    @Test
    public void testRewriterSharedMutationWithCaseWhen() throws Exception {
        // Bug: PushDownAggregateRewriter.rewriteProject() mutates shared CaseWhenOperator
        // in-place via setThenClause(). When two aggregations (SUM + MIN) reference the same
        // CASE WHEN column, the first aggregation's processing corrupts the CaseWhenOperator,
        // causing the second aggregation to see pushed-down column refs instead of original columns.
        String sql = "SELECT SUM(sub.cval), MIN(sub.cval), sub.fk " +
                "FROM ( " +
                "    SELECT t1d AS fk, " +
                "           CASE WHEN t1b = 1 THEN t1e ELSE NULL END AS cval " +
                "    FROM test_all_type " +
                ") sub " +
                "JOIN t0 ON sub.fk = t0.v1 " +
                "GROUP BY sub.fk";
        String plan = getVerboseExplain(sql);

        assertContains(plan, "sum");
        assertContains(plan, "min");
    }

    @Test
    public void testRewriterSharedMutationWithIf() throws Exception {
        // Bug: PushDownAggregateRewriter.rewriteProject() mutates shared CallOperator (IF)
        // in-place via setChild(). Same root cause as the CaseWhen bug but on the IF path.
        String sql = "SELECT SUM(sub.cval), MIN(sub.cval), sub.fk " +
                "FROM ( " +
                "    SELECT t1d AS fk, " +
                "           IF(t1b = 1, t1e, NULL) AS cval " +
                "    FROM test_all_type " +
                ") sub " +
                "JOIN t0 ON sub.fk = t0.v1 " +
                "GROUP BY sub.fk";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "sum");
        assertContains(plan, "min");
    }

    private static void assertAggregateCount(int expected, String sql) throws Exception {
        String plan = starRocksAssert.query(sql).explainQuery();
        Assertions.assertEquals(expected, StringUtils.countMatches(plan, ":AGGREGATE "), sql + "\n" + plan);
    }

    @Test
    public void testNullSupplyingSideKeepsAggregateNotNullOnNullRow() throws Exception {
        // An unmatched row of the outer join carries NULL in v5 and v6, and these arguments are not NULL on it (or not
        // known to be). A partial aggregate below the join would only be padded with NULL there.
        for (String agg : List.of("max(coalesce(b.v5, 0))", "sum(ifnull(b.v5, 1))", "max(b.v5 is null)",
                "max(b.v5 is not null)", "max(b.v5 <=> 1)", "max(b.v5 > 1 or b.v6 is null)", "sum(b.v5), sum(1)",
                "max(b.v5), max(coalesce(b.v5, 0))", "sum(coalesce(b.v5, 0) + 1)", "min(concat_ws(',', b.v5, 'a'))",
                "max(case when b.v6 = 1 then coalesce(b.v5, 0) end)", "max(if(b.v6 = 1, ifnull(b.v5, 0), b.v5))",
                "sum(nullif(1, b.v5))")) {
            assertAggregateCount(1, "select a.v1, " + agg + " from t0 a left join t1 b on a.v1 = b.v4 group by a.v1");
            assertAggregateCount(1, "select a.v1, " + agg + " from t1 b right join t0 a on a.v1 = b.v4 group by a.v1");
            assertAggregateCount(1, "select a.v1, " + agg + " from t0 a full join t1 b on a.v1 = b.v4 group by a.v1");
        }
    }

    @Test
    public void testNullSupplyingSideKeepsAggregateOfNullLookup() throws Exception {
        // a NULL is looked up in an array and not found, which is 0; the subfield push down is off as it moves the
        // expression below the join on its own
        connectContext.getSessionVariable().setCboPruneSubfield(false);
        try {
            for (String agg : List.of("max(array_position([10, 20], b.v5))", "max(array_contains([10, 20], b.v5))")) {
                assertAggregateCount(1, "select a.v1, " + agg + " from t0 a left join t1 b on a.v1 = b.v4 group by a.v1");
            }
        } finally {
            connectContext.getSessionVariable().setCboPruneSubfield(true);
        }
    }

    @Test
    public void testNullSupplyingSideKeepsAggregateOfNullTolerantFunction() throws Exception {
        // the subfield push down is off as it moves the expression below the join on its own
        connectContext.getSessionVariable().setCboPruneSubfield(false);
        try {
            for (String agg : List.of("max(array_length(array_repeat(b.v5, 2)))",
                    "max(hll_cardinality(hll_deserialize(cast(b.v5 as string))))",
                    "max(ngram_search(cast(b.v5 as string), 'abcd', 4))",
                    "max(ngram_search_case_insensitive(cast(b.v5 as string), 'abcd', 4))",
                    "max(json_length(parse_json('{\"a\": 1}'), cast(b.v5 as string)))",
                    "max(array_length(regexp_split('a,b', ',', cast(b.v5 as int))))",
                    "max(from_binary(to_binary('ab', 'utf8'), cast(b.v5 as string)))",
                    "max(hex(to_binary('ab', cast(b.v5 as string))))")) {
                assertAggregateCount(1, "select a.v1, " + agg + " from t0 a left join t1 b on a.v1 = b.v4 group by a.v1");
            }
            // a NULL first argument gives NULL
            for (String agg : List.of("max(json_length(parse_json(cast(b.v5 as string)), '$.a'))",
                    "max(array_length(regexp_split(cast(b.v5 as string), ',')))",
                    "max(hex(to_binary(cast(b.v5 as string), 'utf8')))")) {
                assertAggregateCount(2, "select a.v1, " + agg + " from t0 a left join t1 b on a.v1 = b.v4 group by a.v1");
            }
        } finally {
            connectContext.getSessionVariable().setCboPruneSubfield(true);
        }
    }

    @Test
    public void testNullSupplyingSidePushesAggregateNullOnNullRow() throws Exception {
        for (String agg : List.of("max(b.v5)", "sum(b.v5 + 1)", "sum(b.v5 * b.v6)", "max(cast(b.v5 as string))",
                "min(abs(b.v5))", "max(b.v5 > 1)", "sum(case when b.v6 = 1 then b.v5 end)",
                "sum(if(b.v6 = 1, b.v5, null))", "max(b.v5), sum(nullif(b.v5, 0))", "max(coalesce(b.v5, b.v6))",
                "sum(b.v5 * coalesce(b.v6, 0))",
                // deeply nested: every argument must be visited only once
                "max(" + "replace(".repeat(40) + "cast(b.v5 as string)" + ", 'x', 'y')".repeat(40) + ")",
                "max(date_trunc('day', cast(b.v5 as datetime)))")) {
            assertAggregateCount(2, "select a.v1, " + agg + " from t0 a left join t1 b on a.v1 = b.v4 group by a.v1");
        }
        // computed below the join, so the unmatched rows get NULL either way
        assertAggregateCount(2, "select a.v1, max(b.c) from t0 a left join (select v4, coalesce(v5, 0) c from t1) b " +
                "on a.v1 = b.v4 group by a.v1");
        // the preserved side and an inner join never see a padded row
        assertAggregateCount(2, "select a.v1, max(coalesce(a.v2, 0)) from t0 a left join t1 b on a.v1 = b.v4 " +
                "group by a.v1");
        assertAggregateCount(2, "select a.v1, max(coalesce(b.v5, 0)) from t0 a join t1 b on a.v1 = b.v4 group by a.v1");
    }
}
