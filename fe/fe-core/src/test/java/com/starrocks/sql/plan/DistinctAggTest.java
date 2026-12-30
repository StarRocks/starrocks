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

import com.google.common.collect.Lists;
<<<<<<< HEAD
import com.starrocks.common.FeConstants;
import com.starrocks.sql.common.StarRocksPlannerException;
=======
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.common.FeConstants;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.physical.PhysicalCTEConsumeOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHashAggregateOperator;
import com.starrocks.type.ArrayType;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
>>>>>>> 0353fd3 ([BugFix] Drop the array_agg_distinct and map_agg TIME overloads the BE never implemented (#88940))
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertThrows;

public class DistinctAggTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        FeConstants.runningUnitTest = true;
    }

    @ParameterizedTest(name = "sql_{index}: {0}.")
    @MethodSource("sqlWithDistinctLimit")
    void testSqlWithDistinctLimit(String sql, String expectedPlan) throws Exception {
        String plan = getFragmentPlan(sql);
        assertContains(plan, expectedPlan);
    }

    @Test
    void testGroupByCountDistinctArrayWithSkewHint() throws Exception {
        String sql = "select count(distinct v3) from (select *, 'b' as b from tarray) t group by b";
        String plan = getFragmentPlan(sql);
        assertContains(plan, " 5:AGGREGATE (update serialize)\n" +
                "  |  STREAMING\n" +
                "  |  output: count(3: v3)\n" +
                "  |  group by: 5: b\n" +
                "  |  \n" +
                "  4:AGGREGATE (merge serialize)\n" +
                "  |  group by: 3: v3, 5: b\n" +
                "  |  \n" +
                "  3:EXCHANGE");
    }

    @Test
    void testCountDistinctPrimaryKeyWithOtherAggregation() throws Exception {
        String sql = "select v1, count(1), count(distinct pk) from tprimary group by v1 order by v1 desc";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "output: count(1), count(1: pk)");
    }

    @Test
    void testCountDistinctPrimaryKeyWithoutOtherAggregation() throws Exception {
        String plan = getFragmentPlan("select v1, count(distinct pk) from tprimary group by v1");
        assertContains(plan, "count(1: pk)");
    }

    @Test
    void testDistinctConstant() throws Exception {
        String sql = "select b1, count(distinct [skew] a1) as cnt from (select split('a,b,c', ',') as a1, 'aaa' as b1) " +
                "t1 group by b1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "2:AGGREGATE (update finalize)\n" +
                "  |  output: any_value(CAST(split('a,b,c', ',') IS NOT NULL AS BIGINT))");
    }

    @Test
    void testGroupByCountDistinctRewriteKeepsDecimalType() throws Exception {
        // The distinct column is the distribution key, so GroupByCountDistinctRewriteRule turns
        // multi_distinct_sum into sum. The sum must keep the analyzed decimal type instead of the
        // builtin's wildcard DECIMAL128(-1, -1).
        starRocksAssert.withTable("CREATE TABLE t_distinct_decimal (\n" +
                "  k int NULL,\n" +
                "  d decimal(38, 10) NULL\n" +
                ") DUPLICATE KEY(k)\n" +
                "DISTRIBUTED BY HASH(d) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        try {
            String sql = "select k, multi_distinct_sum(d) from t_distinct_decimal group by k";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "output: sum(2: d)");
            String thrift = getThriftPlan(sql);
            assertContains(thrift, "fn:TFunction(name:TFunctionName(function_name:sum)");
            assertContains(thrift, "scalar_type:TScalarType(type:DECIMAL128, precision:38, scale:10)");
            assertNotContains(thrift, "precision:-1");
        } finally {
            starRocksAssert.dropTable("t_distinct_decimal");
        }
    }

    @Test
    void testDistinctConstants() throws Exception {
        String sql = "select count(distinct 1, 2, 3, 4), sum(distinct 1), avg(distinct 1), " +
                "group_concat(distinct 1, 2 order by 1), array_agg(distinct 1 order by 1) from t0 group by v2;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "1:AGGREGATE (update serialize)\n" +
                "  |  STREAMING\n" +
                // A count distinct of constants only is rewritten to one argument: multi_distinct_count reads
                // only its first one (RB-1124).
                "  |  output: multi_distinct_count(if(((1 IS NULL) OR (2 IS NULL)) OR ((3 IS NULL) OR (4 IS NULL)), " +
                "NULL, 1)), multi_distinct_sum(1), avg(1), " +
                "group_concat(DISTINCT '1', '2', ','), array_agg_distinct(1)");
        sql = "select count(distinct 1, 2, 3, 4) from t0 group by v2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "3:AGGREGATE (merge finalize)\n" +
                "  |  output: multi_distinct_count(4: count)");

        sql = "select count(distinct v3, 1) from t0 group by v2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "4:AGGREGATE (update finalize)\n" +
                "  |  output: count(if(3: v3 IS NULL, NULL, 1))");

        sql = "select array_agg(distinct 1.33) from t0";
        plan = getFragmentPlan(sql);
        assertContains(plan, "2:AGGREGATE (update serialize)\n" +
                "  |  output: array_agg(DISTINCT 1.33)");

        sql = "select group_concat(distinct 1.33) from t0";
        plan = getFragmentPlan(sql);
        assertContains(plan, "2:AGGREGATE (update serialize)\n" +
                "  |  output: group_concat(DISTINCT '1.33', ',')");

        sql = "select  distinct 111 as id, 111 as id from t0 order by id + 1";
        plan = getFragmentPlan(sql);
        assertContains(plan, "4:Project\n" +
                "  |  <slot 5> : 5: expr\n" +
                "  |  \n" +
                "  3:SORT\n" +
                "  |  order by: <slot 6> 6: expr ASC\n" +
                "  |  offset: 0");
    }

    @Test
    void testDistinctArrayAggOnConstantSubqueryColumns() throws Exception {
        String sql = "select array_agg(distinct aaa), array_agg(distinct bbb) as equip_type " +
                "from (select 'xxxx' as aaa, 'xxx' as bbb) t";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "output: array_agg(DISTINCT 'xxxx'), array_agg(DISTINCT 'xxx')");
        assertNotContains(plan, "array_agg_distinct");
    }

    @Test
    void testNoTimeOverloadOfArrayAggDistinctOrMapAgg() throws Exception {
        // The BE implements neither array_agg_distinct nor map_agg for TIME, so the FE must not register either.
        for (Function fn : GlobalStateMgr.getCurrentState().getBuiltinFunctions()) {
            String name = fn.functionName();
            if (FunctionSet.ARRAY_AGG_DISTINCT.equals(name) || FunctionSet.MAP_AGG.equals(name)) {
                assertFalse(fn.getArgs()[0].isTime(), fn.toString());
            }
        }
        // A TIME array_agg_distinct reused through a CTE stays the native distinct array_agg of ARRAY<TIME>.
        String sub = "select array_agg_distinct(sec_to_time(v1)) from t0";
        String plan = getVerboseExplain("select c1 from (" + sub + ") s(c1) where c1 is null union all " +
                "select c1 from (" + sub + ") s(c1) where not (c1 is null)");
        assertContains(plan, "args: TIME; result: ARRAY<TIME>");
        assertFalse(plan.contains("array_agg_distinct"), plan);
    }

    @Test
    void testArrayAggDistinctOnTypeWithoutArrayAggDistinctOverload() throws Exception {
        // array_agg_distinct has no VARIANT or VARBINARY overload. The non-strict lookup used to return the DECIMALV2
        // overload without casting the argument, and the BE then read the column as DECIMALV2 and crashed.
        String[] sqls = {
                "select array_agg(distinct cast(t1a as variant)) from test_all_type",
                "select array_agg(distinct cast(t1a as variant)) from test_all_type group by t1b",
                "select count(distinct t1b), array_agg(distinct cast(t1a as variant)) from test_all_type",
                "select array_agg(distinct cast(t1a as variant)), array_agg(distinct t1b) from test_all_type group by t1c",
                "select array_agg(distinct to_binary(t1a)) from test_all_type",
                "select count(distinct t1b), array_agg(distinct to_binary(t1a)) from test_all_type",
        };
        try {
            // 0: auto, 1: one phase (PlanFragmentBuilder), 2: two phase (SplitTwoPhaseAggRule)
            for (int stage : new int[] {0, 1, 2}) {
                connectContext.getSessionVariable().setNewPlanerAggStage(stage);
                for (String sql : sqls) {
                    try {
                        String plan = getVerboseExplain(sql);
                        assertNotContains(plan, "args: DECIMALV2");
                    } catch (StarRocksPlannerException e) {
                        assertContains(e.getMessage(), "array_agg(distinct) does not support type");
                    }
                }
            }

            for (int stage : new int[] {1, 2}) {
                connectContext.getSessionVariable().setNewPlanerAggStage(stage);
                StarRocksPlannerException e = assertThrows(StarRocksPlannerException.class,
                        () -> getVerboseExplain("select array_agg(distinct cast(t1a as variant)) from test_all_type"));
                assertContains(e.getMessage(), "array_agg(distinct) does not support type VARIANT");
                e = assertThrows(StarRocksPlannerException.class,
                        () -> getVerboseExplain("select array_agg(distinct to_binary(t1a)) from test_all_type"));
                assertContains(e.getMessage(), "array_agg(distinct) does not support type VARBINARY");
            }

            // a constant complex argument has no column to split by, so it gets the same error in every stage
            // instead of "no executable plan"; a complex type column still plans through the multi-stage split
            for (int stage : new int[] {0, 1, 2, 3, 4}) {
                connectContext.getSessionVariable().setNewPlanerAggStage(stage);
                StarRocksPlannerException e = assertThrows(StarRocksPlannerException.class,
                        () -> getVerboseExplain("select array_agg(distinct map(2, 3)) from t0"));
                assertContains(e.getMessage(), "array_agg(distinct) does not support type MAP");
            }
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
            getVerboseExplain("select array_agg(distinct v3) from tarray");
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    void testMultiColumnCountDistinctKeepsDecimalPrecision() throws Exception {
        // The if() wrapping the distinct columns must carry the precision/scale of its branches,
        // otherwise the BE receives an expression typed DECIMAL(-1,-1) and cannot build a result
        // column for it.
        String sql = "select count(distinct t1a, id_decimal) from test_all_type group by t1b";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "result: DECIMAL64(10,2)");
        assertNotContains(plan, "result: DECIMAL64;");

        sql = "select count(distinct t1a, id_decimal) from test_all_type";
        plan = getVerboseExplain(sql);
        assertContains(plan, "result: DECIMAL64(10,2)");
        assertNotContains(plan, "result: DECIMAL64;");
    }

    private static Stream<Arguments> sqlWithDistinctLimit() {
        List<Arguments> argumentsList = Lists.newArrayList();
        argumentsList.add(Arguments.of("select count(distinct v1, v2) from (select * from t0 limit 2) t",
                "4:AGGREGATE (merge finalize)\n" +
                        "  |  output: count(4: count)\n" +
                        "  |  group by:"));
        argumentsList.add(Arguments.of("select group_concat(distinct v1, v2) from (select * from t0 limit 2) t",
                "4:AGGREGATE (merge finalize)\n" +
                        "  |  output: group_concat(4: group_concat, ',')\n" +
                        "  |  group by: "));
        argumentsList.add(Arguments.of("select count(distinct v1, v2) from (select * from t0 limit 2) t group by 1 + 1",
                "  4:AGGREGATE (update finalize)\n" +
                        "  |  output: count(if(1: v1 IS NULL, NULL, 2: v2))\n" +
                        "  |  group by: 4: expr"));
        argumentsList.add(Arguments.of("select group_concat(distinct v1, v2) from (select * from t0 limit 2) t group by v3",
                "3:AGGREGATE (update finalize)\n" +
                        "  |  output: group_concat(CAST(1: v1 AS VARCHAR), CAST(2: v2 AS VARCHAR), ',')\n" +
                        "  |  group by: 3: v3"));

        argumentsList.add(Arguments.of("select count(distinct v1, v2), sum(v1) + max(v2) " +
                        "from (select * from t0 limit 2) t",
                "4:AGGREGATE (merge finalize)\n" +
                        "  |  output: count(4: count), sum(5: sum), max(6: max)\n" +
                        "  |  group by: "));
        argumentsList.add(Arguments.of("select group_concat(distinct v1, v2), sum(v2) + max(v1)" +
                        " from (select * from t0 limit 2) t",
                "4:AGGREGATE (merge finalize)\n" +
                        "  |  output: group_concat(4: group_concat, ','), sum(5: sum), max(6: max)\n" +
                        "  |  group by: "));
        argumentsList.add(Arguments.of("select count(distinct v1, v2), sum(v1) - min(v2) " +
                        "from (select * from t0 limit 2) t group by 1 + 1",
                "4:AGGREGATE (update finalize)\n" +
                        "  |  output: count(if(1: v1 IS NULL, NULL, 2: v2)), sum(6: sum), min(7: min)\n" +
                        "  |  group by: 4: expr"));
        argumentsList.add(Arguments.of("select group_concat(distinct v1, v2), sum(v2) - min(v1) " +
                        "from (select * from t0 limit 2) t group by v3",
                "3:AGGREGATE (update finalize)\n" +
                        "  |  output: group_concat(CAST(1: v1 AS VARCHAR), CAST(2: v2 AS VARCHAR), ',')"));



        argumentsList.add(Arguments.of("select array_agg(distinct v1 order by 1, v3), sum(v2) from t0 " +
                        "group by rollup(v3, abs(v1 + v2))",
                "6:AGGREGATE (update finalize)\n" +
                        "  |  output: array_agg(1: v1, 1: v1, 5: expr), sum(7: sum)\n" +
                        "  |  group by: 3: v3, 4: abs, 8: GROUPING_ID"));

        argumentsList.add(Arguments.of("select array_agg_distinct(v1 order by 1, v3), sum(v2) from t0 " +
                        "group by rollup(v3, abs(v1 + v2))",
                "6:AGGREGATE (update finalize)\n" +
                        "  |  output: array_agg(1: v1, 1: v1, 5: expr), sum(7: sum)\n" +
                        "  |  group by: 3: v3, 4: abs, 8: GROUPING_ID"));

        argumentsList.add(Arguments.of("select /*+set_var(new_planner_agg_stage = 2) */" +
                        " array_agg(distinct v1 order by 1, v3), sum(v2) from t0 " +
                        "group by rollup(v3, abs(v1 + v2))",
                "6:AGGREGATE (update finalize)\n" +
                        "  |  output: array_agg(1: v1, 1: v1, 5: expr), sum(7: sum)\n" +
                        "  |  group by: 3: v3, 4: abs, 8: GROUPING_ID"));

        argumentsList.add(Arguments.of("select /*+set_var(new_planner_agg_stage = 2) */" +
                        " array_agg_distinct(v1 order by 1, v3), sum(v2) from t0 " +
                        "group by rollup(v3, abs(v1 + v2))",
                "6:AGGREGATE (update finalize)\n" +
                        "  |  output: array_agg(1: v1, 1: v1, 5: expr), sum(7: sum)\n" +
                        "  |  group by: 3: v3, 4: abs, 8: GROUPING_ID"));

        argumentsList.add(Arguments.of("select group_concat(distinct v1 order by 1, v3), sum(v2) from t0 " +
                        "group by rollup(v3, abs(v1 + v2))",
                "6:AGGREGATE (update finalize)\n" +
                        "  |  output: group_concat(CAST(1: v1 AS VARCHAR), ',', 1: v1, 5: expr), sum(7: sum)\n" +
                        "  |  group by: 3: v3, 4: abs, 8: GROUPING_ID"));

        argumentsList.add(Arguments.of("select /*+set_var(new_planner_agg_stage = 4) */" +
                        "if(length(group_concat(distinct v1, v2 order by 2, v3)) > 10, " +
                        "max(v1), min(v1)), sum(v2) from t0 group by rollup(v3, abs(v1 + v2))",
                "8:AGGREGATE (merge finalize)\n" +
                        "  |  output: group_concat(6: group_concat, ','), max(7: max), min(8: min), sum(9: sum)\n" +
                        "  |  group by: 3: v3, 4: abs, 10: GROUPING_ID"));

        argumentsList.add(Arguments.of("select group_concat(distinct v2), array_agg(distinct v2), " +
                        "count(distinct v2), sum(v3 + v1) from t0 group by rollup(v3, v1);",
                "6:AGGREGATE (update finalize)\n" +
                        "  |  output: group_concat(CAST(2: v2 AS VARCHAR), ','), array_agg(2: v2), count(2: v2), sum(8: sum)"));
        argumentsList.add(Arguments.of("select group_concat(distinct 1), array_agg(distinct 2), sum(v3) from t0 " +
                        "group by v2, v3",
                "3:AGGREGATE (merge finalize)\n" +
                        // '1' is the aggregated value, so only the separator is carried into merge.
                        "  |  output: group_concat(4: group_concat, ','), array_agg_distinct(5: array_agg), sum(6: sum)"));

        return argumentsList.stream();
    }

    @Test
    public void testDistinctWithAgg() throws Exception {
        String sql = "select distinct v1, count(v2) from t0 group by v1;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, " 1:AGGREGATE (update finalize)\n" +
                "  |  output: count(2: v2)\n" +
                "  |  group by: 1: v1");

        sql = "select distinct v1 from t0 having abs(v1) = 1;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "1:AGGREGATE (update finalize)\n" +
                "  |  group by: 1: v1\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     TABLE: t0\n" +
                "     PREAGGREGATION: ON\n" +
                "     PREDICATES: abs(1: v1) = 1");
    }

    @Test
    void testDistinctOrderByDuplicatedConstantAlias() throws Exception {
        String sql = "select distinct v1, 'Current' as ext_period, 'Current' as int_period from t0 " +
                "order by ext_period, v1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "order by: <slot 5> 5: expr ASC, <slot 1> 1: v1 ASC");

        sql = "select distinct v1, 'Current' as ext_period, 'Current' as int_period from t0 " +
                "order by ext_period";
        plan = getFragmentPlan(sql);
        assertContains(plan, "order by: <slot 5> 5: expr ASC");

        sql = "select distinct v1, 'Current' as ext_period, 'Current' as int_period from t0 " +
                "order by int_period";
        plan = getFragmentPlan(sql);
        assertContains(plan, "order by: <slot 5> 5: expr ASC");

        sql = "select distinct v1, 'Current' as ext_period, 'Current' as int_period from t0 " +
                "order by ext_period, int_period, v1";
        plan = getFragmentPlan(sql);
        assertContains(plan, "order by: <slot 5> 5: expr ASC, <slot 1> 1: v1 ASC");
    }


    @Test
    void testDistinctOrderByDuplicatedNumericConstants() throws Exception {
        String sql = "select distinct v1, 1 as a, 1 as b from t0 order by a, b, v1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "order by: <slot 5> 5: expr ASC, <slot 1> 1: v1 ASC");
    }

    @Test
    void testDistinctOrderByDuplicatedNonLiteralExprAliases() throws Exception {
        String sql = "select distinct v1, v1 + 1 as a, v1 + 1 as b from t0 order by a, v1";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "order by: <slot 4> 4: expr ASC, <slot 1> 1: v1 ASC");

        sql = "select distinct v1, concat('Cur', 'rent') as p1, concat('Cur', 'rent') as p2 from t0 " +
                "order by p1, v1";
        plan = getFragmentPlan(sql);
        assertContains(plan, "order by: <slot 5> 5: concat ASC, <slot 1> 1: v1 ASC");

        sql = "select distinct v1, concat('Cur', 'rent') as p1, concat('Cur', 'rent') as p2 from t0 " +
                "order by p1, v1, p2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "order by: <slot 5> 5: concat ASC, <slot 1> 1: v1 ASC");

        sql = "select distinct v1, v1 + 1 as a, v1 + 1 as b from t0 order by b, v1";
        plan = getFragmentPlan(sql);
        assertContains(plan, "order by: <slot 4> 4: expr ASC, <slot 1> 1: v1 ASC");

        sql = "select distinct v1, v1 + 1 as a, v1 + 1 as b from t0 order by v1, b";
        plan = getFragmentPlan(sql);
        assertContains(plan, "order by: <slot 1> 1: v1 ASC, <slot 4> 4: expr ASC");

        sql = "select distinct v1, v1 + 1 as a, v1 + 1 as b, v1 + 1 as c from t0 order by c, v1";
        plan = getFragmentPlan(sql);
        assertContains(plan, "order by: <slot 4> 4: expr ASC, <slot 1> 1: v1 ASC");
    }

    @Test
    void testGroupByAndOrderByConstantAliases() throws Exception {
        String sql = "select 'Current' as p1, 'Current' as p2, count(distinct v1) as cnt from t0 " +
                "group by p1, p2 order by p1, p2";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "order by: <slot 5> 5: expr ASC");
    }
}
