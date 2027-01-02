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
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
    void testSplitDecimalConstantLowersDistinctOnBothPhases() throws Exception {
        List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
        Utils.extractOperator(getExecPlan("select /*+set_var(new_planner_agg_stage=2) */ " +
                        "array_agg(distinct case when v1 > 0 then cast(7 as decimal(18,2)) " +
                        "else cast(7 as decimal(18,2)) end) from t0").getPhysicalPlan(), aggregates,
                op -> op instanceof PhysicalHashAggregateOperator);
        assertEquals(2, aggregates.size());
        aggregates.forEach(agg -> agg.getAggregations().values().forEach(call -> {
            assertEquals(FunctionSet.ARRAY_AGG, call.getFnName());
            assertFalse(call.isDistinct());
            assertTrue(call.getFunction().toThrift().getAggregate_fn().isIs_distinct());
        }));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testNativeDistinctVisibleInExplain(int stage) throws Exception {
        String sql = stage == 1 ? "select /*+set_var(new_planner_agg_stage=1) */ " +
                "group_concat(distinct x order by y), array_agg(distinct x order by y) " +
                "from (values (1, 2), (2, 1)) t(x, y)" :
                "select /*+set_var(new_planner_agg_stage=2) */ " +
                        "group_concat(distinct case when v1 > 0 then 'x' else 'x' end), " +
                        "array_agg(distinct case when v1 > 0 then cast(7 as decimal(18,2)) " +
                        "else cast(7 as decimal(18,2)) end) from t0";
        String plan = getFragmentPlan(sql);
        String verbose = getVerboseExplain(sql);
        assertContains(plan, "group_concat(DISTINCT");
        assertContains(verbose, "group_concat[(DISTINCT");
        assertContains(plan, "array_agg(DISTINCT");
        assertContains(verbose, "array_agg[(DISTINCT");
        List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
        Utils.extractOperator(getExecPlan(sql).getPhysicalPlan(), aggregates,
                op -> op instanceof PhysicalHashAggregateOperator);
        assertFalse(aggregates.isEmpty());
        aggregates.forEach(aggregate -> aggregate.getAggregations().values().forEach(call -> {
            // DISTINCT in EXPLAIN comes from the native flag, not a restored optimizer requirement.
            assertFalse(call.isDistinct());
        }));
    }

    @Test
    void testSingleStageDistinctColumnCountAndSumUseDedicatedFunctions() throws Exception {
        List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
        Utils.extractOperator(getExecPlan("select /*+set_var(new_planner_agg_stage=1,cbo_cte_reuse=false) */ " +
                "count(distinct v1), sum(distinct v1) from t0").getPhysicalPlan(), aggregates,
                op -> op instanceof PhysicalHashAggregateOperator);
        assertEquals(1, aggregates.size());
        assertFalse(aggregates.get(0).isSplit());
        assertEquals(2, aggregates.get(0).getAggregations().size());
        assertTrue(aggregates.get(0).getAggregations().values().stream()
                .anyMatch(call -> call.getFnName().equals(FunctionSet.MULTI_DISTINCT_COUNT)));
        assertTrue(aggregates.get(0).getAggregations().values().stream()
                .anyMatch(call -> call.getFnName().equals(FunctionSet.MULTI_DISTINCT_SUM)));
        aggregates.get(0).getAggregations().values().forEach(call -> assertFalse(call.isDistinct()));
    }

    @Test
    void testDistinctRequirementsSurviveLogicalPushdownAndSemiJoins() throws Exception {
        int previousPushdown = connectContext.getSessionVariable().getCboPushDownAggregateMode();
        int previousDedup = connectContext.getSessionVariable().getSemiJoinDeduplicateMode();
        try {
            connectContext.getSessionVariable().setCboPushDownAggregateMode(1);
            connectContext.getSessionVariable().setSemiJoinDeduplicateMode(1);
            for (String sql : new String[] {
                    "select count(distinct v2), sum(distinct v2) from t0 join t1 on v1 = v4",
                    "select count(distinct v), sum(distinct v) from " +
                            "(select v2 v from t0 union all select v5 from t1) u",
                    "select count(distinct v2) from t0 where v1 in (select v4 from t1)",
                    "select count(distinct v3) over(partition by v1), " +
                            "sum(distinct v3) over(partition by v1) from t0"
            }) {
                List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
                Utils.extractOperator(getExecPlan(sql).getPhysicalPlan(), aggregates,
                        op -> op instanceof PhysicalHashAggregateOperator);
                assertFalse(aggregates.isEmpty(), sql);
                aggregates.forEach(agg -> agg.getAggregations().values().forEach(call ->
                        assertFalse(call.isDistinct(), sql)));
            }
        } finally {
            connectContext.getSessionVariable().setCboPushDownAggregateMode(previousPushdown);
            connectContext.getSessionVariable().setSemiJoinDeduplicateMode(previousDedup);
        }
    }

    @Test
    void testCteConsumedTwiceKeepsNativeDistinctInItsProducer() throws Exception {
        String sql = "with c as (select v1 g, array_agg(distinct case when v2 > 0 then cast(7 as decimal(18,2)) " +
                "else cast(7 as decimal(18,2)) end) a from t0 group by v1) " +
                "select /*+set_var(cbo_cte_reuse=true,cbo_cte_reuse_rate=0,new_planner_agg_stage=2) */ " +
                "l.g, array_length(l.a), array_length(r.a) from c l join c r on l.g = r.g";
        var physicalPlan = getExecPlan(sql).getPhysicalPlan();
        List<PhysicalCTEConsumeOperator> consumers = new ArrayList<>();
        Utils.extractOperator(physicalPlan, consumers, op -> op instanceof PhysicalCTEConsumeOperator);
        assertEquals(2, consumers.size());
        List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
        Utils.extractOperator(physicalPlan, aggregates,
                op -> op instanceof PhysicalHashAggregateOperator);
        assertEquals(2, aggregates.size());
        aggregates.forEach(agg -> agg.getAggregations().values().forEach(call -> {
            assertEquals(FunctionSet.ARRAY_AGG, call.getFnName());
            assertFalse(call.isDistinct());
            assertTrue(((AggregateFunction) call.getFunction()).isDistinct());
        }));
    }

    @Test
    void testGroupingConsumesDistinctBeforeConstructingMerge() throws Exception {
        List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
        Utils.extractOperator(getExecPlan("select array_agg(distinct v1 order by v2) from t0").getPhysicalPlan(),
                aggregates, op -> op instanceof PhysicalHashAggregateOperator);
        assertFalse(aggregates.isEmpty());
        aggregates.forEach(agg -> agg.getAggregations().values().forEach(call -> {
            assertFalse(call.isDistinct());
            if (FunctionSet.ARRAY_AGG.equals(call.getFnName())) {
                assertTrue(call.getFunction().toThrift().getAggregate_fn().isIs_distinct());
            }
        }));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 2, 3, 4})
    void testFoldedConstantOrderingUsesNativeFunctionAndStructState(int stage) throws Exception {
        String sql = "select /*+set_var(new_planner_agg_stage=" + stage + ") */ array_agg(" +
                "distinct case when x > 0 then 7 else 7 end " +
                "order by case when x > 0 then 1 else 1 end, case when x > 0 then 2 else 2 end) " +
                "from (values (1), (2)) t(x)";
        List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
        Utils.extractOperator(getExecPlan(sql).getPhysicalPlan(), aggregates,
                op -> op instanceof PhysicalHashAggregateOperator);
        assertEquals(2, aggregates.size());
        aggregates.forEach(agg -> agg.getAggregations().values().forEach(call -> {
            AggregateFunction function = (AggregateFunction) call.getFunction();
            assertEquals(FunctionSet.ARRAY_AGG, call.getFnName());
            assertFalse(call.isDistinct());
            assertTrue(function.isDistinct());
            Type stateType = function.getIntermediateTypeOrReturnType();
            assertTrue(stateType.isStructType());
            assertEquals(3, ((StructType) stateType).getFields().size());
            assertEquals(agg.getType().isGlobal() ? function.getReturnType() : stateType, call.getType());
            // Constant ordering arguments remain available as parameters in both stages.
            assertEquals(3, call.getChildren().size());
            assertTrue(call.getChild(1).isConstant());
            assertTrue(call.getChild(2).isConstant());
            assertEquals(3, function.getArgs().length);
        }));
    }

    @Test
    void testFoldedStringOrderingKeepsAnalyzedFinalAndNativeStateTypes() throws Exception {
        List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
        Utils.extractOperator(getExecPlan("select /*+set_var(new_planner_agg_stage=2) */ " +
                        "array_agg(distinct case when x > 0 then 'a' else 'a' end " +
                        "order by case when x > 0 then 1 else 1 end) from (values (1), (2)) t(x)")
                        .getPhysicalPlan(), aggregates, op -> op instanceof PhysicalHashAggregateOperator);
        assertEquals(2, aggregates.size());
        aggregates.forEach(agg -> agg.getAggregations().forEach((column, call) -> {
            AggregateFunction function = (AggregateFunction) call.getFunction();
            assertEquals(FunctionSet.ARRAY_AGG, call.getFnName());
            assertTrue(function.isDistinct());
            Type stateType = function.getIntermediateTypeOrReturnType();
            assertTrue(stateType.isStructType());
            assertEquals(2, ((StructType) stateType).getFields().size());
            assertTrue(((ArrayType) ((StructType) stateType).getFields().get(0).getType()).getItemType().isVarchar());
            if (agg.getType().isGlobal()) {
                assertEquals(column.getType(), call.getType());
                assertTrue(((ArrayType) call.getType()).getItemType().isVarchar());
                assertEquals(stateType, call.getChild(0).getType());
            } else {
                assertEquals(stateType, call.getType());
            }
        }));
    }

    @Test
    void testSingleStageStringLoweringKeepsAnalyzedReturnMetadata() throws Exception {
        Type analyzedType = new ArrayType(TypeFactory.createVarcharType(12));
        List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
        Utils.extractOperator(getExecPlan("select /*+set_var(new_planner_agg_stage=1) */ " +
                        "array_agg(distinct cast(v1 as varchar(12))) from t0").getPhysicalPlan(), aggregates,
                op -> op instanceof PhysicalHashAggregateOperator);
        assertEquals(1, aggregates.size());
        aggregates.get(0).getAggregations().values().forEach(call -> {
            assertEquals(FunctionSet.ARRAY_AGG_DISTINCT, call.getFnName());
            assertEquals(analyzedType, call.getType());
            assertEquals(analyzedType, call.getFunction().getReturnType());
        });
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4})
    void testRemainingDistinctRequirementsInEveryStage(int stage) throws Exception {
        String hint = "/*+set_var(new_planner_agg_stage=" + stage + ") */ ";
        List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
        Utils.extractOperator(getExecPlan("select " + hint + "count(distinct 7), count(distinct 8) " +
                        "from (values (1), (2)) t(x)").getPhysicalPlan(), aggregates,
                op -> op instanceof PhysicalHashAggregateOperator);
        assertFalse(aggregates.isEmpty());
        aggregates.forEach(agg -> {
            assertEquals(2, agg.getAggregations().size());
            agg.getAggregations().values().forEach(call -> {
                assertEquals(FunctionSet.MULTI_DISTINCT_COUNT, call.getFnName());
                assertFalse(call.isDistinct());
            });
        });

        aggregates.clear();
        Utils.extractOperator(getExecPlan("select " + hint +
                        "array_agg(distinct case when v1 > 0 then cast(7 as decimal(18,2)) " +
                        "else cast(7 as decimal(18,2)) end), " +
                        "group_concat(distinct case when v1 > 0 then 'a' else 'a' end, 'b' separator '|') " +
                        "from t0").getPhysicalPlan(), aggregates,
                op -> op instanceof PhysicalHashAggregateOperator);
        assertFalse(aggregates.isEmpty());
        aggregates.forEach(agg -> agg.getAggregations().values().forEach(call -> {
            assertFalse(call.isDistinct());
            assertEquals(!FunctionSet.ARRAY_AGG_DISTINCT.equals(call.getFnName()),
                    call.getFunction().toThrift().getAggregate_fn().isIs_distinct());
            if (FunctionSet.ARRAY_AGG.equals(call.getFnName())) {
                assertEquals("DECIMAL64(18,2)", call.getFunction().getArgs()[0].toString());
                assertEquals(agg.getType().isLocal() ?
                        ((AggregateFunction) call.getFunction()).getIntermediateType() :
                        call.getFunction().getReturnType(), call.getType());
            }
        }));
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
        assertContains(plan, "output: array_agg_distinct('xxxx'), array_agg_distinct('xxx')");
        List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
        Utils.extractOperator(getExecPlan(sql).getPhysicalPlan(), aggregates,
                op -> op instanceof PhysicalHashAggregateOperator);
        assertFalse(aggregates.isEmpty());
        aggregates.forEach(agg -> agg.getAggregations().values().forEach(call -> {
            assertEquals(FunctionSet.ARRAY_AGG_DISTINCT, call.getFnName());
            assertFalse(call.isDistinct());
            assertFalse(call.getFunction().toThrift().getAggregate_fn().isIs_distinct());
        }));
    }

    @Test
    void testNativeTimeArraysLowerIndependently() throws Exception {
        String hint = "/*+set_var(new_planner_agg_stage=1) */ ";
        for (String calls : new String[] {
                "array_agg(distinct curtime())",
                "array_agg(distinct curtime()), " +
                        "array_agg(distinct timediff('2026-01-02','2026-01-01')), array_agg(curtime())"
        }) {
            List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
            Utils.extractOperator(getExecPlan("select " + hint + calls + " from (values (1),(2)) t(x)")
                    .getPhysicalPlan(), aggregates, op -> op instanceof PhysicalHashAggregateOperator);
            assertEquals(1, aggregates.size());
            PhysicalHashAggregateOperator aggregate = aggregates.get(0);
            assertFalse(aggregate.isSplit());
            assertEquals(calls.contains(", array_agg(curtime())") ? 3 : 1, aggregate.getAggregations().size());
            long nativeDistinct = aggregate.getAggregations().values().stream()
                    .filter(call -> call.getFunction().toThrift().getAggregate_fn().isIs_distinct()).count();
            assertEquals(calls.contains(", array_agg(curtime())") ? 2 : 1, nativeDistinct);
            aggregate.getAggregations().values().forEach(call -> {
                assertEquals(FunctionSet.ARRAY_AGG, call.getFnName());
                assertFalse(call.isDistinct());
                assertTrue(call.getFunction().getArgs()[0].isTime());
                assertEquals(call.getType(), call.getFunction().getReturnType());
            });
        }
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
        // array_agg_distinct has no VARIANT overload. The non-strict lookup used to return the DECIMALV2
        // overload without casting the argument, and the BE then read the column as DECIMALV2 and crashed.
        String[] sqls = {
                "select array_agg(distinct cast(t1a as variant)) from test_all_type",
                "select array_agg(distinct cast(t1a as variant)) from test_all_type group by t1b",
                "select count(distinct t1b), array_agg(distinct cast(t1a as variant)) from test_all_type",
                "select array_agg(distinct cast(t1a as variant)), array_agg(distinct t1b) from test_all_type group by t1c",
        };
        try {
            // 0: auto, 1: one phase (late execution lowering), 2: two phase (SplitTwoPhaseAggRule)
            for (int stage : new int[] {0, 1, 2}) {
                connectContext.getSessionVariable().setNewPlanerAggStage(stage);
                for (String sql : sqls) {
                    assertNotContains(getVerboseExplain(sql), "args: DECIMALV2");
                }
            }

            for (int stage : new int[] {1, 2}) {
                connectContext.getSessionVariable().setNewPlanerAggStage(stage);
                List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
                Utils.extractOperator(getExecPlan("select array_agg(distinct cast(t1a as variant)) from test_all_type")
                        .getPhysicalPlan(), aggregates, op -> op instanceof PhysicalHashAggregateOperator);
                assertFalse(aggregates.isEmpty());
                aggregates.forEach(agg -> agg.getAggregations().values().forEach(call -> {
                    assertEquals(FunctionSet.ARRAY_AGG, call.getFnName());
                    assertTrue(call.getFunction().getArgs()[0].isVariantType());
                    assertTrue(call.getFunction().toThrift().getAggregate_fn().isIs_distinct());
                }));
            }

            // A constant complex argument has no column to split by, so both phases use native DISTINCT.
            for (int stage : new int[] {0, 1, 2, 3, 4}) {
                connectContext.getSessionVariable().setNewPlanerAggStage(stage);
                for (String input : List.of("map(2, 3)", "to_binary('a')")) {
                    List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
                    Utils.extractOperator(getExecPlan("select array_agg(distinct " + input + ") from t0")
                            .getPhysicalPlan(), aggregates, op -> op instanceof PhysicalHashAggregateOperator);
                    assertFalse(aggregates.isEmpty());
                    aggregates.forEach(agg -> agg.getAggregations().values().forEach(call -> {
                        assertEquals(FunctionSet.ARRAY_AGG, call.getFnName());
                        assertTrue(call.getFunction().toThrift().getAggregate_fn().isIs_distinct());
                    }));
                }
            }
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
            getVerboseExplain("select array_agg(distinct v3) from tarray");
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(0);
        }
    }

    @Test
    void testNativeArrayFallbackForSingleAndMultipleCalls() throws Exception {
        try {
            connectContext.getSessionVariable().setNewPlanerAggStage(1);
            for (String calls : List.of("array_agg(distinct v1 order by v2)",
                    "array_agg(distinct v1 order by v2), array_agg(distinct v2 order by v1)",
                    "array_agg(distinct v3), array_agg(distinct reverse(v3))",
                    "array_agg(distinct map(v1, v2)), array_agg(distinct map(v2, v1))",
                    "array_agg(distinct named_struct('a', v1)), array_agg(distinct named_struct('b', v2))",
                    "array_agg(distinct to_binary(cast(v1 as varchar))), " +
                            "array_agg(distinct to_binary(cast(v2 as varchar)))")) {
                String table = calls.contains("v3)") ? "tarray" : "t0";
                List<PhysicalHashAggregateOperator> aggregates = new ArrayList<>();
                Utils.extractOperator(getExecPlan("select " + calls + " from " + table).getPhysicalPlan(),
                        aggregates, op -> op instanceof PhysicalHashAggregateOperator);
                assertFalse(aggregates.isEmpty());
                aggregates.forEach(agg -> agg.getAggregations().values().forEach(call -> {
                    assertEquals(FunctionSet.ARRAY_AGG, call.getFnName());
                    assertFalse(call.isDistinct());
                }));
                // A CTE can satisfy a requirement by grouping the raw input first. Ordered calls
                // retain the native requirement and must be tagged, including when both remain.
                if (calls.contains("order by")) {
                    assertTrue(aggregates.stream().flatMap(agg -> agg.getAggregations().values().stream())
                            .anyMatch(call -> call.getFunction().toThrift().getAggregate_fn().isIs_distinct()));
                }
            }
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
                        "  |  output: array_agg(DISTINCT 1: v1, 1: v1, 5: expr), sum(7: sum)\n" +
                        "  |  group by: 3: v3, 4: abs, 8: GROUPING_ID"));

        argumentsList.add(Arguments.of("select array_agg_distinct(v1 order by 1, v3), sum(v2) from t0 " +
                        "group by rollup(v3, abs(v1 + v2))",
                "6:AGGREGATE (update finalize)\n" +
                        "  |  output: array_agg(DISTINCT 1: v1, 1: v1, 5: expr), sum(7: sum)\n" +
                        "  |  group by: 3: v3, 4: abs, 8: GROUPING_ID"));

        argumentsList.add(Arguments.of("select /*+set_var(new_planner_agg_stage = 2) */" +
                        " array_agg(distinct v1 order by 1, v3), sum(v2) from t0 " +
                        "group by rollup(v3, abs(v1 + v2))",
                "6:AGGREGATE (update finalize)\n" +
                        "  |  output: array_agg(DISTINCT 1: v1, 1: v1, 5: expr), sum(7: sum)\n" +
                        "  |  group by: 3: v3, 4: abs, 8: GROUPING_ID"));

        argumentsList.add(Arguments.of("select /*+set_var(new_planner_agg_stage = 2) */" +
                        " array_agg_distinct(v1 order by 1, v3), sum(v2) from t0 " +
                        "group by rollup(v3, abs(v1 + v2))",
                "6:AGGREGATE (update finalize)\n" +
                        "  |  output: array_agg(DISTINCT 1: v1, 1: v1, 5: expr), sum(7: sum)\n" +
                        "  |  group by: 3: v3, 4: abs, 8: GROUPING_ID"));

        argumentsList.add(Arguments.of("select group_concat(distinct v1 order by 1, v3), sum(v2) from t0 " +
                        "group by rollup(v3, abs(v1 + v2))",
                "6:AGGREGATE (update finalize)\n" +
                        "  |  output: group_concat(DISTINCT CAST(1: v1 AS VARCHAR), ',', 1: v1, 5: expr), sum(7: sum)\n" +
                        "  |  group by: 3: v3, 4: abs, 8: GROUPING_ID"));

        argumentsList.add(Arguments.of("select /*+set_var(new_planner_agg_stage = 4) */" +
                        "if(length(group_concat(distinct v1, v2 order by 2, v3)) > 10, " +
                        "max(v1), min(v1)), sum(v2) from t0 group by rollup(v3, abs(v1 + v2))",
                "8:AGGREGATE (merge finalize)\n" +
                        "  |  output: group_concat(DISTINCT 6: group_concat, ','), max(7: max), min(8: min), sum(9: sum)\n" +
                        "  |  group by: 3: v3, 4: abs, 10: GROUPING_ID"));

        argumentsList.add(Arguments.of("select group_concat(distinct v2), array_agg(distinct v2), " +
                        "count(distinct v2), sum(v3 + v1) from t0 group by rollup(v3, v1);",
                "6:AGGREGATE (update finalize)\n" +
                        "  |  output: group_concat(CAST(2: v2 AS VARCHAR), ','), array_agg(2: v2), count(2: v2), sum(8: sum)"));
        argumentsList.add(Arguments.of("select group_concat(distinct 1), array_agg(distinct 2), sum(v3) from t0 " +
                        "group by v2, v3",
                "3:AGGREGATE (merge finalize)\n" +
                        // '1' is the aggregated value, so only the separator is carried into merge.
                        "  |  output: group_concat(DISTINCT 4: group_concat, ','), " +
                        "array_agg_distinct(5: array_agg), sum(6: sum)"));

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

    @Test
    public void testConstantDistinctWithColumnDistinct() throws Exception {
        // count(distinct 0) has no distinct column, so it can't share the deduplication of count(distinct v1)
        int stage = connectContext.getSessionVariable().getNewPlannerAggStage();
        try {
            for (int i = 0; i <= 4; i++) {
                connectContext.getSessionVariable().setNewPlanerAggStage(i);
                for (String groupBy : new String[] {"", " group by v3"}) {
                    for (String aggs : new String[] {"count(distinct 0), count(distinct v1)",
                            "count(distinct v1), count(distinct 0)"}) {
                        String plan = getFragmentPlan("select " + aggs + " from t0" + groupBy);
                        assertNotContains(plan, " count(0)");
                        assertContains(plan, "multi_distinct_count(0)");
                    }
                }
            }
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(stage);
        }
    }
}
