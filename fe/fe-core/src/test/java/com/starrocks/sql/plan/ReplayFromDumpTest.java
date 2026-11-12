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

import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.profile.Tracers;
import com.starrocks.planner.OlapScanNode;
import com.starrocks.planner.SelectNode;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.CTEProperty;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.optimizer.operator.physical.PhysicalFilterOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalUnionOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalWindowOperator;
import com.starrocks.sql.optimizer.rule.RuleSet;
import com.starrocks.sql.optimizer.rule.transformation.JoinAssociativityRule;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

public class ReplayFromDumpTest extends ReplayFromDumpTestBase {
    private static final SessionVariable SV = new SessionVariable();

    @BeforeAll
    public static void beforeClass() throws Exception {
        ReplayFromDumpTestBase.beforeClass();
        SV.setEnableGlobalLateMaterialization(false);
    }

    @Test
    public void testTPCH17WithUseAnalytic() throws Exception {
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(getDumpInfoFromFile("query_dump/tpch17"));
        SessionVariable sessionVariable = queryDumpInfo.getSessionVariable();
        sessionVariable.setNewPlanerAggStage(2);
        Pair<QueryDumpInfo, String> replayPair =
                getCostPlanFragment(getDumpInfoFromFile("query_dump/tpch17"), sessionVariable);
        Assertions.assertTrue(replayPair.second.contains("  8:ANALYTIC\n" +
                "  |  functions: [, avg[([5: L_QUANTITY, DOUBLE, false]); args: DOUBLE; " +
                "result: DOUBLE; args nullable: false; result nullable: true], ]\n" +
                "  |  partition by: [18: P_PARTKEY, INT, false]"), replayPair.second);
    }

    @Test
    public void testReplyOnlineCase_JoinEliminateNulls() throws Exception {
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(getDumpInfoFromFile("query_dump/join_eliminate_nulls"));
        SessionVariable sessionVariable = queryDumpInfo.getSessionVariable();
        sessionVariable.setNewPlanerAggStage(2);
        sessionVariable.setEnableGlobalLateMaterialization(false);
        Pair<QueryDumpInfo, String> replayPair =
                getCostPlanFragment(getDumpInfoFromFile("query_dump/join_eliminate_nulls"), sessionVariable);
        Assertions.assertTrue(replayPair.second.contains("11:NESTLOOP JOIN\n" +
                "  |  join op: INNER JOIN\n" +
                "  |  other join predicates: CASE [174: type, VARCHAR, true] WHEN '1' THEN concat[('ocms_', [90: name, VARCHAR,"
                +
                " true]); args: VARCHAR; result: VARCHAR; args nullable: true; result nullable: true] = 'ocms_fengyang56' "
                + "WHEN '0' THEN TRUE ELSE FALSE END\n"
                + "  |  limit: 10"), replayPair.second);
        Assertions.assertTrue(replayPair.second.contains("  4:HASH JOIN\n" +
                "  |  join op: LEFT OUTER JOIN (PARTITIONED)\n" +
                "  |  equal join conjunct: [5: customer_id, BIGINT, true] = [tid, BIGINT, true]\n" +
                "  |  output columns: 3, 90\n" +
                "  |  cardinality: 1"), replayPair.second);
        sessionVariable.setNewPlanerAggStage(0);
    }

    @Test
    public void testReplayTPCDS02() throws Exception {
        Pair<QueryDumpInfo, String> replayPair = getCostPlanFragment(getDumpInfoFromFile("query_dump/tpcds02"));
        SessionVariable replaySessionVariable = replayPair.first.getSessionVariable();
        Assertions.assertEquals(replaySessionVariable.getParallelExecInstanceNum(), 4);
        Assertions.assertTrue(replayPair.second.contains("  |----24:EXCHANGE\n" +
                "  |       distribution type: BROADCAST\n" +
                "  |       cardinality: 65744\n" +
                "  |    \n" +
                "  18:UNION\n" +
                "  |  output exprs:\n" +
                "  |      [321, INT, true] | [322, DECIMAL64(7,2), true]\n" +
                "  |  child exprs:\n" +
                "  |      [255: ws_sold_date_sk, INT, true] | [276: ws_ext_sales_price, DECIMAL64(7,2), true]\n" +
                "  |      [289: cs_sold_date_sk, INT, true] | [310: cs_ext_sales_price, DECIMAL64(7,2), true]\n" +
                "  |  pass-through-operands: all\n" +
                "  |  cardinality: 194398472\n" +
                "  |  column statistics: \n" +
                "  |  * ws_sold_date_sk-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN\n" +
                "  |  * ws_ext_sales_price-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN"), replayPair.second);
    }

    @Test
    public void testSSB10() throws Exception {
        try {
            FeConstants.USE_MOCK_DICT_MANAGER = true;
            Pair<QueryDumpInfo, String> replayPair = getCostPlanFragment(getDumpInfoFromFile("query_dump/ssb10"), SV);
            Assertions.assertTrue(replayPair.second.contains("  14:Project\n" +
                    "  |  output columns:\n" +
                    "  |  13 <-> [13: lo_revenue, INT, false]\n" +
                    "  |  22 <-> [22: d_year, INT, false]\n" +
                    "  |  51 <-> [51: s_city, INT, false]\n" +
                    "  |  53 <-> [53: c_city, INT, false]\n" +
                    "  |  cardinality: 28532"), replayPair.second);
            Assertions.assertTrue(replayPair.second.contains("  |----7:EXCHANGE\n" +
                    "  |       distribution type: BROADCAST\n" +
                    "  |       cardinality: 30"), replayPair.second);
        } finally {
            FeConstants.USE_MOCK_DICT_MANAGER = false;
        }
    }

    // Low-cardinality global dictionary replay: the dump carries the real global dict (captured via the new
    // global_dict section), and replay seeds it into CacheDictManager keyed by the recreated table's id, so the
    // dict-encoding (Decode-node) optimization reproduces OFFLINE. Deliberately does NOT set
    // USE_MOCK_DICT_MANAGER: unlike the blanket mock (which fakes a dict for every varchar column), this uses
    // the real dict captured in the dump. Before this change, replay had no dict (the production cache has no
    // BE to load from) and produced no Decode node at all.
    @Test
    public void testLowCardinalityGlobalDictReplay() throws Exception {
        String dumpString = getDumpInfoFromFile("query_dump/low_cardinality_global_dict");
        // The dump must actually carry the captured dict.
        Assertions.assertTrue(getDumpInfoFromJson(dumpString).getTableGlobalDictMap()
                        .getOrDefault("qd_lowcard.lc", java.util.Collections.emptyMap()).containsKey("mode"),
                "dump should carry the global_dict for qd_lowcard.lc.mode");
        Pair<QueryDumpInfo, String> replayPair = getCostPlanFragment(dumpString);
        String plan = replayPair.second;
        Assertions.assertTrue(plan.contains(":Decode"),
                "expected a Decode node reproduced from the captured global dict, plan:\n" + plan);
        Assertions.assertTrue(plan.contains("<dict id"),
                "expected the dict-id mapping in the Decode node, plan:\n" + plan);
    }

    // ARRAY<VARCHAR> counterpart: the low-card optimization dict-encodes array-of-varchar element strings too, and
    // the dict is keyed by the same (tableId, columnId). Verifies capture is not limited to scalar varchar and
    // that replay reproduces the array Decode from the captured dict.
    @Test
    public void testArrayLowCardinalityGlobalDictReplay() throws Exception {
        String dumpString = getDumpInfoFromFile("query_dump/array_low_cardinality_global_dict");
        Assertions.assertTrue(getDumpInfoFromJson(dumpString).getTableGlobalDictMap()
                        .getOrDefault("qd_arr_lc.arr_lc", java.util.Collections.emptyMap()).containsKey("tags"),
                "dump should carry the global_dict for the array column qd_arr_lc.arr_lc.tags");
        Pair<QueryDumpInfo, String> replayPair = getCostPlanFragment(dumpString);
        String plan = replayPair.second;
        // This query decodes inline (array_min/array_max output ids), so the dict shows up as scan dict-encoding
        // and inline DictDecode expressions rather than a standalone :Decode node.
        Assertions.assertTrue(plan.contains("dict_col=tags"),
                "expected the array column tags to be dict-optimized at scan, plan:\n" + plan);
        Assertions.assertTrue(plan.contains("ARRAY<INT>"),
                "expected tags to be dict-encoded as ARRAY<INT> from the captured dict, plan:\n" + plan);
        Assertions.assertTrue(plan.contains("DictDecode("),
                "expected inline DictDecode reproduced from the captured array global dict, plan:\n" + plan);
    }

    // Column min/max captured from ColumnMinMaxMgr: without it, replay's manager has no BE to compute min/max, so
    // the RewriteSimpleAggToMetaScanRule fold (MAX/MIN -> constant over UNION) would be lost. With the captured
    // min/max seeded, replay reproduces the fold (max(v2)=99, min(v3)=30).
    @Test
    public void testMinMaxMetaScanReplay() throws Exception {
        String dumpString = getDumpInfoFromFile("query_dump/min_max_meta_scan");
        Assertions.assertTrue(getDumpInfoFromJson(dumpString).getTableColumnMinMaxMap()
                        .getOrDefault("qd_minmax.mm", java.util.Collections.emptyMap()).containsKey("v2"),
                "dump should carry the column_min_max for qd_minmax.mm");
        Pair<QueryDumpInfo, String> replayPair = getCostPlanFragment(dumpString);
        String plan = replayPair.second;
        Assertions.assertTrue(plan.contains("0:UNION"),
                "expected the MAX/MIN meta-scan fold (constant UNION) reproduced from the captured min/max, plan:\n" + plan);
        Assertions.assertTrue(plan.contains("<-> 99") && plan.contains("<-> 30"),
                "expected max(v2)=99 and min(v3)=30 folded to constants from the captured min/max, plan:\n" + plan);
    }

    @Test
    public void testTPCDS54() throws Exception {
        Pair<QueryDumpInfo, String> replayPair = getCostPlanFragment(getDumpInfoFromFile("query_dump/tpcds54"));
        // Check the size of the left and right tables
        Assertions.assertTrue(replayPair.second.contains("52:NESTLOOP JOIN\n" +
                "  |  join op: INNER JOIN\n" +
                "  |  other join predicates: cast([208: d_month_seq, INT, true] as BIGINT) <= [291: expr, BIGINT, " +
                "true]\n" +
                "  |  cardinality: 18262\n" +
                "  |  column statistics: \n" +
                "  |  * d_date_sk-->[2415022.0, 2488070.0, 0.0, 4.0, 18262.25] ESTIMATE\n" +
                "  |  * d_month_seq-->[0.0, 2400.0, 0.0, 4.0, 2398.0] ESTIMATE\n" +
                "  |  * expr-->[3.0, 2403.0, 0.0, 8.0, 30.135726072607262] ESTIMATE\n"), replayPair.second);
        Assertions.assertTrue(replayPair.second.contains("  |----17:EXCHANGE\n" +
                "  |       distribution type: SHUFFLE\n" +
                "  |       partition exprs: [70: cs_bill_customer_sk, INT, true]\n" +
                "  |       cardinality: 6304\n" +
                "  |    \n" +
                "  1:OlapScanNode"), replayPair.second);
    }

    @Test
    public void testTPCDS23_1() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/tpcds23_1"), null, TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("MultiCastDataSinks\n"
                        + "  STREAM DATA SINK\n"
                        + "    EXCHANGE ID: 55\n"
                        + "    RANDOM\n"
                        + "  STREAM DATA SINK\n"
                        + "    EXCHANGE ID: 76\n"
                        + "    RANDOM\n"
                        + "\n"
                        + "  39:Project\n"
                        + "  |  <slot 99> : 99: c_customer_sk\n"
                        + "  |  \n"
                        + "  38:NESTLOOP JOIN\n"
                        + "  |  join op: INNER JOIN\n"
                        + "  |  colocate: false, reason: \n"
                        + "  |  other join predicates: CAST(118: sum AS DOUBLE) > CAST(0.5 * 190: max AS DOUBLE)"),
                replayPair.second);
    }

    @Test
    public void testGroupByLimit() throws Exception {
        // check can generate 1 phase with limit 1
        // This test has column statistics and accurate table row count
        SessionVariable sessionVariable = GlobalStateMgr.getCurrentState().getVariableMgr().newSessionVariable();
        sessionVariable.setNewPlanerAggStage(1);
        Pair<QueryDumpInfo, String> replayPair =
                getCostPlanFragment(getDumpInfoFromFile("query_dump/groupby_limit"), sessionVariable);
        Assertions.assertTrue(replayPair.second.contains(
                "aggregate: multi_distinct_count[([1: LO_ORDERKEY, INT, false])"), replayPair.second);
    }

    @Test
    public void testTPCDS78() throws Exception {
        // check outer join with isNull predicate on inner table
        // The estimate cardinality of join should not be 0.
        // Checked with OuterJoinSemiJoinReductionRule off: its CTEs renumber the nodes and columns asserted below.
        SessionVariable sv = new SessionVariable();
        sv.setEnableGlobalLateMaterialization(false);
        sv.setEnableOuterJoinSemiJoinReduction(false);
        Pair<QueryDumpInfo, String> replayPair = getCostPlanFragment(getDumpInfoFromFile("query_dump/tpcds78"), sv);
        Assertions.assertTrue(replayPair.second.contains("3:HASH JOIN\n"
                + "  |  join op: LEFT OUTER JOIN (BUCKET_SHUFFLE)\n"
                + "  |  equal join conjunct: [2: ss_ticket_number, INT, false] = [25: sr_ticket_number, INT, true]\n"
                + "  |  equal join conjunct: [1: ss_item_sk, INT, false] = [24: sr_item_sk, INT, true]\n"
                + "  |  other predicates: [25: sr_ticket_number, INT, true] IS NULL\n"
                + "  |  output columns: 1, 3, 5, 11, 12, 14\n"
                + "  |  cardinality: 246180159"), replayPair.second);
        Assertions.assertTrue(replayPair.second.contains("15:HASH JOIN\n"
                + "  |  join op: LEFT OUTER JOIN (BUCKET_SHUFFLE)\n"
                + "  |  equal join conjunct: [76: ws_order_number, INT, false] = [110: wr_order_number, INT, true]\n"
                + "  |  equal join conjunct: [75: ws_item_sk, INT, false] = [109: wr_item_sk, INT, true]\n"
                + "  |  other predicates: [110: wr_order_number, INT, true] IS NULL\n"
                + "  |  output columns: 75, 77, 80, 93, 94, 96\n"
                + "  |  cardinality: 64702010"), replayPair.second);
    }

    @Test
    public void testTPCDS94() throws Exception {
        Pair<QueryDumpInfo, String> replayPair = getCostPlanFragment(getDumpInfoFromFile("query_dump/tpcds94"), SV);
        // check ANTI JOIN cardinality is not 0
        Assertions.assertTrue(replayPair.second.contains("21:HASH JOIN\n" +
                "  |    |  join op: RIGHT ANTI JOIN (PARTITIONED)\n" +
                "  |    |  equal join conjunct: [138: wr_order_number, INT, false] = [2: ws_order_number, INT, " +
                "false]\n" +
                "  |    |  build runtime filters:\n" +
                "  |    |  - filter_id = 3, build_expr = (2: ws_order_number), remote = true\n" +
                "  |    |  output columns: 2, 17, 29, 34\n" +
                "  |    |  cardinality: 26765"), replayPair.second);
        Assertions.assertTrue(replayPair.second.contains("23:HASH JOIN\n" +
                "  |  join op: RIGHT SEMI JOIN (BUCKET_SHUFFLE(S))\n" +
                "  |  equal join conjunct: [103: ws_order_number, INT, false] = [2: ws_order_number, INT, false]\n" +
                "  |  other join predicates: [17: ws_warehouse_sk, INT, true] != [118: ws_warehouse_sk, INT, true]\n" +
                "  |  build runtime filters:"), replayPair.second);
    }

    @Test
    public void testTPCDS22() throws Exception {
        Pair<QueryDumpInfo, String> replayPair = getCostPlanFragment(getDumpInfoFromFile("query_dump/tpcds22"), SV);
        // check d_date_sk distinct values has adjusted according to the cardinality
        Assertions.assertTrue(replayPair.second.contains("  4:HASH JOIN\n" +
                "  |  join op: INNER JOIN (BROADCAST)\n" +
                "  |  equal join conjunct: [1: inv_date_sk, INT, false] = [5: d_date_sk, INT, false]\n" +
                "  |  build runtime filters:\n" +
                "  |  - filter_id = 0, build_expr = (5: d_date_sk), remote = false\n" +
                "  |  output columns: 2, 4\n" +
                "  |  cardinality: 399330000\n" +
                "  |  column statistics: \n" +
                "  |  * inv_date_sk-->[2450815.0, 2452635.0, 0.0, 4.0, 260.0] ESTIMATE\n" +
                "  |  * inv_item_sk-->[1.0, 204000.0, 0.0, 4.0, 200414.0] ESTIMATE\n" +
                "  |  * inv_quantity_on_hand-->[0.0, 1000.0, 0.05000724964315228, 4.0, 1006.0] ESTIMATE\n" +
                "  |  * d_date_sk-->[2450815.0, 2452635.0, 0.0, 4.0, 260.0] ESTIMATE\n" +
                "  |  \n" +
                "  |----3:EXCHANGE\n" +
                "  |       distribution type: BROADCAST\n" +
                "  |       cardinality: 335"), replayPair.second);
    }

    @Test
    public void testTPCDS64() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/tpcds64"), null, TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("  85:SELECT\n" +
                "  |  predicates: 457: d_year = 1999"), replayPair.second);
    }

    @Test
    public void testCrossReorder() throws Exception {
        connectContext.getSessionVariable().setEnableLocalShuffleAgg(false);
        RuleSet mockRule = new RuleSet() {
            @Override
            public void addJoinTransformationRules() {
                this.getTransformRules().clear();
                this.getTransformRules().add(JoinAssociativityRule.INNER_JOIN_ASSOCIATIVITY_RULE);
            }
        };

        new MockUp<OptimizerContext>() {
            @Mock
            public RuleSet getRuleSet() {
                return mockRule;
            }
        };

        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/cross_reorder"), null, TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("  13:NESTLOOP JOIN\n" +
                        "  |  join op: INNER JOIN\n" +
                        "  |  colocate: false, reason: \n" +
                        "  |  other join predicates: CAST(CASE WHEN CAST(6: v3 AS BOOLEAN) THEN CAST(11: v2 AS VARCHAR) " +
                        "WHEN CAST(3: v3 AS BOOLEAN) THEN '123' ELSE CAST(12: v3 AS VARCHAR) END AS DOUBLE) > " +
                        "1.0, (CAST(2: v2 AS DECIMAL128(38,9)) = CAST(8: v2 AS DECIMAL128(38,9))) OR (3: v3 = 8: v2)\n"),
                replayPair.second);
        connectContext.getSessionVariable().setEnableLocalShuffleAgg(true);
    }

    @Test
    public void testJoinReorderPushColumnsNoHandleProject() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/join_reorder"), null, TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("  |  <slot 40> : CAST(15: id_smallint AS INT)\n" +
                        "  |  <slot 41> : CAST(23: id_date AS DATETIME)\n" +
                        "  |  \n" +
                        "  8:OlapScanNode\n" +
                        "     TABLE: external_es_table_without_null"),
                replayPair.second);
    }

    @Test
    public void testMultiCountDistinct() throws Exception {
        try {
            FeConstants.USE_MOCK_DICT_MANAGER = true;
            Pair<QueryDumpInfo, String> replayPair =
                    getPlanFragment(getDumpInfoFromFile("query_dump/multi_count_distinct"), SV, TExplainLevel.NORMAL);
            String plan = replayPair.second;
            Assertions.assertTrue(plan.contains("AGGREGATE (update serialize)\n" +
                    "  |  STREAMING\n" +
                    "  |  output: multi_distinct_count(141: order_id), multi_distinct_count(143: delivery_phone)," +
                    " multi_distinct_count(128: case), max(103: count)\n" +
                    "  |  group by: 145: city, 150: division_en, 104: department, 106: category, 126: concat, " +
                    "127: concat, 142: upc, 158: upc_desc"), plan);
        } finally {
            FeConstants.USE_MOCK_DICT_MANAGER = false;
        }
    }

    @Test
    public void testDecodeLimitWithProject() throws Exception {
        FeConstants.USE_MOCK_DICT_MANAGER = true;
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/decode_limit_with_project"), SV,
                        TExplainLevel.NORMAL);
        String plan = replayPair.second;
        Assertions.assertTrue(plan.contains(" 10:Decode\n" +
                "  |  <dict id 41> : <string id 18>\n" +
                "  |  <dict id 42> : <string id 23>"), plan);
        FeConstants.USE_MOCK_DICT_MANAGER = false;
    }

    @Test
    public void testCountDistinctWithLimit() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/count_distinct_limit"), null, TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("1:AGGREGATE (update serialize)\n" +
                "  |  STREAMING\n" +
                "  |  group by: 5: lo_suppkey, 10: lo_extendedprice, 13: lo_revenue"), replayPair.second);
        Assertions.assertTrue(replayPair.second.contains("4:AGGREGATE (update finalize)\n" +
                "  |  output: count(5: lo_suppkey)\n" +
                "  |  group by: 10: lo_extendedprice, 13: lo_revenue\n" +
                "  |  limit: 1"), replayPair.second);
    }

    @Test
    public void testEighteenTablesJoin() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/eighteen_tables_join"), null, TExplainLevel.NORMAL);
        // check optimizer finish task
        Assertions.assertTrue(replayPair.second.contains("52:HASH JOIN\n" +
                "  |  join op: INNER JOIN (COLOCATE)"), replayPair.second);
    }

    @Test
    public void testLocalAggregateWithoutTableRowCount() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/local_agg_without_table_rowcount"), null,
                        TExplainLevel.NORMAL);
        // check local aggregate
        Assertions.assertTrue(replayPair.second.contains("1:AGGREGATE (update finalize)\n" +
                "  |  output: multi_distinct_count(4: lo_partkey)"), replayPair.second);
    }

    @Test
    public void testLogicalAggWithOneTablet() throws Exception {
        try {
            FeConstants.USE_MOCK_DICT_MANAGER = true;
            Pair<QueryDumpInfo, String> replayPair =
                    getPlanFragment(getDumpInfoFromFile("query_dump/local_agg_with_one_tablet"), SV,
                            TExplainLevel.NORMAL);
            Assertions.assertTrue(replayPair.second.contains("1:AGGREGATE (update finalize)\n" +
                    "  |  output: multi_distinct_count(9: t0d)"), replayPair.second);
        } finally {
            FeConstants.USE_MOCK_DICT_MANAGER = false;
        }
    }

    @Test
    public void testSelectSubqueryWithMultiJoin() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/select_sbuquery_with_multi_join"), SV,
                        TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("13:Project\n"
                + "  |  <slot 31> : bitmap_and(20: bitmap_agg, 27: bitmap_agg)\n"
                + "  |  \n"
                + "  12:NESTLOOP JOIN\n"
                + "  |  join op: CROSS JOIN\n"
                + "  |  colocate: false, reason: \n"
                + "  |  \n"
                + "  |----11:EXCHANGE\n"
                + "  |    \n"
                + "  5:Project\n"
                + "  |  <slot 20> : 17: bitmap_agg"), replayPair.second);
    }

    @Test
    public void testTPCHRandom() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/tpch_random"), null, TExplainLevel.NORMAL);
        // check optimizer could extract best plan
        Assertions.assertTrue(replayPair.second.contains("15:HASH JOIN\n" +
                "  |  join op: INNER JOIN (BUCKET_SHUFFLE)"), replayPair.second);
    }

    @Test
    public void testInsertWithView() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/insert_view"), null, TExplainLevel.NORMAL);
        Assertions.assertTrue(UtFrameUtils.matchPlanWithoutId(" 2:Project\n" +
                "  |  <slot 2> : 2: t2_c2\n" +
                "  |  <slot 11> : CAST(CAST(1: t2_c1 AS BIGINT) + 1 AS INT)", replayPair.second), replayPair.second);
        Assertions.assertTrue(replayPair.second.contains("OLAP TABLE SINK"), replayPair.second);
    }

    @Test
    public void testMergeGroupWithDeleteBestExpression() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/merge_group_delete_best_expression"), null,
                        TExplainLevel.NORMAL);
        // check without exception
        Assertions.assertTrue(replayPair.second.contains("14:HASH JOIN\n" +
                "  |  join op: INNER JOIN (PARTITIONED)"), replayPair.second);
    }

    @Test
    public void testJoinReOrderPruneColumns() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/join_reorder_prune_columns"), null,
                        TExplainLevel.NORMAL);
        // check without exception
        Assertions.assertTrue(replayPair.second.contains("<slot 186> : 186: S_SUPPKEY"), replayPair.second);
    }

    @Test
    public void testMultiViewWithDbName() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/multi_view_with_db"), null, TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains(" 0:OlapScanNode\n" +
                "     TABLE: t3"), replayPair.second);
    }

    @Test
    public void testMultiViewCrossJoin() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/multi_view_cross_join"), null, TExplainLevel.NORMAL);
        // check without exception
        Assertions.assertTrue(replayPair.second.contains("40:Project\n" +
                "  |  <slot 1> : 1: c_0_0"), replayPair.second);
    }

    @Test
    public void testMultiViewPruneColumns() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/multi_view_prune_columns"), null, TExplainLevel.NORMAL);
        // check without exception
        Assertions.assertTrue(replayPair.second.contains("<slot 1> : 1: c_1_0"), replayPair.second);
    }

    @Test
    public void testCorrelatedSubqueryWithEqualsExpressions() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/correlated_subquery_with_equals_expression"), null,
                        TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("  22:NESTLOOP JOIN\n" +
                "  |  join op: INNER JOIN\n" +
                "  |  colocate: false, reason: \n" +
                "  |  other predicates: if(19: c_0_0 != 1: c_0_0, 4: c_0_3, 20: c_0_3) = '1969-12-28', " +
                "if(((1: c_0_0 IS NULL) AND (27: expr)) OR ((22: countNotNulls < 21: countRows) " +
                "AND (((27: expr) AND (1: c_0_0 IS NOT NULL)) AND (16: c_0_0 IS NULL))), TRUE, FALSE)\n" +
                "  |    common sub expr:\n" +
                "  |    <slot 24> : 21: countRows IS NULL\n" +
                "  |    <slot 25> : 21: countRows = 0\n" +
                "  |    <slot 26> : (24: expr) OR (25: expr)\n" +
                "  |    <slot 27> : NOT (26: expr)"), replayPair.second);
        Assertions.assertTrue(replayPair.second.contains("  20:HASH JOIN\n" +
                        "  |  join op: LEFT OUTER JOIN (PARTITIONED)\n" +
                        "  |  colocate: false, reason: \n" +
                        "  |  equal join conjunct: 1: c_0_0 = 16: c_0_0\n" +
                        "  |  other join predicates: if(16: c_0_0 != 1: c_0_0, 4: c_0_3, 17: c_0_3) = '1969-12-28'"),
                replayPair.second);
    }

    @Test
    public void testGatherWindowCTE2() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/gather_window_cte"), null, TExplainLevel.COSTS);
        Assertions.assertTrue(UtFrameUtils.matchPlanWithoutId("  0:UNION\n" +
                "  |  output exprs:\n" +
                "  |      [16, DATE, false] | [17, BIGINT, true] | [18, DECIMAL128(27,19), true]\n" +
                "  |  child exprs:\n" +
                "  |      [2: c_0_0, DATE, false] | [7: row_number(), BIGINT, true] " +
                "| [8: last_value(4: c_0_2), DECIMAL128(27,19), true]\n" +
                "  |      [9: c_0_0, DATE, false] | [14: row_number(), BIGINT, true] " +
                "| [15: last_value(11: c_0_2), DECIMAL128(27,19), true]", replayPair.second), replayPair.second);
    }

    @Test
    public void testMultiSubqueries() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/subquery_statistics"), SV, TExplainLevel.COSTS);
        Assertions.assertTrue(replayPair.second.contains("  96:AGGREGATE (update serialize)\n" +
                "  |  aggregate: count[(*); args: ; result: BIGINT; args nullable: false; result nullable: false]\n" +
                "  |  hasNullableGenerateChild: true\n" +
                "  |  cardinality: 1\n" +
                "  |  column statistics: \n" +
                "  |  * count-->[0.0, 1.0397971264164303, 0.0, 8.0, 1.0] ESTIMATE\n" +
                "  |  \n" +
                "  95:Project\n" +
                "  |  output columns:\n" +
                "  |  549 <-> 1\n" +
                "  |  hasNullableGenerateChild: true\n" +
                "  |  cardinality: 1\n" +
                "  |  column statistics: \n" +
                "  |  * auto_fill_col-->[1.0, 1.0, 0.0, 1.0, 1.0] MCV: [[1:1]] ESTIMATE"), replayPair.second);
    }

    @Test
    public void testCorrelatedPredicateRewrite() throws Exception {
        connectContext.getSessionVariable().setSemiJoinDeduplicateMode(-1);
        connectContext.getSessionVariable().setEnableInnerJoinToSemi(false);
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/union_with_subquery"),
                        null, TExplainLevel.COSTS);
        Assertions.assertTrue(replayPair.second.contains("  1291:HASH JOIN\n" +
                        "  |  join op: RIGHT OUTER JOIN (BUCKET_SHUFFLE(S))\n" +
                        "  |  equal join conjunct: [3802: ref_id, BIGINT, true] = [3681: customer_id, BIGINT, true]"),
                replayPair.second);
    }

    @Test
    public void testGroupByDistinctColumnSkewHint() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/group_by_count_distinct_skew_hint"), null,
                        TExplainLevel.NORMAL);
        Assertions.assertTrue(
                replayPair.second.contains("CAST(murmur_hash3_32(CAST(42: case AS VARCHAR)) % 512 AS SMALLINT)"),
                replayPair.second);
    }

    @Test
    public void testGroupByDistinctColumnOptimizationNotTriggeredOnHighDistinctColNDV() throws Exception {
        // Rationale for the negative assertion: in #17643 (Mar 2023) the salt rewrite was strictly
        // better than the only available alternative (3-stage shuffle-by groups). After
        // #39556 (Feb 2024) introduced the 4-stage shuffle-by (groups, distinct col) alternative, that alternative now
        // covers the same distribution case with one fewer shuffle meaning in this case the rewrite should not be applied.
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/group_by_count_distinct_optimize"), null,
                        TExplainLevel.NORMAL);
        Assertions.assertFalse(
                replayPair.second.contains("CAST(murmur_hash3_32(CAST(42: case AS VARCHAR)) % 512 AS SMALLINT)"),
                replayPair.second);
        // Since we shuffle by (year, case) and case has a high NDV, we get uniformly distributed partitions
        Assertions.assertTrue(
                replayPair.second.contains("HASH_PARTITIONED: 39: year, 42: case"),
                replayPair.second);
    }

    @Test
    public void testPushDownDistinctAggBelowWindowRewrite() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/pushdown_distinct_agg_below_window"), null,
                        TExplainLevel.COSTS);
        Assertions.assertTrue(replayPair.second.contains("  1:AGGREGATE (update finalize)\n" +
                "  |  aggregate: sum[([3: gross, DECIMAL128(10,2), false]); args: DECIMAL128; " +
                "result: DECIMAL128(38,2); args nullable: false; result nullable: true]\n" +
                "  |  group by: [1: country, VARCHAR, true], [2: trans_date, DATE, false]\n" +
                "  |  cardinality: 49070\n"), replayPair.second);
    }

    @Test
    public void testSSBRightOuterJoinCase() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/right_outer_join_case"), null,
                        TExplainLevel.COSTS);
        Assertions.assertTrue(replayPair.second.contains("4:NESTLOOP JOIN\n" +
                "  |  join op: RIGHT OUTER JOIN"));
    }

    @Test
    public void testHiveTPCH02UsingResource() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/hive_tpch02_resource"), SV, TExplainLevel.COSTS);
        Assertions.assertTrue(replayPair.second.contains("7:HASH JOIN\n" +
                "  |  join op: INNER JOIN (BROADCAST)\n" +
                "  |  equal join conjunct: [24: n_regionkey, INT, true] = [26: r_regionkey, INT, true]\n" +
                "  |  build runtime filters:\n" +
                "  |  - filter_id = 0, build_expr = (26: r_regionkey), remote = false\n" +
                "  |  output columns: 22, 23\n" +
                "  |  cardinality: 23"), replayPair.second);
    }

    @Test
    public void testHiveTPCH05UsingResource() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/hive_tpch05_resource"), SV, TExplainLevel.COSTS);
        Assertions.assertTrue(replayPair.second.contains("  20:HASH JOIN\n" +
                "  |  join op: INNER JOIN (PARTITIONED)\n" +
                "  |  equal join conjunct: [10: o_custkey, INT, true] = [1: c_custkey, INT, true]\n" +
                "  |  build runtime filters:\n" +
                "  |  - filter_id = 3, build_expr = (1: c_custkey), remote = false\n" +
                "  |  output columns: 4, 9\n" +
                "  |  cardinality: 22765073"), replayPair.second);
    }

    @Test
    public void testHiveTPCH08UsingResource() throws Exception {
        FeConstants.isReplayFromQueryDump = true;
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/hive_tpch08_resource"), SV, TExplainLevel.COSTS);
        Assertions.assertTrue(replayPair.second.contains("5:HASH JOIN\n" +
                "  |  join op: INNER JOIN (BROADCAST)\n" +
                "  |  equal join conjunct: [52: n_regionkey, INT, true] = [58: r_regionkey, INT, true]\n" +
                "  |  build runtime filters:\n" +
                "  |  - filter_id = 0, build_expr = (58: r_regionkey), remote = false\n" +
                "  |  output columns: 50\n" +
                "  |  cardinality: 5"), replayPair.second);
        FeConstants.isReplayFromQueryDump = false;
    }

    @Test
    public void testHiveTPCH02UsingCatalog() throws Exception {
        FeConstants.isReplayFromQueryDump = true;
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/hive_tpch02_catalog"), null,
                        TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("19:HASH JOIN\n" +
                "  |  join op: INNER JOIN (PARTITIONED)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 17: ps_partkey = 1: p_partkey"), replayPair.second);
        FeConstants.isReplayFromQueryDump = false;
    }

    @Test
    public void testHiveTPCH05UsingCatalog() throws Exception {
        FeConstants.isReplayFromQueryDump = true;
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/hive_tpch05_catalog"), null, TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("15:HASH JOIN\n" +
                "  |  join op: INNER JOIN (PARTITIONED)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 20: l_suppkey = 34: s_suppkey\n" +
                "  |  equal join conjunct: 4: c_nationkey = 37: s_nationkey\n" +
                "  |  \n" +
                "  |----14:EXCHANGE\n" +
                "  |    \n" +
                "  12:EXCHANGE"), replayPair.second);
        FeConstants.isReplayFromQueryDump = false;
    }

    @Test
    public void testHiveTPCH08UsingCatalog() throws Exception {
        FeConstants.isReplayFromQueryDump = true;
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/hive_tpch08_catalog"), null, TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains(" 33:HASH JOIN\n" +
                "  |  join op: INNER JOIN (BROADCAST)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 52: n_regionkey = 58: r_regionkey"), replayPair.second);
        FeConstants.isReplayFromQueryDump = false;
    }

    @Test
    public void testPruneCTEProperty() throws Exception {
        String jsonStr = getDumpInfoFromFile("query_dump/cte_reuse");
        connectContext.getSessionVariable().disableJoinReorder();
        Pair<String, ExecPlan> result = UtFrameUtils.getNewPlanAndFragmentFromDump(connectContext,
                getDumpInfoFromJson(jsonStr));
        OptExpression expression = result.second.getPhysicalPlan().inputAt(1);
        Assertions.assertEquals(new CTEProperty(1), expression.getLogicalProperty().getUsedCTEs());
        Assertions.assertEquals(4, result.second.getCteProduceFragments().size());
    }

    @Test
    public void testReduceJoinTransformation1() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/reduce_transformation_1"),
                        null, TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("33:AGGREGATE (update finalize)\n" +
                "  |  output: multi_distinct_count(212: case)\n" +
                "  |  group by: 34: cast, 33: cast, 38: handle, 135: concat, 136: case, 36: cast"), replayPair.second);
    }

    @Test
    public void testReduceJoinTransformation2() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/reduce_transformation_2"),
                        null, TExplainLevel.NORMAL);
        // Do not pin the HASH JOIN plan-node id: partitioned row_number() NDV estimates
        // can change costing enough to shift node numbering without changing this join.
        Assertions.assertTrue(replayPair.second.contains("HASH JOIN\n" +
                "  |  join op: LEFT OUTER JOIN (BROADCAST)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 398: substring = 361: date\n" +
                "  |  other join predicates: 209: zid = 298: zid"), replayPair.second);
    }

    @Test
    public void testReduceJoinTransformation3() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/reduce_transformation_3"),
                        null, TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("  25:HASH JOIN\n" +
                "  |  join op: INNER JOIN (BUCKET_SHUFFLE)\n" +
                "  |  colocate: false, reason: \n" +
                "  |  equal join conjunct: 71: order_id = 2: orderid\n" +
                "  |  \n" +
                "  |----24:EXCHANGE"), replayPair.second);
    }

    @Test
    public void testUnionAllWithTopNRuntimeFilter() throws Exception {
        QueryDumpInfo queryDumpInfo =
                getDumpInfoFromJson(getDumpInfoFromFile("query_dump/union_all_with_topn_runtime_filter"));
        SessionVariable sessionVariable = queryDumpInfo.getSessionVariable();
        sessionVariable.setScanOrToUnionThreshold(-1);
        sessionVariable.setScanOrToUnionLimit(10);
        sessionVariable.setSelectRatioThreshold(20.0);
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/union_all_with_topn_runtime_filter"),
                        sessionVariable, TExplainLevel.VERBOSE);
        String plan = replayPair.second;

        // tbl_mock_015
        Assertions.assertTrue(plan.contains("probe runtime filters:\n"
                + "     - filter_id = 3, probe_expr = (<slot 64> 64: mock_004)"), plan);

        // table: tbl_mock_001, rollup: tbl_mock_001
        Assertions.assertTrue(plan.contains("probe runtime filters:\n"
                + "     - filter_id = 1, probe_expr = (<slot 112> 112: mock_004)"), plan);
    }

    @Test
    public void testJoinWithArray() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/join_with_array"),
                        null, TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("  4:HASH JOIN\n" +
                "  |  join op: INNER JOIN (COLOCATE)\n" +
                "  |  colocate: true\n" +
                "  |  equal join conjunct: 64: mock_007 = 1: mock_007\n" +
                "  |  equal join conjunct: 108: any_value = 41: mock_008\n" +
                "  |  \n" +
                "  |----3:OlapScanNode\n" +
                "  |       TABLE: tbl_mock_024"), replayPair.second);
    }

    @Test
    public void testTwoStageAgg() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/two_stage_agg"),
                        null, TExplainLevel.COSTS);
        Assertions.assertTrue(replayPair.second.contains("1:AGGREGATE (update serialize)\n" +
                "  |  STREAMING"), replayPair.second);

        Assertions.assertTrue(replayPair.second.contains("0:OlapScanNode\n" +
                "     table: lineorder_2, rollup: lineorder_2"), replayPair.second);
    }

    @Test
    public void testPushDistinctAggDownWindow() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/pushdown_distinct_agg_below_window2"),
                        null, TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("  3:ANALYTIC\n" +
                "  |  functions: [, sum(5: sum), ]\n" +
                "  |  partition by: 1: TIME\n" +
                "  |  \n" +
                "  2:SORT\n" +
                "  |  order by: <slot 1> 1: TIME ASC\n" +
                "  |  analytic partition by: 1: TIME\n" +
                "  |  offset: 0\n" +
                "  |  \n" +
                "  1:AGGREGATE (update finalize)\n" +
                "  |  output: sum(2: NUM)\n" +
                "  |  group by: 1: TIME"), replayPair.second);
    }

    @Test
    public void testNestedViewWithCTE() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/nested_view_with_cte"),
                        null, TExplainLevel.NORMAL);
        PlanTestBase.assertContains(replayPair.second, "Project\n"
                + "  |  <slot 7699> : 7699: count\n"
                + "  |  limit: 100");
        PlanTestBase.assertContains(replayPair.second, "AGGREGATE (merge finalize)\n"
                + "  |  output: count(7699: count)\n"
                + "  |  group by: 24: mock_038, 15: mock_003, 108: mock_109, 4: mock_005, 2: mock_110, 2123: case\n"
                + "  |  limit: 100");
    }

    @Test
    public void testRBOMvOnView() throws Exception {
        String dumpInfo = getDumpInfoFromFile("query_dump/mv_on_view");
        Pair<QueryDumpInfo, String> replayPair = getCostPlanFragment(dumpInfo);
        Assertions.assertTrue(replayPair.second.contains("mv_LEAF_ACC_CUBE_SHADOW_VIEW_fb70da80"), replayPair.second);
    }

    @Test
    public void testCBOMvOnView() throws Exception {
        String dumpInfo = getDumpInfoFromFile("query_dump/mv_on_view");
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpInfo);
        SessionVariable sessionVariable = queryDumpInfo.getSessionVariable();
        sessionVariable.setEnableCBOViewBasedMvRewrite(true);
        // The dump's session variables replace the test context's, so its default 1s MV rewrite budget applies:
        // trying 14 view-based MVs can exceed it on a loaded CI host, and the rule then gives up without the MV.
        sessionVariable.setOptimizerMaterializedViewTimeLimitMillis(120 * 1000);
        Pair<QueryDumpInfo, String> replayPair = getCostPlanFragment(dumpInfo, sessionVariable);
        Assertions.assertTrue(replayPair.second.contains("mv_LEAF_ACC_CUBE_SHADOW_VIEW_fb70da80"), replayPair.second);
        sessionVariable.setEnableCBOViewBasedMvRewrite(false);
    }

    @Test
    public void testNormalizeNonTrivialProject() throws Exception {
        SessionVariable sv = new SessionVariable();
        sv.setPipelineDop(1);
        sv.setEnableQueryCache(true);
        try {
            FeConstants.USE_MOCK_DICT_MANAGER = true;
            sv.setEnableLowCardinalityOptimize(true);
            Pair<QueryDumpInfo, String> replayPair =
                    getPlanFragment(getDumpInfoFromFile("query_dump/normalize_non_trivial_project"), sv,
                            TExplainLevel.NORMAL);
            Assertions.assertTrue(replayPair.second != null && replayPair.second.contains("TABLE: tbl_mock_017"),
                    replayPair.second);
        } finally {
            FeConstants.USE_MOCK_DICT_MANAGER = false;
        }
    }

    @Test
    public void testListPartitionPrunerWithNEExpr() throws Exception {
        try {
            FeConstants.USE_MOCK_DICT_MANAGER = true;
            Pair<QueryDumpInfo, String> replayPair =
                    getCostPlanFragment(getDumpInfoFromFile("query_dump/list_partition_prune_dump"), SV);
            // partitions should not be pruned
            Assertions.assertTrue(!replayPair.second.contains("partitionsRatio=2/3, tabletsRatio=20/20"),
                    replayPair.second);
            Assertions.assertTrue(replayPair.second.contains("0:OlapScanNode\n" +
                    "     table: partitions2_keys311, rollup: partitions2_keys311\n" +
                    "     preAggregation: on\n" +
                    "     Predicates: DictDecode([13: undef_signed_not_null, INT, false], [<place-holder> != 'j'])\n" +
                    "     dict_col=undef_signed_not_null\n" +
                    "     partitionsRatio=3/3, tabletsRatio=30/30"), replayPair.second);
        } finally {
            FeConstants.USE_MOCK_DICT_MANAGER = false;
        }
    }

    @Test
    public void testTopNPushDownBelowUnionAll() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/topn_push_down_union"),
                        connectContext.getSessionVariable(), TExplainLevel.NORMAL);

        // Topn should be pushed down below union all and contains no duplicated ording columns
        PlanTestBase.assertContains(replayPair.second, "TOP-N\n"
                + "  |  order by: <slot 239> 239: expr ASC, <slot 227> 227: cast DESC, <slot 240> 240: cast DESC\n"
                + "  |  offset: 0\n"
                + "  |  limit: 200");
        PlanTestBase.assertContains(replayPair.second, "TOP-N\n"
                + "  |  order by: <slot 149> 149: expr ASC, <slot 151> 151: cast DESC, "
                + "<slot 152> 152: cast ASC, <slot 138> 138: cast DESC\n"
                + "  |  offset: 0\n"
                + "  |  limit: 200");
    }

    @Test
    public void testNoCTEOperatorPropertyDerived() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/no_cte_operator_test"),
                        null, TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("Project\n" +
                "  |  <slot 193> : 193: mock_081\n" +
                "  |  <slot 194> : 194: mock_089\n" +
                "  |  <slot 391> : 391: case\n" +
                "  |  <slot 396> : 396: rank()"), replayPair.second);
        Assertions.assertTrue(replayPair.second.contains("SORT\n" +
                "  |  order by: <slot 194> 194: mock_089 ASC," +
                " <slot 395> 395: case ASC, <slot 193> 193: mock_081 ASC, " +
                "<slot 233> 233: mock_065 ASC\n" +
                "  |  analytic partition by: 194: mock_089, 395: case, 193: mock_081\n" +
                "  |  offset: 0\n" +
                "  |  \n"), replayPair.second);
    }

    @Test
    public void testTimeoutDeepJoinCostPrune() throws Exception {
        Tracers.register(connectContext);
        Tracers.init(connectContext, "TIMER", "optimizer");
        connectContext.getSessionVariable().setOptimizerExecuteTimeout(-1);

        getPlanFragment(getDumpInfoFromFile("query_dump/deep_join_cost"),
                        connectContext.getSessionVariable(), TExplainLevel.NORMAL);
        String ss = Tracers.printScopeTimer();
        int start = ss.indexOf("EnforceAndCostTask[") + "EnforceAndCostTask[".length();
        int end = ss.indexOf("]", start);
        long count = Long.parseLong(ss.substring(start, end));
        Assertions.assertTrue(count < 10000, ss);
    }

    @Test
    public void testDistinctConstantRewrite() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/distinct_constant"),
                        connectContext.getSessionVariable(), TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("4:AGGREGATE (update serialize)\n" +
                "  |  output: multi_distinct_count(1)"), replayPair.second);
        Assertions.assertTrue(replayPair.second.contains("9:AGGREGATE (update serialize)\n" +
                "  |  output: multi_distinct_count(NULL)"), replayPair.second);
    }

    @Test
    public void testSplitOrderBy() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragment(getDumpInfoFromFile("query_dump/split_order_by"),
                        null, TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("22:MERGING-EXCHANGE"), replayPair.second);
        Assertions.assertTrue(replayPair.second.contains("21:TOP-N"), replayPair.second);
        Assertions.assertTrue(replayPair.second.contains("16:MERGING-EXCHANGE"), replayPair.second);
        Assertions.assertTrue(replayPair.second.contains("15:TOP-N"), replayPair.second);

    }

    @Test
    public void testQueryCacheSetOperator() throws Exception {

        String savedSv = connectContext.getSessionVariable().getJsonString();
        try {
            connectContext.getSessionVariable().setEnableQueryCache(true);
            QueryDumpInfo dumpInfo = getDumpInfoFromJson(getDumpInfoFromFile("query_dump/query_cache_set_operator"));
            ExecPlan execPlan = UtFrameUtils.getPlanFragmentFromQueryDump(connectContext, dumpInfo);
            Assertions.assertTrue(execPlan.getFragments().stream().anyMatch(frag -> frag.getCacheParam() != null));
        } finally {
            connectContext.getSessionVariable().replayFromJson(savedSv);
        }
    }

    @Test
    @Disabled
    public void testQueryTimeout() {
        Assertions.assertThrows(StarRocksPlannerException.class,
                () -> getPlanFragment(getDumpInfoFromFile("query_dump/query_timeout"), null, TExplainLevel.NORMAL));
    }

    @Test
    public void testQueryCacheMisuseExogenousRuntimeFilter() throws Exception {
        String savedSv = connectContext.getSessionVariable().getJsonString();
        try {
            connectContext.getSessionVariable().setEnableQueryCache(true);
            QueryDumpInfo dumpInfo =
                    getDumpInfoFromJson(getDumpInfoFromFile("query_dump/query_cache_misuse_exogenous_runtime_filter"));
            ExecPlan execPlan = UtFrameUtils.getPlanFragmentFromQueryDump(connectContext, dumpInfo);
            Assertions.assertTrue(execPlan.getFragments().stream().noneMatch(frag -> frag.getCacheParam() != null));
            Assertions.assertTrue(
                    execPlan.getFragments().stream().anyMatch(frag -> !frag.getProbeRuntimeFilters().isEmpty()));
        } finally {
            connectContext.getSessionVariable().replayFromJson(savedSv);
        }
    }

    @Test
    public void testPruneTableNPE() throws Exception {
        String savedSv = connectContext.getSessionVariable().getJsonString();
        try {
            connectContext.getSessionVariable().setEnableCboTablePrune(true);
            connectContext.getSessionVariable().setEnableRboTablePrune(true);
            Pair<QueryDumpInfo, String> replayPair =
                    getPlanFragment(getDumpInfoFromFile("query_dump/prune_table_npe"),
                            null, TExplainLevel.NORMAL);
            long numHashJoins = Stream.of(replayPair.second.split("\n"))
                    .filter(ln -> ln.contains("HASH JOIN")).count();
            Assertions.assertEquals(numHashJoins, 2);
        } finally {
            connectContext.getSessionVariable().replayFromJson(savedSv);
        }
    }

    @Test
    public void testJoinInitError() throws Exception {
        Pair<QueryDumpInfo, String> replayPair =
                getCostPlanFragment(getDumpInfoFromFile("query_dump/join_init_error"));
        Assertions.assertTrue(replayPair.second.contains("HASH JOIN"), replayPair.second);
    }

    @Test
    public void testPushdownSubfield() throws Exception {
        String dumpString = getDumpInfoFromFile("query_dump/pushdown_subfield");
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
        queryDumpInfo.getSessionVariable().setEnableJSONV2Rewrite(false);
        queryDumpInfo.getSessionVariable().setEnableGlobalLateMaterialization(false);
        Pair<QueryDumpInfo, String> replayPair = getPlanFragment(dumpString, queryDumpInfo.getSessionVariable(),
                TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains(
                "get_json_string(107: mock_031, '$.\"fY21_Territory_Score__c\"')\n" +
                        "  |  \n" +
                        "  9:OlapScanNode\n" +
                        "     TABLE: tbl_mock_103"), replayPair.second);
    }

    @Test
    public void testEliminateConstantCTEAndNestLoopJoin() throws Exception {
        try {
            FeConstants.USE_MOCK_DICT_MANAGER = true;
            String dumpString = getDumpInfoFromFile("query_dump/eliminate_nestloop_join");
            QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
            Pair<QueryDumpInfo, String> replayPair = getPlanFragment(dumpString, queryDumpInfo.getSessionVariable(),
                    TExplainLevel.NORMAL);
            Assertions.assertTrue(replayPair.second.contains("  29:NESTLOOP JOIN\n" +
                    "  |  join op: CROSS JOIN\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  \n" +
                    "  |----28:EXCHANGE\n" +
                    "  |    \n" +
                    "  18:Project\n" +
                    "  |  <slot 622> : 622: mock_189\n" +
                    "  |  \n" +
                    "  17:HASH JOIN\n" +
                    "  |  join op: INNER JOIN (PARTITIONED)\n" +
                    "  |  colocate: false, reason: \n" +
                    "  |  equal join conjunct: 286: mock_278 = 67: mock_216\n" +
                    "  |  \n" +
                    "  |----16:EXCHANGE\n" +
                    "  |    \n" +
                    "  3:EXCHANGE\n" +
                    "\n" +
                    "PLAN FRAGMENT 6\n" +
                    " OUTPUT EXPRS:\n" +
                    "  PARTITION: UNPARTITIONED\n" +
                    "\n" +
                    "  STREAM DATA SINK\n" +
                    "    EXCHANGE ID: 28\n" +
                    "    UNPARTITIONED\n" +
                    "\n" +
                    "  27:Project\n" +
                    "  |  <slot 603> : array_contains(626: array_agg, dict_encode('asdfasdfasdf', 626))\n" +
                    "  |  \n" +
                    "  26:AGGREGATE (merge finalize)\n" +
                    "  |  output: array_agg(626: array_agg)\n" +
                    "  |  group by: \n" +
                    "  |  \n" +
                    "  25:EXCHANGE"), replayPair.second);
        } finally {
            FeConstants.USE_MOCK_DICT_MANAGER = false;
        }
    }

    @Test
    public void testUnionWithEmptyInput() throws Exception {
        String dumpString = getDumpInfoFromFile("query_dump/union_with_empty_input");
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
        Pair<QueryDumpInfo, String> replayPair = getPlanFragment(dumpString, queryDumpInfo.getSessionVariable(),
                TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("0:EMPTYSET"), replayPair.second);
    }

    @Test
    public void testLowCardinalityWithCte() throws Exception {
        try {
            FeConstants.USE_MOCK_DICT_MANAGER = true;
            String dumpString = getDumpInfoFromFile("query_dump/low_cardinality_with_cte");
            QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
            Pair<QueryDumpInfo, String> replayPair = getPlanFragment(dumpString, queryDumpInfo.getSessionVariable(),
                    TExplainLevel.NORMAL);
            Assertions.assertTrue(replayPair.second.contains("  37:HASH JOIN\n"
                    + "  |  join op: RIGHT OUTER JOIN (BUCKET_SHUFFLE(S))\n"
                    + "  |  colocate: false, reason: \n"
                    + "  |  equal join conjunct: 555: coalesce = 130: mock_011\n"
                    + "  |  equal join conjunct: 556: coalesce = 131: mock_007\n"
                    + "  |  equal join conjunct: 558: coalesce = 133: mock_046\n"
                    + "  |  equal join conjunct: 559: coalesce = 134: mock_050\n"
                    + "  |  \n"
                    + "  |----36:AGGREGATE (merge finalize)\n"
                    + "  |    |  group by: 130: mock_011, 131: mock_007, 133: mock_046, 134: mock_050\n"
                    + "  |    |  \n"
                    + "  |    35:EXCHANGE"), replayPair.second);
        } finally {
            FeConstants.USE_MOCK_DICT_MANAGER = false;
        }
    }

    @Test
    public void testExpressionReuseTimeout() throws Exception {
        Config.max_scalar_operator_flat_children = 300000;
        String dumpString = getDumpInfoFromFile("query_dump/expr_reuse_timeout");
        Tracers.register(connectContext);
        Tracers.init(Tracers.Mode.TIMER, Tracers.Module.OPTIMIZER, false, false);
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
        getPlanFragment(dumpString, queryDumpInfo.getSessionVariable(),
                TExplainLevel.NORMAL);
        String ss = Tracers.printScopeTimer();
        int start = ss.indexOf("PhysicalRewrite[") + "PhysicalRewrite[".length();
        int end = ss.indexOf("]", start);
        long count = Long.parseLong(ss.substring(start, end));
        Assertions.assertTrue(count < 1000, ss);
    }

    @Test
    public void testForceReuseCTEWithHugeCTE() throws Exception {
        String dumpString = getDumpInfoFromFile("query_dump/big_cte_with_force_reuse");
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
        Pair<QueryDumpInfo, String> replayPair = getPlanFragment(dumpString, queryDumpInfo.getSessionVariable(),
                TExplainLevel.NORMAL);
        Assertions.assertTrue(replayPair.second.contains("MultiCastDataSinks\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 1607\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 1612\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 1627\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 1644\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 1650\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 1664\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 1691\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 1697\n" +
                "    RANDOM\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 1711\n" +
                "    RANDOM"), replayPair.second);
    }

    @Test
    public void testPruneUnionEmpty() throws Exception {
        try {
            FeConstants.enablePruneEmptyOutputScan = true;
            String dumpString = getDumpInfoFromFile("query_dump/prune_union_empty");
            QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
            Pair<QueryDumpInfo, String> replayPair = getPlanFragment(dumpString, queryDumpInfo.getSessionVariable(),
                    TExplainLevel.NORMAL);
            Assertions.assertTrue(replayPair.second.contains("EMPTYSET"), replayPair.second);
        } finally {
            FeConstants.enablePruneEmptyOutputScan = false;
        }
    }

    @Test
    public void testUnnestLowCardinalityOptimization() throws Exception {
        try {
            // TODO:GLM BUGIFX
            FeConstants.USE_MOCK_DICT_MANAGER = true;
            String dumpString = getDumpInfoFromFile("query_dump/unnest_low_cardinality_optimization");
            QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
            Pair<QueryDumpInfo, String> replayPair = getPlanFragment(dumpString, queryDumpInfo.getSessionVariable(),
                    TExplainLevel.NORMAL);
            String plan = replayPair.second;
            Assertions.assertTrue(plan.contains("  28:Project\n"
                    + "  |  <slot 113> : 113: mock_field_111\n"
                    + "  |  <slot 268> : lower(142: jl_str)\n"
                    + "  |  \n"
                    + "  27:TableValueFunction\n"
                    + "  |  tableFunctionName: unnest\n"
                    + "  |  columns: [unnest]\n"
                    + "  |  returnTypes: [VARCHAR(65533)]"), plan);
        } finally {
            FeConstants.USE_MOCK_DICT_MANAGER = false;
        }
    }

    @Test
    public void testSingleNodePlanWithMultiAggStage1() throws Exception {
        new MockUp<Utils>() {
            @Mock
            public static boolean isSingleNodeExecution(ConnectContext context) {
                return true;
            }

            @Mock
            public static boolean isRunningInUnitTest() {
                return false;
            }
        };
        String plan = getPlanFragment("query_dump/single_node_plan1", TExplainLevel.NORMAL);
        PlanTestBase.assertContains(plan, "AGGREGATE (merge finalize)\n"
                + "  |  output: sum(106: sum), avg(108: avg), multi_distinct_count(109: count)\n"
                + "  |  group by: 10: RegionID, 107: count");
    }

    @Test
    public void testNestCTERewrite() throws Exception {
        String plan = getPlanFragment("query_dump/nest_cte_reuse", TExplainLevel.NORMAL);
        PlanTestBase.assertContains(plan, "MultiCastDataSinks");
    }

    @Test
    public void testNestCTERewriteWithGLM() throws Exception {
        try {
            String plan = getPlanFragment("query_dump/nest_cte_reuse", TExplainLevel.NORMAL);
            PlanTestBase.assertContains(plan, "MultiCastDataSinks");
        } finally {
            connectContext.getSessionVariable().setEnableGlobalLateMaterialization(false);
        }
    }

    @Test
    public void testReplayBeCoreStat() throws Exception {
        {
            String dumpString = getDumpInfoFromFile("query_dump/test_replay_be_core_stat_v1");
            QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
            Pair<QueryDumpInfo, String> replayPair =
                    getPlanFragment(dumpString, queryDumpInfo.getSessionVariable(), TExplainLevel.NORMAL);
            queryDumpInfo = replayPair.first;
            int dop = queryDumpInfo.getSessionVariable().getDegreeOfParallelism(connectContext.getCurrentWarehouseId());
            Assertions.assertEquals(6, dop);
        }

        {
            String dumpString = getDumpInfoFromFile("query_dump/test_replay_be_core_stat_v2_0");
            QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
            Pair<QueryDumpInfo, String> replayPair =
                    getPlanFragment(dumpString, queryDumpInfo.getSessionVariable(), TExplainLevel.NORMAL);
            queryDumpInfo = replayPair.first;
            int dop = queryDumpInfo.getSessionVariable().getDegreeOfParallelism(connectContext.getCurrentWarehouseId());
            Assertions.assertEquals(4, dop);
        }

        {
            String dumpString = getDumpInfoFromFile("query_dump/test_replay_be_core_stat_v2_1");
            QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
            Pair<QueryDumpInfo, String> replayPair =
                    getPlanFragment(dumpString, queryDumpInfo.getSessionVariable(), TExplainLevel.NORMAL);
            queryDumpInfo = replayPair.first;
            int dop = queryDumpInfo.getSessionVariable().getDegreeOfParallelism(connectContext.getCurrentWarehouseId());
            Assertions.assertEquals(8, dop);
        }
    }

    @Test
    public void testJoinAggDisableLowCardinality() throws Exception {
        FeConstants.USE_MOCK_DICT_MANAGER = true;
        String dumpString = getDumpInfoFromFile("query_dump/join_agg_low_cardinality");
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
        Pair<QueryDumpInfo, String> replayPair = getPlanFragment(dumpString, queryDumpInfo.getSessionVariable(),
                TExplainLevel.NORMAL);
        FeConstants.USE_MOCK_DICT_MANAGER = false;
        PlanTestBase.assertContains(replayPair.second, "  1:OlapScanNode\n"
                + "     TABLE: rpt_crm_reach_goal_cust_all_d");
    }

    @Test
    public void testMemoGroupRefSelf() throws Exception {
        String dumpString = getDumpInfoFromFile("query_dump/memo_self_reference");
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
        Pair<QueryDumpInfo, String> replayPair = getPlanFragment(dumpString, queryDumpInfo.getSessionVariable(),
                TExplainLevel.NORMAL);
        PlanTestBase.assertContains(replayPair.second, "0:OlapScanNode\n"
                + "     TABLE: llm_account_scores");
    }

    @Test
    public void testReorderMissingChildStats() throws Exception {
        String dumpString = getDumpInfoFromFile("query_dump/reorder_miss_child_stats");
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
        Pair<QueryDumpInfo, String> replayPair =
                getPlanFragmentWithAggPushdown(dumpString, queryDumpInfo.getSessionVariable(),
                        TExplainLevel.NORMAL);
        PlanTestBase.assertContains(replayPair.second, "5:OlapScanNode\n" +
                "     TABLE: tbl_5");
    }

    @Test
    public void testUnionPredicateColumnPruning() throws Exception {
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(
                getDumpInfoFromFile("query_dump/union_predicate_column_pruning"));
        // This test checks the reused CTE plan; keep that choice independent of pruning's effect on costs.
        queryDumpInfo.getSessionVariable().setCboCTERuseRatio(0);
        // Use default aggregate pushdown: getPlanFragment() disables it and hides the failure.
        var execPlan = UtFrameUtils.getNewPlanAndFragmentFromDump(connectContext, queryDumpInfo).second;
        String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
        PlanTestBase.assertContains(plan, "MultiCastDataSinks", "TABLE: mv", "UNION");

        var scans = execPlan.getScanNodes().stream()
                .filter(scan -> scan instanceof OlapScanNode olap && olap.getOlapTable().getName().equals("t"))
                .toList();
        Assertions.assertEquals(2, scans.size());
        for (var scan : scans) {
            Assertions.assertEquals(1, scan.getConjuncts().size());
            PlanTestBase.assertContains(scan.getExplainString(), ": source,", "] = 1");
        }

        var nodes = new ArrayList<>(List.of(execPlan.getPhysicalPlan()));
        int unionCount = 0;
        for (int i = 0; i < nodes.size(); i++) {
            OptExpression node = nodes.get(i);
            if (node.getOp() instanceof PhysicalUnionOperator union) {
                unionCount++;
                Assertions.assertNull(union.getPredicate());
                Assertions.assertEquals(List.of("id"), union.getOutputColumnRefOp().stream()
                        .map(column -> column.getName()).toList());
            }
            nodes.addAll(node.getInputs());
        }
        Assertions.assertEquals(2, unionCount);
    }

    @Test
    public void testWindowPredicateColumnPruning() throws Exception {
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(
                getDumpInfoFromFile("query_dump/window_predicate_column_pruning"));
        // Exercise the reused CTE path independently of the optimizer's cost-based reuse choice.
        queryDumpInfo.getSessionVariable().setCboCTERuseRatio(0);
        // Keep default aggregate pushdown, as in the UNION replay regression.
        var execPlan = UtFrameUtils.getNewPlanAndFragmentFromDump(connectContext, queryDumpInfo).second;
        PlanTestBase.assertContains(execPlan.getExplainString(TExplainLevel.NORMAL),
                "MultiCastDataSinks", "TABLE: mv_window", "UNION", "ANALYTIC");
        Assertions.assertEquals(1, execPlan.getOutputExprs().size());

        var scans = execPlan.getScanNodes().stream()
                .filter(scan -> scan instanceof OlapScanNode olap && olap.getOlapTable().getName().equals("t"))
                .toList();
        Assertions.assertEquals(1, scans.size());
        Assertions.assertTrue(scans.get(0).getConjuncts().isEmpty(),
                "Filtering source at the scan would change ROW_NUMBER over the unpartitioned input");
        var filters = execPlan.getFragments().stream()
                .flatMap(fragment -> fragment.collectNodes().stream())
                .filter(node -> node instanceof SelectNode)
                .toList();
        Assertions.assertEquals(1, filters.size());
        Assertions.assertEquals(1, filters.get(0).getConjuncts().size());
        PlanTestBase.assertContains(filters.get(0).getExplainString(), "source", "= 1");

        var nodes = new ArrayList<>(List.of(execPlan.getPhysicalPlan()));
        int windowCount = 0;
        int unionCount = 0;
        OptExpression sourceFilter = null;
        for (int i = 0; i < nodes.size(); i++) {
            OptExpression node = nodes.get(i);
            if (node.getOp() instanceof PhysicalWindowOperator window) {
                windowCount++;
                Assertions.assertNull(window.getPredicate());
                Assertions.assertTrue(window.getAnalyticCall().values().stream()
                        .anyMatch(call -> call.getFnName().equalsIgnoreCase("row_number")));
                Assertions.assertTrue(node.inputAt(0).getRowOutputInfo().getOutputColRefs().stream()
                        .anyMatch(column -> column.getName().equals("source")),
                        "The WINDOW input must retain source until the filter above it is evaluated");
            }
            if (node.getOp() instanceof PhysicalUnionOperator union) {
                unionCount++;
                Assertions.assertNull(union.getPredicate());
                Assertions.assertEquals(1, union.getOutputColumnRefOp().size());
                // UNION widens INT id to match the BIGINT ROW_NUMBER result.
                Assertions.assertTrue(union.getOutputColumnRefOp().get(0).getType().isBigint());
                for (var childOutput : union.getChildOutputColumns()) {
                    Assertions.assertEquals(1, childOutput.size());
                }
            }
            if (node.getOp() instanceof PhysicalFilterOperator filter
                    && filter.getPredicate().toString().contains("source")) {
                sourceFilter = node;
            }
            nodes.addAll(node.getInputs());
        }
        Assertions.assertEquals(1, windowCount);
        Assertions.assertEquals(1, unionCount);
        Assertions.assertNotNull(sourceFilter, "The source predicate must remain in the executable plan");
        var filterInputs = new ArrayList<>(sourceFilter.getInputs());
        for (int i = 0; i < filterInputs.size(); i++) {
            filterInputs.addAll(filterInputs.get(i).getInputs());
        }
        Assertions.assertTrue(filterInputs.stream().anyMatch(node -> node.getOp() instanceof PhysicalWindowOperator),
                "The source filter must be evaluated after ROW_NUMBER");
    }

    @Test
    public void testLowCardinalityJoinPredicateTypeConsistency() throws Exception {
        FeConstants.USE_MOCK_DICT_MANAGER = true;

        String dumpString = getDumpInfoFromFile("query_dump/test_low_cardinality_join_predicate_type_consistency");
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
        Pair<QueryDumpInfo, String> replayPair = getCostPlanFragment(dumpString, queryDumpInfo.getSessionVariable());
        String plan = replayPair.second;
        PlanTestBase.assertContains(plan,
                "equal join conjunct: [66: s_nation, VARCHAR, false] = [47: s_nation, VARCHAR, false]");
        PlanTestBase.assertNotContains(plan, "dict_col=s_nation");

        FeConstants.USE_MOCK_DICT_MANAGER = false;
    }

    @Test
    public void testJoinReorderKeepPredicateColumn() throws Exception {
        // Regression for join-reorder dropping a predicate-referenced column. During reorder,
        // OutputColumnsPrune pruned the pass-through column brand_name out of an iceberg scan
        // projection (only the upper()/cast() expression outputs were required upstream), while the
        // scan still carried the derived predicate "upper(brand_name) IS NOT NULL". The rebuilt scan
        // statistics then lacked brand_name, and PredicateStatisticsCalculator.visitIsNullPredicate ->
        // Statistics.getColumnStatistic threw "missing statistic of col: ... brand_name".
        // The fix keeps predicate-referenced columns required during pruning; this dump must now plan.
        String dumpString = getDumpInfoFromFile("query_dump/iceberg_isnull_missing_stats");
        Pair<QueryDumpInfo, String> replayPair = getCostPlanFragment(dumpString, null);
        Assertions.assertNotNull(replayPair.second);
    }

    @Test
    public void testWindowSkewMergeSortWithHistogramJoinNulls() throws Exception {
        String dumpString = getDumpInfoFromFile("query_dump/window_skew_merge_sort");
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
        Pair<QueryDumpInfo, String> replayPair =
                getCostPlanFragment(dumpString, queryDumpInfo.getSessionVariable());
        String plan = replayPair.second;

        PlanTestBase.assertContains(plan, "ANALYTIC", "MERGING-EXCHANGE");
    }

    @Test
    public void testPushDownDistinctBelowWindowNoEmptyAnalytic() throws Exception {
        String dumpString = getDumpInfoFromFile(
                "query_dump/push_down_distinct_below_window_empty_analytic");
        QueryDumpInfo queryDumpInfo = getDumpInfoFromJson(dumpString);
        Pair<QueryDumpInfo, String> replayPair = getPlanFragmentWithAggPushdown(
                dumpString, queryDumpInfo.getSessionVariable(), TExplainLevel.NORMAL);
        String plan = replayPair.second;
        // Without the fix, plan contains "functions: \n" — an analytic node with empty functions list.
        // With the fix, PruneEmptyWindowRule removes the empty window before physical planning,
        // so no analytic node with empty functions is ever generated.
        Assertions.assertFalse(plan.contains("functions: \n"),
                "Plan contains empty analytic functions — PruneEmptyWindowRule was not called after "
                        + "PRUNE_COLUMNS_RULES in pushDownAggregation:\n" + plan);
    }

}
