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

package com.starrocks.planner;

import com.starrocks.common.FeConstants;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.utframe.AIProviderTestUtil;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.StarRocksTestBase;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class PreAggregationTest extends StarRocksTestBase {
    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;
    private static String DB_NAME = "test";

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();

        FeConstants.enablePruneEmptyOutputScan = false;

        // create connect context
        connectContext = UtFrameUtils.createDefaultCtx();
        connectContext.setQueryId(UUIDUtil.genUUID());
        starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withDatabase(DB_NAME).useDatabase(DB_NAME);
    }

    public String getFragmentPlan(String sql) throws Exception {
        return UtFrameUtils.getPlanAndFragment(connectContext, sql).second.
                getExplainString(TExplainLevel.NORMAL);
    }

    public static void assertContains(String text, String... pattern) {
        for (String s : pattern) {
            Assertions.assertTrue(text.contains(s), text);
        }
    }

    @Test
    public void testPreAggregationCaseWhen() throws Exception {
        starRocksAssert.withTable("CREATE TABLE IF NOT EXISTS `test_agg_2` (\n" +
                "  `k1` int(11) NULL,\n" +
                "  `k2` int(11) NULL,\n" +
                "  `k3` int(11) NULL,\n" +
                "  `v1` int SUM NULL,\n" +
                "  `v2` bigint SUM NULL,\n" +
                "  `v3` largeint SUM NULL,\n" +
                "  `v4` double SUM NULL,\n" +
                "  `v5` decimal(10, 3) SUM NULL\n" +
                ") ENGINE=OLAP\n" +
                "AGGREGATE KEY(`k1`, `k2`, `k3`)\n" +
                "DISTRIBUTED BY HASH(`k2`) BUCKETS 10\n" +
                "PROPERTIES (\n" +
                " \"replication_num\" = \"1\"\n" +
                ");");

        String sql = "select sum(case when k1 = 1 then v1 else +0 end), " +
                           " sum(case when k1 = 1 then v1 else -0 end), " +
                           " sum(case when k1 = 1 then v2 else +0 end), " +
                           " sum(case when k1 = 1 then v2 else -0 end), " +
                           " sum(case when k1 = 1 then v3 else +0 end), " +
                           " sum(case when k1 = 1 then v3 else -0 end), " +
                           " sum(case when k1 = 1 then +0 else v1 end), " +
                           " sum(case when k1 = 1 then -0 else v1 end), " +
                           " sum(case when k1 = 1 then +0 else v2 end), " +
                           " sum(case when k1 = 1 then -0 else v2 end), " +
                           " sum(case when k1 = 1 then +0 else v3 end), " +
                           " sum(case when k1 = 1 then -0 else v3 end) from test_agg_2";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "0:OlapScanNode\n" +
                "     TABLE: test_agg_2\n" +
                "     PREAGGREGATION: ON\n");

        sql = "select sum(case when k1 = 1 then v1 else 0.0 end) from test_agg_2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "0:OlapScanNode\n" +
                "     TABLE: test_agg_2\n" +
                "     PREAGGREGATION: OFF. Reason: The result of THEN isn't value column\n");

        sql = "select sum(case when k1 = 1 then v4 else +0.0 end), " +
                    " sum(case when k1 = 1 then v4 else -0.0 end), " +
                    " sum(case when k1 = 1 then +0.0 else v4 end), " +
                    " sum(case when k1 = 1 then -0.0 else v4 end) from test_agg_2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "0:OlapScanNode\n" +
                "     TABLE: test_agg_2\n" +
                "     PREAGGREGATION: ON\n");

        sql = "select sum(case when k1 = 1 then v5 else +0.0 end), " +
                    " sum(case when k1 = 1 then v5 else -0.0 end), " +
                    " sum(case when k1 = 1 then +0.0 else v5 end), " +
                    " sum(case when k1 = 1 then -0.0 else v5 end) from test_agg_2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "0:OlapScanNode\n" +
                "     TABLE: test_agg_2\n" +
                "     PREAGGREGATION: ON\n");
    }

    @Test
    public void testMetricTypeOfAggTableNotMatchAggragationReturnType() throws Exception {
        starRocksAssert.withTable("CREATE TABLE IF NOT EXISTS `test_agg_3` (\n" +
                "  `k1` int(11) NULL,\n" +
                "  `v1` int SUM NULL\n" +
                ") ENGINE=OLAP\n" +
                "AGGREGATE KEY(`k1`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 1\n" +
                "PROPERTIES (\n" +
                " \"replication_num\" = \"1\"\n" +
                ");");

        String sql = "select \n" +
                "col1, \n" +
                "col2 \n" +
                "from (\n" +
                "select k1 col1, \n" +
                "IFNULL(SUM(v1),0) col2 \n" +
                "from test_agg_3 \n" +
                "group by k1\n" +
                ")tmp \n" +
                "where 1=1 and col2 > 1 \n" +
                "order by col1 \n" +
                "asc limit 0,5";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "  4:Project\n" +
                "  |  <slot 1> : 1: k1\n" +
                "  |  <slot 4> : ifnull(3: sum, 0)\n" +
                "  |  limit: 5\n" +
                "  |  \n" +
                "  3:MERGING-EXCHANGE");
        assertContains(plan, "  2:TOP-N\n" +
                "  |  order by: <slot 1> 1: k1 ASC\n" +
                "  |  offset: 0\n" +
                "  |  limit: 5\n" +
                "  |  \n" +
                "  1:Project\n" +
                "  |  <slot 1> : 1: k1\n" +
                "  |  <slot 3> : CAST(2: v1 AS BIGINT)");
    }

    @Test
    public void testPreAggregationOnOff1() throws Exception {
        starRocksAssert.withTable("CREATE TABLE test_agg_table1(\n" +
                " dt VARCHAR(10),\n" +
                " hll_id ds_hll_count_distinct(varchar not null, int),\n" +
                " hll_province ds_hll_count_distinct(varchar, int),\n" +
                " hll_age ds_hll_count_distinct(varchar, int),\n" +
                " hll_dt ds_hll_count_distinct(varchar not null, int),\n" +
                " dt_bitmap bitmap bitmap_union,\n" +
                " dt_hll hll hll_union\n" +
                ")\n" +
                " AGGREGATE KEY(dt)\n" +
                " DISTRIBUTED BY HASH(dt) BUCKETS 1\n" +
                " PROPERTIES (\n" +
                " \"replication_num\" = \"1\"\n" +
                ");");
        String[] queries = {
                "select ds_hll_count_distinct_merge(hll_id) from test_agg_table1",
                "select ds_hll_count_distinct_union(hll_id) from test_agg_table1;",
                "select bitmap_union(dt_bitmap) from test_agg_table1;",
                "select bitmap_union_count(dt_bitmap) from test_agg_table1;",
                "select hll_union_agg(dt_hll) from test_agg_table1;",
                "select hll_raw_agg(dt_hll) from test_agg_table1;",
                "select ds_hll_count_distinct_merge(hll_id), ds_hll_count_distinct_merge(hll_province), " +
                        "ds_hll_count_distinct_merge(hll_age), ds_hll_count_distinct_merge(hll_dt) from test_agg_table1;",
        };
        for (String sql : queries) {
            String plan = getFragmentPlan(sql);
            assertContains(plan, "     TABLE: test_agg_table1\n" +
                    "     PREAGGREGATION: ON");
            PlanTestBase.assertNotContains(plan, "PREAGGREGATION: OFF. Reason:");
        }
    }

    @Test
    public void testPreAggregationOffBelowLimitOrWindow() throws Exception {
        starRocksAssert.withTable("CREATE TABLE IF NOT EXISTS `test_agg_limit` (\n" +
                "  `k1` varchar(32) NULL,\n" +
                "  `v1` bigint SUM NULL\n" +
                ") ENGINE=OLAP\n" +
                "AGGREGATE KEY(`k1`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 1\n" +
                "PROPERTIES (\n" +
                " \"replication_num\" = \"1\"\n" +
                ");");
        starRocksAssert.withTable("CREATE TABLE IF NOT EXISTS `test_uniq_limit` (\n" +
                "  `k1` varchar(32) NULL,\n" +
                "  `v1` bigint NULL\n" +
                ") ENGINE=OLAP\n" +
                "UNIQUE KEY(`k1`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 1\n" +
                "PROPERTIES (\n" +
                " \"replication_num\" = \"1\"\n" +
                ");");
        String limitOff = "PREAGGREGATION: OFF. Reason: Has limit between aggregation and scan";
        String windowOff = "PREAGGREGATION: OFF. Reason: Has window function between aggregation and scan";

        // without a limit, key-only and matching value aggregations read unmerged rows
        assertContains(getFragmentPlan("select ndv(k1) from test_agg_limit"), "PREAGGREGATION: ON");
        assertContains(getFragmentPlan("select approx_count_distinct(k1) from test_uniq_limit"), "PREAGGREGATION: ON");
        assertContains(getFragmentPlan("select max(k1), sum(v1) from test_agg_limit"), "PREAGGREGATION: ON");

        // a LIMIT (pushed into the scan and the exchange) and a TOP-N pick rows before the aggregation
        assertContains(getFragmentPlan("select ndv(k1) from (select k1 from test_agg_limit limit 2) t"), limitOff);
        assertContains(getFragmentPlan("select approx_count_distinct(k1) from (select k1 from test_uniq_limit limit 2) t"),
                limitOff);
        assertContains(getFragmentPlan("select max(k1) from (select k1 from test_uniq_limit limit 2) t"), limitOff);
        assertContains(getFragmentPlan("select sum(v1) from (select v1 from test_agg_limit limit 2) t"), limitOff);
        assertContains(getFragmentPlan("select ndv(k1) from (select k1 from test_agg_limit order by k1 limit 2) t"),
                limitOff);
        assertContains(getFragmentPlan("select sum(v1) from (select k1, v1 from test_agg_limit order by k1 limit 2) t"),
                limitOff);

        // a window function computes over the rows the scan returns; the filter drops rows by its result
        assertContains(getFragmentPlan("select ndv(k1) from (select k1, count(*) over (partition by k1) c " +
                "from test_agg_limit) t where c = 1"), windowOff);

        // an aggregation between the limit and the scan sees all its rows and decides for the scan
        assertContains(getFragmentPlan("select substr(k1, 1, 1) p, sum(v1) from test_agg_limit group by p limit 2"),
                "PREAGGREGATION: ON");
        assertContains(getFragmentPlan("select ndv(p) from (select substr(k1, 1, 1) p, sum(v1) s " +
                "from test_agg_limit group by p limit 2) t"), "PREAGGREGATION: ON");
    }

    private void createTicketTables() throws Exception {
        starRocksAssert.withTable("CREATE TABLE IF NOT EXISTS `test_agg_tickets` (\n" +
                "  `team` varchar(10) NULL,\n" +
                "  `ticket_id` int NULL,\n" +
                "  `note` varchar(100) REPLACE NULL,\n" +
                "  `tags` array<int> REPLACE NULL,\n" +
                "  `hours` bigint SUM NULL\n" +
                ") ENGINE=OLAP\n" +
                "AGGREGATE KEY(`team`, `ticket_id`)\n" +
                "DISTRIBUTED BY HASH(`team`) BUCKETS 1\n" +
                "PROPERTIES (\n" +
                " \"replication_num\" = \"1\"\n" +
                ");");
        starRocksAssert.withTable("CREATE TABLE IF NOT EXISTS `test_uniq_tickets` (\n" +
                "  `ticket_id` int NULL,\n" +
                "  `note` varchar(100) NULL,\n" +
                "  `hours` bigint NULL\n" +
                ") ENGINE=OLAP\n" +
                "UNIQUE KEY(`ticket_id`)\n" +
                "DISTRIBUTED BY HASH(`ticket_id`) BUCKETS 1\n" +
                "PROPERTIES (\n" +
                " \"replication_num\" = \"1\"\n" +
                ");");
    }

    @Test
    public void testPreAggregationOffBelowAIProject() throws Exception {
        createTicketTables();

        String oldEndpoint = AIProviderTestUtil.chatProperty("endpoint");
        String oldModel = AIProviderTestUtil.chatProperty("model");
        String oldProtocol = AIProviderTestUtil.chatProperty("protocol");
        AIProviderTestUtil.setChatProperty("endpoint", "https://unit.test.example/v1/chat/completions");
        AIProviderTestUtil.setChatProperty("model", "unit-test-model");
        AIProviderTestUtil.setChatProperty("protocol", "openai");
        try {
            String aiOff = "PREAGGREGATION: OFF. Reason: Has AI function between aggregation and scan";

            assertContains(getFragmentPlan(
                    "select team, sum(hours) from test_agg_tickets where ai_filter(note, 'is urgent') group by team"),
                    aiOff);
            assertContains(getFragmentPlan(
                    "select sum(hours) from test_agg_tickets where ai_filter(note, 'is urgent')"), aiOff);
            assertContains(getFragmentPlan(
                    "select team, ticket_id, sum(hours) from test_agg_tickets where ai_filter(note, 'is urgent') " +
                            "group by team, ticket_id"), aiOff);
            assertContains(getFragmentPlan(
                    "select max(ticket_id) from test_uniq_tickets where ai_filter(note, 'is urgent')"), aiOff);
            assertContains(getFragmentPlan(
                    "select team, sum(hours) from test_agg_tickets where ai_filter(team, 'is infra') group by team"),
                    aiOff);
            assertContains(getFragmentPlan(
                    "select team, sum(hours) from test_agg_tickets where ai_complete(note) = 'urgent' group by team"),
                    aiOff);

            // An AI function above the aggregation runs on aggregated rows, so the scan can still pre-aggregate.
            assertContains(getFragmentPlan(
                    "select team, sum(hours) from test_agg_tickets group by team having ai_filter(team, 'is infra')"),
                    "PREAGGREGATION: ON");
        } finally {
            if (oldEndpoint.isEmpty()) {
                AIProviderTestUtil.clearDefaults();
            } else {
                AIProviderTestUtil.setChatProperty("endpoint", oldEndpoint);
                AIProviderTestUtil.setChatProperty("model", oldModel);
                AIProviderTestUtil.setChatProperty("protocol", oldProtocol);
            }
        }
    }

    @Test
    public void testPreAggregationOffBelowTableFunction() throws Exception {
        createTicketTables();

        String tfOff = "PREAGGREGATION: OFF. Reason: Has table function between aggregation and scan";

        assertContains(getFragmentPlan(
                "select team, sum(hours) from test_agg_tickets, unnest(split(note, ' ')) u " +
                        "where u.unnest = 'urgent:' group by team"), tfOff);
        assertContains(getFragmentPlan(
                "select team, sum(hours) from test_agg_tickets, unnest(split(note, ' ')) u group by team"), tfOff);
        assertContains(getFragmentPlan(
                "select max(ticket_id) from test_uniq_tickets, unnest(split(note, ' ')) u where u.unnest = 'urgent:'"),
                tfOff);

        // An aggregation below the table function still decides for the scan.
        assertContains(getFragmentPlan(
                "select u.w, sum(s) from (select team, sum(hours) s from test_agg_tickets group by team) t, " +
                        "unnest(split(team, ',')) u(w) group by u.w"), "PREAGGREGATION: ON");
    }

    @Test
    public void testPreAggregationWithPhysicalFilter() throws Exception {
        createTicketTables();

        String valuePredOff = "PREAGGREGATION: OFF. Reason: Predicates include the value column";
        String nonDetOff = "PREAGGREGATION: OFF. Reason: Predicates include non-deterministic function";

        boolean oldPredicateReuse = connectContext.getSessionVariable().isEnablePredicateExprReuse();
        connectContext.getSessionVariable().setEnablePredicateExprReuse(true);
        try {
            // PullUpScanPredicateRule pulls multi-column, subfield, and lambda predicates into a PhysicalFilter.
            String valueFilterPlan = getFragmentPlan(
                    "select team, sum(hours) from test_agg_tickets " +
                            "where concat(team, note) = 'opsurgent' group by team");
            assertContains(valueFilterPlan, "SELECT", valuePredOff);

            String subfieldFilterPlan = getFragmentPlan(
                    "select team, sum(hours) from test_agg_tickets " +
                            "where element_at(tags, 1) + ticket_id > 0 group by team");
            assertContains(subfieldFilterPlan, "SELECT", valuePredOff);

            String lambdaFilterPlan = getFragmentPlan(
                    "select team, sum(hours) from test_agg_tickets " +
                            "where array_sum(array_map(x -> x > 0, tags)) > 0 group by team");
            assertContains(lambdaFilterPlan, "SELECT", valuePredOff);

            // A pulled-up filter referencing only key columns can still pre-aggregate.
            String keyFilterPlan = getFragmentPlan(
                    "select team, sum(hours) from test_agg_tickets " +
                            "where concat(team, cast(ticket_id as varchar)) = 'ops1' group by team");
            assertContains(keyFilterPlan, "SELECT", "PREAGGREGATION: ON");

            // Non-deterministic predicates must not evaluate on pre-merged or unmerged row versions.
            assertContains(getFragmentPlan(
                    "select team, sum(hours) from test_agg_tickets where rand() > 0.5 group by team"), nonDetOff);
            assertContains(getFragmentPlan(
                    "select team, sum(hours) from (select team, hours, rand() as r from test_agg_tickets) t " +
                            "where r > 0.5 group by team"), nonDetOff);

            // A filter or non-deterministic join above an inner aggregation does not affect the inner scan.
            assertContains(getFragmentPlan(
                    "select team, s from (select team, sum(hours) s from test_agg_tickets group by team) t " +
                            "where concat(team, cast(s as varchar)) = 'ops5'"), "PREAGGREGATION: ON");
            String outerJoinPlan = getFragmentPlan(
                    "select a.team, sum(a.s) from (select team, sum(hours) s from test_agg_tickets group by team) a " +
                            "join test_uniq_tickets b on a.team = b.note and rand() > 0.5 group by a.team");
            assertContains(outerJoinPlan, "TABLE: test_agg_tickets\n     PREAGGREGATION: ON");

            // A PhysicalFilter kept above a join (blocked from pushdown by assert_true) migrates into join predicates.
            String filterAboveJoinKeyPlan = getFragmentPlan(
                    "select team, sum(hours) from (" +
                            "select a.team, a.hours, b.ticket_id as bid, assert_true(a.ticket_id > 0) as ok " +
                            "from test_agg_tickets a join test_uniq_tickets b on a.ticket_id = b.ticket_id" +
                            ") t where ok and concat(team, cast(bid as varchar)) = 'ops1' group by team");
            assertContains(filterAboveJoinKeyPlan, "SELECT", "HASH JOIN",
                    "TABLE: test_agg_tickets\n     PREAGGREGATION: ON");

            String filterAboveJoinValuePlan = getFragmentPlan(
                    "select team, sum(hours) from (" +
                            "select a.team, a.note, a.hours, b.ticket_id as bid, assert_true(a.ticket_id > 0) as ok " +
                            "from test_agg_tickets a join test_uniq_tickets b on a.ticket_id = b.ticket_id" +
                            ") t where ok and concat(note, cast(bid as varchar)) = 'urgent1' group by team");
            assertContains(filterAboveJoinValuePlan, "SELECT", "HASH JOIN",
                    "TABLE: test_agg_tickets\n     " + valuePredOff);
        } finally {
            connectContext.getSessionVariable().setEnablePredicateExprReuse(oldPredicateReuse);
        }
    }

    @Test
    public void testPreAggregationJoinAndCteBranchIsolation() throws Exception {
        createTicketTables();

        String joinOff = "PREAGGREGATION: OFF. Reason: Has can not pre-aggregation Join";
        String noneAggOff = "PREAGGREGATION: OFF. Reason: None aggregate function";

        boolean oldDisableJoinReorder = connectContext.getSessionVariable().isDisableJoinReorder();
        double oldCteReuseRatio = connectContext.getSessionVariable().getCboCTERuseRatio();
        connectContext.getSessionVariable().disableJoinReorder();
        connectContext.getSessionVariable().setCboCTERuseRatio(0);
        try {
            // Cross join below an outer equijoin on the right branch's value column: an aggregate in the
            // left branch must not clear inherited predicates or leak its aggregate context to the right scan.
            String crossBelowEquiUniqPlan = getFragmentPlan(
                    "select max(l.s) from (" +
                            "select sum(case when ticket_id > 0 then null else cast(0 as int) end) as s " +
                            "from test_agg_tickets" +
                            ") l cross join test_uniq_tickets r " +
                            "left join test_agg_tickets o on o.team = r.note");
            assertContains(crossBelowEquiUniqPlan, "NESTLOOP JOIN", "HASH JOIN",
                    "TABLE: test_uniq_tickets\n     " + joinOff);

            String crossBelowEquiAggPlan = getFragmentPlan(
                    "select max(l.s) from (" +
                            "select sum(case when ticket_id > 0 then null else cast(0 as int) end) as s " +
                            "from test_uniq_tickets" +
                            ") l cross join test_agg_tickets r " +
                            "left join test_uniq_tickets o on o.hours = r.hours");
            assertContains(crossBelowEquiAggPlan, "NESTLOOP JOIN", "HASH JOIN",
                    "TABLE: test_agg_tickets\n     " + joinOff);

            // Non-equi join below an outer equijoin on the right branch's value column.
            String nonEquiBelowEquiPlan = getFragmentPlan(
                    "select max(l.s) from (" +
                            "select sum(case when ticket_id > 0 then null else cast(0 as int) end) as s " +
                            "from test_agg_tickets" +
                            ") l left join test_uniq_tickets r on l.s < r.ticket_id " +
                            "left join test_agg_tickets o on o.team = r.note");
            assertContains(nonEquiBelowEquiPlan, "NESTLOOP JOIN", "HASH JOIN",
                    "TABLE: test_uniq_tickets\n     " + joinOff);

            // Direct cross join: an aggregate in the left branch must not turn pre-aggregation on for the right scan.
            String directCrossPlan = getFragmentPlan(
                    "select l.s, r.note from (" +
                            "select sum(case when ticket_id > 0 then null else cast(0 as int) end) as s " +
                            "from test_agg_tickets" +
                            ") l cross join test_uniq_tickets r");
            assertContains(directCrossPlan, "NESTLOOP JOIN",
                    "TABLE: test_agg_tickets\n     PREAGGREGATION: ON",
                    "TABLE: test_uniq_tickets\n     " + joinOff);

            // Equijoin whose outer aggregation spans both children disables both sides independently.
            String equiBothDisabledPlan = getFragmentPlan(
                    "select sum(l.s + r.hours) from (" +
                            "select sum(case when ticket_id > 0 then null else cast(0 as int) end) as s " +
                            "from test_agg_tickets" +
                            ") l left join test_uniq_tickets r on l.s = r.ticket_id");
            assertContains(equiBothDisabledPlan, "HASH JOIN",
                    "TABLE: test_agg_tickets\n     PREAGGREGATION: ON",
                    "TABLE: test_uniq_tickets\n     " + joinOff);

            // CTEAnchor: outer aggregation must not leak into a materialized CTE producer scan.
            String cteProducerPlan = getFragmentPlan(
                    "select sum(case when ticket_id > 0 then null else cast(0 as int) end) from (" +
                            "with c as (select ticket_id, note from test_uniq_tickets) " +
                            "select c1.ticket_id from c c1 left join c c2 on c1.note = c2.note" +
                            ") t");
            assertContains(cteProducerPlan, "MultiCastDataSinks",
                    "TABLE: test_uniq_tickets\n     " + noneAggOff);

            // CTEAnchor: an aggregate inside a materialized CTE producer must not clear outer value filters
            // protecting the consumer scan.
            String cteConsumerFilterPlan = getFragmentPlan(
                    "select team, sum(hours) from (" +
                            "with c as (" +
                            "select sum(case when ticket_id > 0 then null else cast(0 as int) end) as s " +
                            "from test_uniq_tickets" +
                            ") select a.team, a.note, a.hours, assert_true(a.ticket_id > 0) as ok " +
                            "from test_agg_tickets a " +
                            "left join c c1 on a.ticket_id = c1.s " +
                            "left join c c2 on a.ticket_id = c2.s" +
                            ") t where ok and concat(team, note) = 'opsurgent' group by team");
            assertContains(cteConsumerFilterPlan, "MultiCastDataSinks", "SELECT",
                    "TABLE: test_agg_tickets\n     PREAGGREGATION: OFF. Reason: Predicates include the value column");
        } finally {
            if (oldDisableJoinReorder) {
                connectContext.getSessionVariable().disableJoinReorder();
            } else {
                connectContext.getSessionVariable().enableJoinReorder();
            }
            connectContext.getSessionVariable().setCboCTERuseRatio(oldCteReuseRatio);
        }
    }
}
