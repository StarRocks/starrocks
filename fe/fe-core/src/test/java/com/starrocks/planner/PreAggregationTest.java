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
}
