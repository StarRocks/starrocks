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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class CTESemiJoinReductionTest extends TPCDS1TTestBase {
    // the shape of TPC-DS Q59: a weekly aggregation read for two disjoint periods
    private static final String AGG = "select d_week_seq k, ss_store_sk s, sum(ss_sales_price) v " +
            "from store_sales join date_dim on d_date_sk = ss_sold_date_sk group by 1, 2";
    private static final String WITH = "with w as (" + AGG + ") ";
    private static final String D1 = "(select * from date_dim where d_month_seq between 1212 and 1223)";
    private static final String D2 = "(select * from date_dim where d_month_seq between 1224 and 1235)";
    private static final String Y = "(select w.k, w.s, w.v from w join " + D1 + " d on d.d_week_seq = w.k)";
    private static final String X = "(select w.k, w.s, w.v from w join " + D2 + " d on d.d_week_seq = w.k)";
    private static final String TAIL = " on y.s = x.s and y.k = x.k - 52";

    private String plan(String sql, boolean enable) throws Exception {
        connectContext.getSessionVariable().setEnableCteSemiJoinReduction(enable);
        connectContext.getSessionVariable().setEnableOptimizerRuleDebug(true);
        try {
            String plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains("PLAN FRAGMENT 0"), plan);
            return plan;
        } finally {
            connectContext.getSessionVariable().setEnableCteSemiJoinReduction(true);
            connectContext.getSessionVariable().setEnableOptimizerRuleDebug(false);
        }
    }

    private void assertFires(String sql) throws Exception {
        Assertions.assertFalse(plan(sql, false).contains("LEFT SEMI JOIN"), sql);
        String plan = plan(sql, true);
        Assertions.assertTrue(plan.contains("LEFT SEMI JOIN"), plan);
        Assertions.assertTrue(plan.contains("MultiCastDataSinks"), plan);
    }

    private void assertNotFires(String sql) throws Exception {
        Assertions.assertEquals(plan(sql, false), plan(sql, true), sql);
    }

    @Test
    public void testTpcds() throws Exception {
        assertFires(Q59);
        // the fact tables are pre-aggregated to fewer rows than date_dim has, so no filter would reach their scans
        assertNotFires(Q02);
    }

    @Test
    public void testFires() throws Exception {
        assertFires(WITH + "select y.k, y.v, x.v from " + Y + " y join " + X + " x" + TAIL);
        // the filtering table on the left of the join
        assertFires(WITH + "select y.k, y.v, x.v from (select w.k, w.s, w.v from " + D1 +
                " d join w on d.d_week_seq = w.k) y join " + X + " x" + TAIL);
        // an outer join that preserves the consumer is crossed, HAVING stays on the aggregation
        assertFires("with w as (" + AGG + " having sum(ss_sales_price) > 10) " +
                "select y.k, y.v, x.v from (select w.k, w.s, w.v from w left join store on s_store_sk = w.s join " +
                D1 + " d on d.d_week_seq = w.k) y join " + X + " x" + TAIL);
        // the key column is renamed by a project of the producer
        assertFires("with w as (select k, s, v + 1 v from (" + AGG + ") t) " +
                "select y.k, y.v, x.v from " + Y + " y join " + X + " x" + TAIL);
    }

    // with the week as the only group key the fact side can be pre-aggregated to one row per day
    @Test
    public void testPreAggregatedFactSide() throws Exception {
        String agg = "select d_week_seq k, sum(ss_sales_price) v from store_sales join %s on d_date_sk = ss_sold_date_sk " +
                "group by 1";
        String query = " select y.k, y.v, x.v from (select w.k, w.v from w join " + D1 + " d on d.d_week_seq = w.k) y " +
                "join (select w.k, w.v from w join " + D2 + " d on d.d_week_seq = w.k) x on y.k = x.k - 52";
        // more days in date_dim than in store_sales: the fact side is the build side
        assertNotFires("with w as (" + String.format(agg, "date_dim") + ")" + query);
        // fewer days left in date_dim than in store_sales: date_dim is the build side and filters the scan
        assertFires("with w as (" + String.format(agg,
                "(select * from date_dim where d_year between 1998 and 2002) dt") + ")" + query);
    }

    // the key set is a second read of the filtering table, so its size counts, not the few rows its filter leaves
    @Test
    public void testLargeFilteringTable() throws Exception {
        String query = "with w as (select wr_item_sk k, sum(wr_return_amt) v from web_returns group by 1) " +
                "select y.k, y.v, x.v from (select w.k, w.v from w join %s) y join (select w.k, w.v from w join %s) x " +
                "on y.k = x.k + 1";
        assertFires(String.format(query, "item on i_item_sk = w.k and i_manufact_id = 5",
                "item on i_item_sk = w.k and i_manufact_id = 6"));
        assertNotFires(String.format(query, "store_sales on ss_item_sk = w.k and ss_ticket_number = 5",
                "store_sales on ss_item_sk = w.k and ss_ticket_number = 6"));
    }

    // the hint keeps store_sales on the build side, where no runtime filter reaches it
    @Test
    public void testJoinHint() throws Exception {
        String query = "with w as (select d_week_seq k, ss_store_sk s, sum(ss_sales_price) v from %s " +
                "on d_date_sk = ss_sold_date_sk group by 1, 2) select y.k, y.v, x.v from " + Y + " y join " + X + " x" + TAIL;
        assertFires(String.format(query, "date_dim join store_sales"));
        assertFires(String.format(query, "store_sales join [shuffle] date_dim"));
        assertNotFires(String.format(query, "date_dim join [shuffle] store_sales"));
    }

    @Test
    public void testNotFires() throws Exception {
        // one consumer needs every key
        assertNotFires(WITH + "select y.k, y.v, x.v from " + Y + " y join w x" + TAIL);
        // the filtering join does not drop consumer rows
        assertNotFires(WITH + "select y.k, y.v, x.v from (select w.k, w.s, w.v, d.d_date_sk from w left join " + D1 +
                " d on d.d_week_seq = w.k) y join " + X + " x" + TAIL + " where y.d_date_sk is null or y.v > 0");
        // the filtering tables keep every key
        assertNotFires(WITH + "select y.k, y.v, x.v from (select w.k, w.s, w.v from w join date_dim d " +
                "on d.d_week_seq = w.k) y join (select w.k, w.s, w.v from w join date_dim d on d.d_week_seq = w.k) x" + TAIL);
        // the consumers are filtered on different keys
        assertNotFires(WITH + "select y.k, y.v, x.v from " + Y + " y join (select w.k, w.s, w.v from w " +
                "join (select * from store where s_store_name = 'a') t on t.s_store_sk = w.s) x" + TAIL);
        // the join key is an aggregated value
        assertNotFires("with w as (select ss_store_sk s, max(d_week_seq) k, sum(ss_sales_price) v from store_sales " +
                "join date_dim on d_date_sk = ss_sold_date_sk group by 1) " +
                "select y.k, y.v, x.v from " + Y + " y join " + X + " x" + TAIL);
        // grouping sets
        assertNotFires("with w as (select d_week_seq k, ss_store_sk s, sum(ss_sales_price) v from store_sales " +
                "join date_dim on d_date_sk = ss_sold_date_sk group by rollup(d_week_seq, ss_store_sk)) " +
                "select y.k, y.v, x.v from " + Y + " y join " + X + " x" + TAIL);
        // a limit picks its rows before the new filter would: in the producer, and above a consumer
        assertNotFires("with w as (" + AGG + " limit 100) " +
                "select y.k, y.v, x.v from " + Y + " y join " + X + " x" + TAIL);
        assertNotFires(WITH + "select y.k, y.v, x.v from (select t.k, t.s, t.v from (select * from w limit 100) t join " +
                D1 + " d on d.d_week_seq = t.k) y join " + X + " x" + TAIL);
        // a window above a consumer sees rows the filter would remove
        assertNotFires(WITH + "select y.k, y.v, x.v from (select t.k, t.s, t.v from " +
                "(select k, s, sum(v) over (partition by s) v from w) t join " + D1 + " d on d.d_week_seq = t.k) y join " +
                X + " x" + TAIL);
        // null-safe equality matches NULL keys
        assertNotFires(WITH + "select y.k, y.v, x.v from (select w.k, w.s, w.v from w join " + D1 +
                " d on d.d_week_seq <=> w.k) y join " + X + " x" + TAIL);
        // non-deterministic filter on a filtering table
        assertNotFires(WITH + "select y.k, y.v, x.v from (select w.k, w.s, w.v from w join (select * from date_dim " +
                "where d_month_seq between 1212 and 1223 and rand() > 0.5) d on d.d_week_seq = w.k) y join " +
                X + " x" + TAIL);
        // string keys may be dictionary encoded on one side only
        assertNotFires("with w as (select d_day_name k, ss_store_sk s, sum(ss_sales_price) v from store_sales " +
                "join date_dim on d_date_sk = ss_sold_date_sk group by 1, 2) " +
                "select y.s, y.v, x.v from (select w.* from w join " + D1 + " d on d.d_day_name = w.k) y " +
                "join (select w.* from w join " + D2 + " d on d.d_day_name = w.k) x on y.s = x.s");
        // the producer reads too little
        assertNotFires("with w as (select d_week_seq k, d_year s, count(*) v from date_dim group by 1, 2) " +
                "select y.k, y.v, x.v from " + Y + " y join " + X + " x" + TAIL);
    }
}
