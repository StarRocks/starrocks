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

import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class EliminateImpliedSemiJoinTest extends TPCDS1TTestBase {
    private static final String WITH = "with c as (select a.ws_order_number k, a.ws_item_sk i, b.ws_warehouse_sk w2 " +
            "from web_sales a, web_sales b " +
            "where a.ws_order_number = b.ws_order_number and a.ws_warehouse_sk <> b.ws_warehouse_sk) ";
    private static final String FACT = "select count(ws_net_profit) from web_sales f where ";
    private static final String IN_CTE = "f.ws_order_number in (select k from c) ";
    private static final String IN_JOIN =
            "f.ws_order_number in (select wr_order_number from web_returns, c where wr_order_number = k) ";

    private String plan(String sql, boolean enable) throws Exception {
        connectContext.getSessionVariable().setEnableEliminateImpliedSemiJoin(enable);
        try {
            String plan = getFragmentPlan(sql);
            Assertions.assertTrue(plan.contains("PLAN FRAGMENT 0"), plan);
            return plan;
        } finally {
            connectContext.getSessionVariable().setEnableEliminateImpliedSemiJoin(true);
        }
    }

    private void assertFires(String sql, int scans) throws Exception {
        String plan = plan(sql, true);
        Assertions.assertEquals(scans, StringUtils.countMatches(plan, "TABLE: web_sales"), plan);
        Assertions.assertFalse(plan.contains("MultiCastDataSinks"), plan);
        Assertions.assertNotEquals(plan(sql, false), plan);
    }

    private void assertNotFires(String sql) throws Exception {
        Assertions.assertEquals(plan(sql, false), plan(sql, true), sql);
    }

    @Test
    public void testFires() throws Exception {
        assertFires(Q95, 3);
        assertFires(WITH + FACT + IN_CTE + "and " + IN_JOIN, 3);
        assertFires(WITH + FACT + IN_JOIN + "and " + IN_CTE, 3);
        // the implying reference may have more predicates
        assertFires(WITH + FACT + IN_CTE + "and f.ws_order_number in " +
                "(select wr_order_number from web_returns, c where wr_order_number = k and i > 10)", 3);
        // the CTE has no join
        assertFires("with c as (select ws_order_number k from web_sales where ws_quantity > 50) " +
                FACT + IN_CTE + "and " + IN_JOIN, 2);
    }

    @Test
    public void testNotImplied() throws Exception {
        // different columns
        assertNotFires(WITH + FACT + "f.ws_item_sk in (select k from c) and " + IN_JOIN);
        assertNotFires(WITH + FACT + "f.ws_order_number in (select i from c) and " + IN_JOIN);
        // the join does not make the output equal to the CTE's key
        assertNotFires(WITH + FACT + IN_CTE + "and f.ws_order_number in " +
                "(select wr_order_number from web_returns, c where wr_item_sk = i)");
        // the implied reference has an extra predicate
        assertNotFires(WITH + FACT + "f.ws_order_number in (select k from c where i > 10) and " + IN_JOIN);
        // anti join
        assertNotFires(WITH + FACT + IN_CTE + "and not exists (select 1 from web_returns, c " +
                "where wr_order_number = k and k = f.ws_order_number)");
        // an outer join keeps rows without a match in the CTE
        assertNotFires(WITH + FACT + IN_CTE + "and f.ws_order_number in " +
                "(select wr_order_number from web_returns left join c on wr_order_number = k)");
    }

    @Test
    public void testKeepSharedOrInnerJoin() throws Exception {
        // a third reference
        assertNotFires(WITH + FACT + IN_CTE + "and " + IN_JOIN + "and f.ws_item_sk in (select i from c)");
        // both sides of the CTE's join are read, so the join cannot become a semi join
        assertNotFires(WITH + FACT + IN_CTE + "and f.ws_order_number in " +
                "(select wr_order_number from web_returns, c where wr_order_number = k and wr_returning_cdemo_sk > w2 + i)");
        // duplicates matter below an aggregation or a limit
        assertNotFires(WITH + FACT + IN_CTE + "and f.ws_order_number in " +
                "(select k from (select k, count(*) n from c group by k) t where n > 5)");
        assertNotFires(WITH + FACT + IN_CTE + "and f.ws_order_number in (select k from (select k from c limit 10) t)");
    }

    @Test
    public void testKeepInnerJoinWithBroadcastOutputSide() throws Exception {
        // The CTE outputs the small side of its join: the inner join broadcasts it, a semi join would shuffle web_sales.
        String sql = "with c as (select w_warehouse_sk k from warehouse, web_sales where w_warehouse_sk = ws_warehouse_sk) " +
                "select count(inv_quantity_on_hand) from inventory f where f.inv_warehouse_sk in (select k from c) " +
                "and f.inv_warehouse_sk in (select cs_warehouse_sk from catalog_sales, c where cs_warehouse_sk = k)";
        assertNotFires(sql);
        long limit = connectContext.getSessionVariable().getBroadcastRowCountLimit();
        connectContext.getSessionVariable().setBroadcastRowCountLimit(Long.MAX_VALUE);
        try {
            assertFires(sql, 1);
        } finally {
            connectContext.getSessionVariable().setBroadcastRowCountLimit(limit);
        }
    }

    @Test
    public void testInnerJoinToSemiDisabled() throws Exception {
        connectContext.getSessionVariable().setEnableInnerJoinToSemi(false);
        try {
            assertNotFires(WITH + FACT + IN_CTE + "and " + IN_JOIN);
        } finally {
            connectContext.getSessionVariable().setEnableInnerJoinToSemi(true);
        }
    }
}
