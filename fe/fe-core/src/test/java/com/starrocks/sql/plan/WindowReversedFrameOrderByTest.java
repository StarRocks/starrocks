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

import com.starrocks.sql.common.LargeInPredicateException;
import org.junit.jupiter.api.Test;

public class WindowReversedFrameOrderByTest extends PlanTestBase {

    // A frame ending in UNBOUNDED FOLLOWING (and not starting at UNBOUNDED PRECEDING) is planned with the ORDER BY
    // reversed, which clones the ORDER BY expressions. The window planner looks the clones up in the expression
    // mapping built from the originals, so a clone has to keep the analyzed state: a subquery clone that was
    // re-parsed or lost its type was not found there (NullPointerException, ClassCastException or INVALID_TYPE).
    @Test
    public void testSubqueryInReversedOrderBy() throws Exception {
        String[] sqls = {
                "select v1, first_value(v2) over (order by (exists (select 1 from t1 where v4 > 1)), v1 " +
                        "rows between current row and unbounded following) from t0",
                "select v1, sum(v2) over (order by (v1 in (select v4 from t1)), v1 " +
                        "range between current row and unbounded following) from t0",
                "select sum(v1) over (order by (v2 = (select max(v4) from t1)) and (v1 / v3) " +
                        "rows between current row and unbounded following) from t0",
                "select sum(v1) over (partition by v3 order by (v2 = (select max(v4) from t1)) or (v1 + v1) desc " +
                        "nulls first rows between 1 preceding and unbounded following) from t0",
        };
        for (String sql : sqls) {
            assertContains(getFragmentPlan(sql), "ANALYTIC");
        }
        // first_value is flipped to last_value with the reversed ORDER BY
        assertContains(getFragmentPlan(sqls[0]), "last_value");
    }

    @Test
    public void testLargeInPredicateInReversedOrderBy() throws Exception {
        int threshold = connectContext.getSessionVariable().getLargeInPredicateThreshold();
        boolean enableLargeIn = connectContext.getSessionVariable().enableLargeInPredicate();
        connectContext.getSessionVariable().setLargeInPredicateThreshold(2);
        try {
            String[] sqls = {
                    "select v1, sum(v2) over (order by (v3 not in (1, 2)) " +
                            "rows between current row and unbounded following) from t0",
                    "select v1, sum(v2) over (order by (v3 not in (1, 2)) + 1 " +
                            "rows between current row and unbounded following) from t0",
                    "select sum(v1) over (order by (v3 in (1, 2)) + 1 " +
                            "rows between 1 preceding and unbounded following) from t0",
            };
            for (String sql : sqls) {
                String plan;
                try {
                    plan = getFragmentPlan(sql);
                } catch (LargeInPredicateException e) {
                    // the IN in a window ORDER BY is not turned into a join; StmtExecutor then plans the query
                    // again without the large IN optimization, as done here
                    connectContext.getSessionVariable().setEnableLargeInPredicate(false);
                    try {
                        plan = getFragmentPlan(sql);
                    } finally {
                        connectContext.getSessionVariable().setEnableLargeInPredicate(enableLargeIn);
                    }
                }
                assertContains(plan, "ANALYTIC");
            }
        } finally {
            connectContext.getSessionVariable().setLargeInPredicateThreshold(threshold);
        }
    }
}
