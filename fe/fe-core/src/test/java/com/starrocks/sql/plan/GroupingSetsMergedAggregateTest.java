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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * An aggregation above GROUPING SETS can be merged with the one that computes them (MergeTwoAggRule). What is left
 * no longer groups by GROUPING_ID, so a group can have rows of several grouping sets, and the sets must not be
 * computed one by one and put together by UNION ALL.
 */
public class GroupingSetsMergedAggregateTest extends PlanTestBase {
    private static final String[] MERGED = {
            "select a, sum(x) from (select v1 a, v2, sum(v3) x from t0 group by cube(v1, v2)) t group by a",
            "select a, min(a) from (select v1 a, v2, max(v3) x from t0 group by cube(v1, v2)) t group by a",
            "select a, max(x) from (select v1 a, v2, max(v3) x from t0 group by rollup(v1, v2, v3)) t group by a",
    };
    private static final String KEPT =
            "select v1, v2, sum(v3) from t0 group by cube(v1, v2)";

    @AfterEach
    public void resetVariables() {
        connectContext.getSessionVariable().setEnableRewriteGroupingSetsToUnionAll(false);
        connectContext.getSessionVariable().setCboPushDownGroupingSet(true);
    }

    @Test
    public void testPushDownGroupingSets() throws Exception {
        connectContext.getSessionVariable().setCboPushDownGroupingSet(true);
        for (String sql : MERGED) {
            String plan = getFragmentPlan(sql);
            assertContains(plan, "REPEAT_NODE");
            assertNotContains(plan, "UNION");
        }
        assertContains(getFragmentPlan(KEPT), "UNION");
    }

    @Test
    public void testRewriteGroupingSetsToUnionAll() throws Exception {
        connectContext.getSessionVariable().setCboPushDownGroupingSet(false);
        connectContext.getSessionVariable().setEnableRewriteGroupingSetsToUnionAll(true);
        for (String sql : MERGED) {
            String plan = getFragmentPlan(sql);
            assertContains(plan, "REPEAT_NODE");
            assertNotContains(plan, "UNION");
        }
        assertContains(getFragmentPlan(KEPT), "UNION");
    }
}
