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

// GROUP BY ALL groups by the non-aggregate select items. A window function among them is evaluated after the
// grouping, so the grouping keys are what it reads, not the window function itself.
public class GroupByAllWindowFunctionTest extends PlanTestBase {

    private void assertSamePlan(String groupByAll, String explicit) throws Exception {
        Assertions.assertEquals(getFragmentPlan(explicit), getFragmentPlan(groupByAll), groupByAll);
    }

    @Test
    public void testWindowFunctionInSelectList() throws Exception {
        assertSamePlan("select row_number() over (order by v2) from t0 group by all",
                "select row_number() over (order by v2) from t0 group by v2");
        assertSamePlan("select v1, sum(v3) over (partition by v2) from t0 group by all",
                "select v1, sum(v3) over (partition by v2) from t0 group by v1, v3, v2");
        assertSamePlan("select v1 + row_number() over (partition by v2 order by v3) from t0 group by all",
                "select v1 + row_number() over (partition by v2 order by v3) from t0 group by v1, v2, v3");
        // a window aggregate is not an aggregate of the grouping: the rest of the item and the window inputs are keys
        assertSamePlan("select v1 + sum(v2) over () from t0 group by all",
                "select v1 + sum(v2) over () from t0 group by v1, v2");
        assertSamePlan("select v1 + sum(v2) over (partition by v3) from t0 group by all",
                "select v1 + sum(v2) over (partition by v3) from t0 group by v1, v2, v3");
        // with an aggregate inside the window, the item is not a grouping key source, as before
        assertSamePlan("select v1, rank() over (order by sum(v3)) from t0 group by all",
                "select v1, rank() over (order by sum(v3)) from t0 group by v1");
    }

    @Test
    public void testTicketShape() throws Exception {
        getFragmentPlan("select row_number() over (order by v2) from t0 group by all " +
                "intersect (select max(v4) from t1 group by v5 having count(v5) > 0) order by 1 limit 5 offset 2");
    }
}
