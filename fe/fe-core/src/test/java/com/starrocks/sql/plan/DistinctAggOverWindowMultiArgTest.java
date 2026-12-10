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

import com.starrocks.sql.common.StarRocksPlannerException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class DistinctAggOverWindowMultiArgTest extends PlanTestBase {

    // RB-1128: the distinct-aggregation-over-window rewrite asserted a single DISTINCT argument, so
    // COUNT(DISTINCT a, b) over an ordered window failed with an IllegalArgumentException ("Unknown error"). The
    // rewrite cannot be skipped (the BE does not evaluate DISTINCT for count / sum / avg over a window), so such a
    // window is rejected with a clear message.
    @Test
    public void testMultiArgCountDistinctOverOrderedWindow() {
        String[] sqls = {
                "select v1, count(distinct v1, v2) over (order by v1) from t0",
                "select v1, count(distinct v1, v2) over (partition by v3 order by v1) from t0",
                "select v1, count(distinct v1, v2) over " +
                        "(order by v1 range between unbounded preceding and current row) from t0",
                "select v1, count(distinct v1, v2) over (order by v1), count(distinct v2) over (order by v1) from t0",
        };
        for (String sql : sqls) {
            StarRocksPlannerException e =
                    Assertions.assertThrows(StarRocksPlannerException.class, () -> getFragmentPlan(sql), sql);
            assertContains(e.getMessage(), "count(DISTINCT ...) with more than one argument is not supported");
        }
    }

    @Test
    public void testMultiArgCountDistinctOverWholePartition() throws Exception {
        // rewritten to an aggregation joined back, which handles several arguments
        String plan = getFragmentPlan("select v1, count(distinct v1, v2) over (partition by v3) from t0");
        assertContains(plan, "count(if(");
        assertContains(plan, "equal join conjunct: 3: v3 <=> ");
        assertContains(getFragmentPlan("select v1, count(distinct v1, v2) over () from t0"), "count(if(");
    }

    @Test
    public void testSingleArgDistinctOverWindowStillRewritten() throws Exception {
        String plan = getFragmentPlan("select v1, count(distinct v2) over (order by v1) from t0");
        assertContains(plan, "fused_multi_distinct_count");
    }
}
