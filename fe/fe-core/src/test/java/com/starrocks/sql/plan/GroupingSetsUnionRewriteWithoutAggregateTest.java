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

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * With enable_rewrite_groupingsets_to_union_all, every grouping set becomes its own aggregation. For the empty
 * grouping set of a ROLLUP / CUBE without aggregate functions that aggregation had neither keys nor aggregations and
 * PruneAggregateColumnsRule failed with a message-less IllegalStateException ("Unknown error").
 */
public class GroupingSetsUnionRewriteWithoutAggregateTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        connectContext.getSessionVariable().setEnableRewriteGroupingSetsToUnionAll(true);
    }

    @AfterAll
    public static void afterClass() {
        connectContext.getSessionVariable().setEnableRewriteGroupingSetsToUnionAll(false);
    }

    @Test
    public void testEmptyGroupingSetWithoutAggregate() throws Exception {
        String[] sqls = {
                "SELECT row_number() OVER (ORDER BY v1) FROM t0 GROUP BY ROLLUP (v1, v2)",
                "SELECT v1 FROM t0 GROUP BY ROLLUP (v1, v2)",
                "SELECT v1, v2 FROM t0 GROUP BY CUBE (v1, v2)",
                "SELECT v1 FROM t0 GROUP BY ROLLUP (v1)",
                "SELECT v1, grouping(v1) FROM t0 GROUP BY GROUPING SETS ((v1), ())",
        };
        for (String sql : sqls) {
            assertContains(getFragmentPlan(sql), "REPEAT_NODE");
        }
    }

    @Test
    public void testRewriteStillApplies() throws Exception {
        // no empty grouping set
        assertContains(getFragmentPlan("SELECT v1, v2 FROM t0 GROUP BY GROUPING SETS ((v1, v2), (v1), (v2))"),
                "MultiCastDataSinks");
        // an aggregate function
        assertContains(getFragmentPlan("SELECT v1, sum(v2) FROM t0 GROUP BY ROLLUP (v1, v2)"),
                "MultiCastDataSinks");
    }
}
