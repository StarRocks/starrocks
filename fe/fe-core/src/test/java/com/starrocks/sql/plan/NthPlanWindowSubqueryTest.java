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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * RB-1237: with cbo_use_nth_exec_plan set, a window whose PARTITION BY / ORDER BY holds a subquery failed with a
 * message-less IllegalStateException ("Unknown error"). When a required sort cannot be kept across a shuffle,
 * EnforceAndCostTask strips the output property of the group expression to an empty one and stacks the enforcers
 * on it, but only recorded the original property for the plan enumeration, so counting the plans reached a child
 * group without an entry for the stripped property.
 */
public class NthPlanWindowSubqueryTest extends PlanTestBase {

    @AfterEach
    public void resetNthPlan() {
        connectContext.getSessionVariable().setUseNthExecPlan(0);
    }

    private void assertEveryNthPlan(String sql) throws Exception {
        connectContext.getSessionVariable().setUseNthExecPlan(1);
        assertContains(getFragmentPlan(sql), "ANALYTIC");
        // later plans either exist or are rejected with the regular "can not extract" error
        for (int n = 2; n <= 4; n++) {
            connectContext.getSessionVariable().setUseNthExecPlan(n);
            try {
                assertContains(getFragmentPlan(sql), "ANALYTIC");
            } catch (StarRocksPlannerException e) {
                Assertions.assertTrue(e.getMessage().contains("can not extract the " + n + "th plan"), e.getMessage());
            }
        }
    }

    @Test
    public void testSubqueryInWindowPartitionBy() throws Exception {
        assertEveryNthPlan("select v1, sum(v1) over (partition by v1 in (select v4 from t1)) from t0");
    }

    @Test
    public void testSubqueryInWindowOrderBy() throws Exception {
        assertEveryNthPlan("select v1, sum(v1) over (order by v1 in (select v4 from t1)) from t0");
    }

    @Test
    public void testSubqueryInWindowOrderByUnderUnion() throws Exception {
        assertEveryNthPlan("select row_number() over (order by v1 in (select v4 from t1)) from t0 " +
                "union select v1 from t0");
    }
}
