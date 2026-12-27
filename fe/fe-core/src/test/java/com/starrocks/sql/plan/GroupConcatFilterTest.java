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

/**
 * RB-1116: an aggregate FILTER is turned into the _if combinator, but there is no group_concat_if, so
 * GROUP_CONCAT / STRING_AGG with FILTER (WHERE ...) always failed with "No matching function".
 */
public class GroupConcatFilterTest extends PlanTestBase {

    @Test
    public void testGroupConcatFilter() throws Exception {
        String plan = getFragmentPlan("select group_concat(v1) filter (where v2 > 1) from t0");
        assertContains(plan, "if(2: v2 > 1, 1: v1, NULL)");
        assertContains(plan, "group_concat(CAST(4: if AS VARCHAR), ',')");
        plan = getFragmentPlan("select string_agg(cast(v1 as varchar), '|') filter (where v2 > 1) from t0");
        assertContains(plan, "if(2: v2 > 1");
        assertContains(plan, "'|'");
        // with SEPARATOR, DISTINCT and ORDER BY: only the value is filtered
        plan = getFragmentPlan("select group_concat(distinct v1 order by v3 separator ';') " +
                "filter (where v2 > 1) from t0");
        assertContains(plan, "if(2: v2 > 1");
        assertContains(plan, "';'");
        assertNotContains(plan, "group_concat_if");
    }

    @Test
    public void testMultiValueGroupConcatFilterEvaluatesPredicateOnce() throws Exception {
        // a NULL in any value argument already drops the row, so only the first value is gated and a
        // non-deterministic predicate is evaluated once per row, not once per value
        String plan = getFragmentPlan("select group_concat(v1, v3) filter (where rand() < 0.5) from t0");
        assertContains(plan, "if(rand() < 0.5, 1: v1, NULL)");
        Assertions.assertEquals(1, plan.split("rand\\(\\)", -1).length - 1, plan);
    }
}
