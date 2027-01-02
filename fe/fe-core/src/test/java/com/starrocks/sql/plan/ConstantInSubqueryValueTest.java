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

import org.junit.jupiter.api.Test;

public class ConstantInSubqueryValueTest extends PlanTestBase {

    // a constant on the left of an IN subquery used as a value (not a WHERE / HAVING conjunct) was rejected with
    // "Not support const value quantified comparison with a correlated subquery"
    @Test
    public void testConstantLeftSideOfInSubqueryAsValue() throws Exception {
        String plan = getFragmentPlan("select 1 in (select v4 from t1)");
        assertContains(plan, "countRows");
        assertContains(plan, "CASE WHEN");

        plan = getFragmentPlan("select v1, 2 not in (select v4 from t1) from t0");
        assertContains(plan, "NOT (CASE WHEN");

        plan = getFragmentPlan("select count(*) from t0 group by v1 having case when 1 = 1 then 3 in " +
                "(select v4 from t1) end");
        assertContains(plan, "countRows");

        plan = getFragmentPlan("select v1, 4 in (select v4 from t1 where t1.v5 = t0.v2) from t0");
        assertContains(plan, "countRows");
        assertContains(plan, "2: v2");
    }

    @Test
    public void testColumnLeftSideUnchanged() throws Exception {
        assertContains(getFragmentPlan("select v1, v2 in (select v4 from t1) from t0"), "countRows");
        assertContains(getFragmentPlan("select v1 from t0 where 1 in (select v4 from t1)"), "SEMI JOIN");
    }
}
