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

/**
 * PushDownAggFunPredicateRule turns HAVING max(x) = c (or min, and the range forms) into a filter on x
 * below the aggregate. When c itself reads an aggregate output (HAVING max(x) = max(x)), the pushed-down filter
 * referenced a column the aggregate input does not produce, and PruneScanColumnRule failed with a bare
 * NullPointerException ("Unknown error").
 */
public class AggFunPredicateSelfReferenceTest extends PlanTestBase {

    @Test
    public void testHavingComparesAggregateWithAggregate() throws Exception {
        String[] sqls = {
                "select v1, max(v2) from t0 group by v1 having max(v2) = max(v2)",
                "select v1, max(v2) from t0 group by v1 having cast(max(v2) as int) = max(v2)",
                "select v1, max(v2) from t0 group by v1 having max(v2) between max(v2) and max(v2)",
                "select v1, min(v2) from t0 group by v1 having min(v2) <= min(v2) + 1",
                "select (select max(v2) from t0 group by v1 having cast(max(v2) as int) = max(v2) limit 1)",
                "select map{v1: (select max(v2) from t0 group by v1 having cast(max(v2) as int) = max(v2) limit 1)} " +
                        "from t0",
        };
        for (String sql : sqls) {
            String plan = getFragmentPlan(sql);
            assertNotContains(plan, "PREDICATES: 2: v2");
        }
    }

    @Test
    public void testHavingAggregateWithConstantOrGroupKeyStillPushedDown() throws Exception {
        assertContains(getFragmentPlan("select v1, max(v2) from t0 group by v1 having max(v2) = 2"),
                "PREDICATES: 2: v2 >= 2");
        assertContains(getFragmentPlan("select v1, max(v2) from t0 group by v1 having max(v2) = v1"),
                "PREDICATES: 2: v2 >= 1: v1");
    }
}
