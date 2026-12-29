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

public class ConcatArraySubqueryTest extends PlanTestBase {

    // concat() (or ||) with an array argument is rewritten to array_concat() and wraps the other
    // arguments into arrays. The wrapping cloned them, and the clone of a subquery is re-parsed and never analyzed,
    // so a subquery argument failed with "Unknown error" or a NullPointerException.
    @Test
    public void testConcatSubqueryWithArray() throws Exception {
        String[] sqls = {
                "select concat((select max(v1) from t0), [1])",
                "select concat([1], (select max(v1) from t0))",
                "select concat(exists (select 1 from t0), [1])",
                "select concat(v2, (select max(v4) from t1), [3]) from t0",
                // Under PIPES_AS_CONCAT, || is concat: the EXISTS over VALUES lost its scope in the clone
                "select concat(case exists (select * from (values (127, 7), (0, 3)) as a1(c1, c2)) when false " +
                        "then 1 end, array_map(x -> x + 1, [v1])) from t0",
        };
        for (String sql : sqls) {
            String plan = getFragmentPlan(sql);
            assertContains(plan, "array_concat");
        }
    }

    @Test
    public void testConcatColumnWithArray() throws Exception {
        assertContains(getFragmentPlan("select concat(v1, [1, 2]) from t0"), "array_concat([1: v1], [1,2])");
    }
}
