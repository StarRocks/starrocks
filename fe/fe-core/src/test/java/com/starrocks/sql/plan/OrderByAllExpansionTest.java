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

// ORDER BY ALL is ORDER BY 1, ..., n over the select list, wherever a query's ORDER BY is: a SELECT, a set operation,
// a parenthesized query. In a window OVER clause or an aggregate function it has no meaning and is rejected by name,
// not through the placeholder the parser gives it.
public class OrderByAllExpansionTest extends PlanTestBase {

    private void assertSamePlan(String query, String ordinals) throws Exception {
        Assertions.assertEquals(getFragmentPlan(query + " order by " + ordinals),
                getFragmentPlan(query + " order by all"), query);
    }

    @Test
    public void testSelectListWithSubquery() throws Exception {
        assertSamePlan("select v1, (select max(v4) from t1) as m from t0", "1, 2");
        assertSamePlan("select v1 in (select v4 from t1 where v4 < 30) as hit from t0", "1");
        assertSamePlan("select v1, exists (select v4 from t1 where v4 = v1) as e from t0", "1, 2");
    }

    @Test
    public void testDistinctAggregate() throws Exception {
        assertSamePlan("select distinct count(v1) from t0 group by v2", "1");
        String plan = getFragmentPlan("select distinct count(v1) from t0 group by v2 order by all desc limit 5");
        assertContains(plan, "count DESC");
        // the same aggregate written out is an output column of the DISTINCT as well
        Assertions.assertEquals(plan,
                getFragmentPlan("select distinct count(v1) from t0 group by v2 order by count(v1) desc limit 5"));
        Exception e = Assertions.assertThrows(Exception.class,
                () -> getFragmentPlan("select distinct count(v1) from t0 group by v2 order by sum(v3)"));
        assertContains(e.getMessage(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list");
    }

    @Test
    public void testSetOperationAndParenthesizedQuery() throws Exception {
        assertSamePlan("select v1, v2 from t0 union all select v4, v5 from t1", "1, 2");
        assertSamePlan("select v1, v2 from t0 union select v4, v5 from t1", "1, 2");
        assertSamePlan("select v1, v2 from t0 intersect select v4, v5 from t1", "1, 2");
        assertSamePlan("select v1, v2 from t0 except select v4, v5 from t1", "1, 2");
        assertSamePlan("(select v1, v2 from t0)", "1, 2");
        Assertions.assertEquals(getFragmentPlan("(select v1, v2 from t0) order by 1 desc, 2 desc limit 3"),
                getFragmentPlan("(select v1, v2 from t0) order by all desc limit 3"));
        Exception e = Assertions.assertThrows(Exception.class,
                () -> getFragmentPlan("select v1 from t0 union all select v4 from t1 order by all, 1"));
        assertContains(e.getMessage(), "ORDER BY ALL cannot be used with other ORDER BY elements");
    }

    @Test
    public void testWindowAndAggregateFunction() {
        Exception e = Assertions.assertThrows(Exception.class,
                () -> getFragmentPlan("select v1, row_number() over (order by all) from t0"));
        assertContains(e.getMessage(), "ORDER BY ALL is not supported in the OVER clause of a window function");
        e = Assertions.assertThrows(Exception.class,
                () -> getFragmentPlan("select v1, rank() over (partition by v2 order by all desc) from t0"));
        assertContains(e.getMessage(), "ORDER BY ALL is not supported in the OVER clause of a window function");
        e = Assertions.assertThrows(Exception.class,
                () -> getFragmentPlan("select group_concat(v1 order by all) from t0"));
        assertContains(e.getMessage(), "ORDER BY ALL is not supported in the ORDER BY of group_concat");
        e = Assertions.assertThrows(Exception.class,
                () -> getFragmentPlan("select array_agg(v1 order by all) from t0"));
        assertContains(e.getMessage(), "ORDER BY ALL is not supported in the ORDER BY of array_agg");
    }
}
