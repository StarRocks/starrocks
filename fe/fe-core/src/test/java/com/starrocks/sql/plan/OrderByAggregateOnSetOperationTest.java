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
 * The ORDER BY of a set operation or of a parenthesized query sorts rows that are already produced, so it cannot
 * hold an aggregate, a window function or a subquery. They used to pass the analyzer and fail later with a BE
 * "operator not supported" error, a ClassCastException, an IndexOutOfBoundsException or "slot type shouldn't be
 * invalid".
 */
public class OrderByAggregateOnSetOperationTest extends PlanTestBase {

    @Test
    public void testAggregateInOrderByIsRejected() {
        String[] sqls = {
                "SELECT v1 FROM t0 UNION SELECT v2 FROM t0 ORDER BY sum(v1)",
                "SELECT v1 FROM t0 UNION ALL SELECT v2 FROM t0 ORDER BY count(*)",
                "SELECT v1 FROM t0 INTERSECT SELECT v2 FROM t0 ORDER BY max(v1) + 1",
                "SELECT v1 FROM t0 EXCEPT SELECT v2 FROM t0 ORDER BY v1, min(v1) DESC",
                "(SELECT v1 FROM t0) ORDER BY sum(v1)",
                "(SELECT v1 FROM t0) ORDER BY count(*)",
                "SELECT * FROM ((SELECT v1 FROM t0) ORDER BY sum(v1) LIMIT 1) t",
        };
        for (String sql : sqls) {
            Exception e = Assertions.assertThrows(Exception.class, () -> getFragmentPlan(sql), sql);
            Assertions.assertTrue(e.getMessage().contains("ORDER BY clause cannot contain aggregations"),
                    sql + " -> " + e.getMessage());
        }
    }

    @Test
    public void testWindowFunctionOrSubqueryInOrderByIsRejected() {
        String[][] cases = {
                {"SELECT v1 FROM t0 UNION ALL SELECT v2 FROM t0 ORDER BY row_number() OVER (ORDER BY v1)",
                        "ORDER BY clause cannot contain window function"},
                {"(SELECT v1 FROM t0) ORDER BY sum(v1) OVER ()", "ORDER BY clause cannot contain window function"},
                {"SELECT v1 FROM t0 UNION SELECT v2 FROM t0 ORDER BY v1 = (SELECT max(v3) FROM t0)",
                        "ORDER BY clause cannot contain subquery"},
                {"(SELECT v1 FROM t0) ORDER BY v1 IN (SELECT v3 FROM t0)", "ORDER BY clause cannot contain subquery"},
        };
        for (String[] c : cases) {
            Exception e = Assertions.assertThrows(Exception.class, () -> getFragmentPlan(c[0]), c[0]);
            Assertions.assertTrue(e.getMessage().contains(c[1]), c[0] + " -> " + e.getMessage());
        }
    }

    @Test
    public void testNonAggregateOrderByStillWorks() throws Exception {
        assertContains(getFragmentPlan("SELECT v1 FROM t0 UNION ALL SELECT v2 FROM t0 ORDER BY v1 + 1"),
                "order by:");
        assertContains(getFragmentPlan("SELECT v1 FROM t0 UNION ALL SELECT v2 FROM t0 ORDER BY 1 DESC"),
                "order by:");
        // aggregates and window functions of a nested query are already computed below this ORDER BY
        assertContains(getFragmentPlan("(SELECT sum(v1) AS s FROM t0) ORDER BY s"), "sum(1: v1)");
        assertContains(getFragmentPlan("(SELECT v1, row_number() OVER (ORDER BY v2) AS rn FROM t0) ORDER BY rn"),
                "ANALYTIC");
    }
}
