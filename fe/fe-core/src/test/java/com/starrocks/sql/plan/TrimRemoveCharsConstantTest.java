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
 * The BE only runs trim/ltrim/rtrim with a constant second argument, so the planner rejects a second argument that
 * is still not constant in the final plan, instead of failing on every BE when the function is prepared. A column
 * of a derived table, CTE or view that projects a constant is replaced by that constant first and is accepted.
 */
public class TrimRemoveCharsConstantTest extends PlanTestBase {

    private void assertRejected(String sql, String fnName) {
        Exception e = Assertions.assertThrows(Exception.class, () -> getFragmentPlan(sql), sql);
        assertContains(e.getMessage(), "The second parameter of " + fnName + " must be a constant string");
    }

    @Test
    public void testNonConstantRemoveCharsIsRejected() {
        assertRejected("select trim(t1a, cast(t1c as varchar)) from test_all_type", "trim");
        assertRejected("select ltrim(t1a, cast(t1c as varchar)) from test_all_type", "ltrim");
        assertRejected("select rtrim(t1a, cast(t1c as varchar)) from test_all_type", "rtrim");
        assertRejected("select trim(t1a, space(t1c)) from test_all_type", "trim");
        assertRejected("select trim(t1a, concat(t1a, 'x')) from test_all_type", "trim");
        assertRejected("select trim(s, rm) from (select t1a s, cast(t1c as varchar) rm from test_all_type) t", "trim");
        assertRejected("with c as (select t1a s, t1a rm from test_all_type) select trim(s, rm) from c", "trim");
        assertRejected("select * from test_all_type where trim(t1a, cast(t1c as varchar)) = 'a'", "trim");
    }

    @Test
    public void testConstantRemoveCharsIsAccepted() throws Exception {
        assertContains(getFragmentPlan("select trim(t1a, 'x'), ltrim(t1a, 'xy'), rtrim(t1a, 'y') from test_all_type"),
                "trim(1: t1a, 'x')", "ltrim(1: t1a, 'xy')", "rtrim(1: t1a, 'y')");
        assertContains(getFragmentPlan("select trim(t1a, concat('x', '')) from test_all_type"), "trim(1: t1a, 'x')");
        getFragmentPlan("select trim(t1a), ltrim(t1a), rtrim(t1a) from test_all_type");
        getFragmentPlan("select trim(both 'x' from t1a), trim(leading 'x' from t1a), trim(trailing 'x' from t1a) " +
                "from test_all_type");
    }

    @Test
    public void testConstantProjectedThroughSubqueryIsAccepted() throws Exception {
        assertContains(getFragmentPlan("select trim(s, rm) from (select t1a s, 'x' rm from test_all_type) t"),
                "trim(1: t1a, 'x')");
        assertContains(getFragmentPlan("select trim(s, rm) from (select t1a s, concat('x', '') rm " +
                "from test_all_type) t"), "trim(1: t1a, 'x')");
        assertContains(getFragmentPlan("select ltrim(s, rm) from (select s, rm from " +
                "(select t1a s, 'x' rm from test_all_type) t1) t2"), "ltrim(1: t1a, 'x')");
        assertContains(getFragmentPlan("with c as (select t1a s, 'x' rm from test_all_type) " +
                "select rtrim(s, rm) from c"), "rtrim(1: t1a, 'x')");
    }
}
