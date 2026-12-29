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

public class InListWithSubqueryOperandTest extends PlanTestBase {

    // a literal IN list whose left operand holds a scalar subquery / EXISTS was rejected with
    // "In Predicate only support literal expression list"
    @Test
    public void testSubqueryInLeftOperandOfLiteralInList() throws Exception {
        String plan = getFragmentPlan("select (v1 = (select max(v4) from t1)) in (1, 0) from t0");
        assertContains(plan, "CROSS JOIN");
        assertContains(plan, "CAST(1: v1 = 7: max AS TINYINT) IN (1, 0)");

        plan = getFragmentPlan("select v1 from t0 where (v2 + (select max(v4) from t1)) not in (1, 2, 3)");
        assertContains(plan, "NOT IN (1, 2, 3)");

        plan = getFragmentPlan("select exists (select v4 from t1 where v5 = v2) in (true, false) from t0");
        assertContains(plan, "IN (TRUE, FALSE)");

        plan = getFragmentPlan("select v1 from t0 where v1 in (abs((select max(v4) from t1)))");
        assertContains(plan, "abs(7: max)");
    }

    @Test
    public void testSubqueryInsideInListStillRejected() {
        Exception e = Assertions.assertThrows(Exception.class,
                () -> getFragmentPlan("select v1 from t0 where v2 in ((select v4 from t1), 2)"));
        assertContains(e.getMessage(), "In Predicate only support literal expression list");
        e = Assertions.assertThrows(Exception.class,
                () -> getFragmentPlan("select v1 from t0 where (select max(v4) from t1) in (select v5 from t1)"));
        assertContains(e.getMessage(), "Subquery in left-side child of in-predicate is not supported");
    }
}
