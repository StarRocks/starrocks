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
 * NOT IN with a constant on one side and a correlated equality. There is no equality of NOT IN that can be the key of a
 * null aware anti join, planning failed with "must be eq-join".
 */
public class NotInConstantTest extends PlanTestBase {

    @Test
    public void testConstantIsCompared() throws Exception {
        String plan = getFragmentPlan("select * from t0 where 2 not in (select v5 from t1 where t1.v4 = t0.v1)");
        assertContains(plan, "join op: LEFT ANTI JOIN");
        assertContains(plan, "equal join conjunct: 1: v1 = 4: v4");
        assertContains(plan, "PREDICATES: (5: v5 = 2) OR (5: v5 = 2 IS NULL)");
    }

    @Test
    public void testConstantOfInnerQueryBlock() throws Exception {
        String plan = getFragmentPlan("select * from (select 2 c, v1 from t0) t " +
                "where c not in (select v5 from t1 where t1.v4 = t.v1)");
        assertContains(plan, "join op: LEFT ANTI JOIN");
        assertContains(plan, "v5 = 2 IS NULL");
    }

    @Test
    public void testSubqueryReturnsConstant() throws Exception {
        String plan = getFragmentPlan("select * from t0 where v2 not in (select 2 from t1 where t1.v4 = t0.v1)");
        assertContains(plan, "join op: LEFT ANTI JOIN");
        assertContains(plan, "equal join conjunct: 1: v1 = 4: v4");
        assertContains(plan, "other join predicates: (2: v2 = 2) OR (2: v2 = 2 IS NULL)");
    }

    @Test
    public void testNull() throws Exception {
        String plan = getFragmentPlan("select * from t0 where null not in (select v5 from t1 where t1.v4 = t0.v1)");
        assertContains(plan, "join op: LEFT ANTI JOIN");
        assertNotContains(plan, "v5");
    }

    @Test
    public void testConstantInTuple() throws Exception {
        // v2 = v5 is the null aware key, the comparison with the constant must accept NULL
        String plan = getFragmentPlan("select * from t0 where (v2, 2) not in " +
                "(select v5, v6 from t1 where t1.v4 = t0.v1)");
        assertContains(plan, "join op: NULL AWARE LEFT ANTI JOIN");
        assertContains(plan, "PREDICATES: (6: v6 = 2) OR (6: v6 = 2 IS NULL)");
        plan = getFragmentPlan("select * from t0 where (2, 3) not in (select v5, v6 from t1 where t1.v4 = t0.v1)");
        assertContains(plan, "join op: LEFT ANTI JOIN");
        assertContains(plan, "5: v5 = 2 IS NULL");
        assertContains(plan, "6: v6 = 3 IS NULL");
    }

    @Test
    public void testComparisonSimplifiedToConjunction() throws Exception {
        // TRUE = (v5 = 1 AND v6 = 1) is simplified to the conjunction, both conjuncts must accept NULL
        String plan = getFragmentPlan("select * from t0 where true not in " +
                "(select v5 = 1 and v6 = 1 from t1 where t1.v4 = t0.v1)");
        assertContains(plan, "join op: LEFT ANTI JOIN");
        assertContains(plan, "5: v5 = 1 IS NULL");
        assertContains(plan, "6: v6 = 1 IS NULL");
    }

    @Test
    public void testColumnsAreNotAffected() throws Exception {
        String plan = getFragmentPlan("select * from t0 where v2 not in (select v5 from t1 where t1.v4 = t0.v1)");
        assertContains(plan, "join op: NULL AWARE LEFT ANTI JOIN");
        assertContains(plan, "equal join conjunct: 2: v2 = 5: v5");
    }
}
