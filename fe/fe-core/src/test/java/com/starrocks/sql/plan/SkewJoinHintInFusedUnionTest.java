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

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Common-plan extraction fuses UNION ALL branches with the same shape. The fused join copied the skew hint of the
 * first branch with its old skew column, so the skew rewrite could no longer find it ("Can't find skew column"),
 * and a hint on any later branch was silently dropped.
 */
public class SkewJoinHintInFusedUnionTest extends PlanTestBase {

    private static final String SKEW1 = "select count(*) from t0 a join [skew|a.v1(1)] t0 b on a.v1 = b.v1";
    private static final String SKEW2 = "select count(*) from t0 a join [skew|a.v1(2)] t0 b on a.v1 = b.v1";
    private static final String PLAIN = "select count(*) from t0 a join t0 b on a.v1 = b.v1";

    private static boolean extractCommonPlan;

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        extractCommonPlan = connectContext.getSessionVariable().isCboExtractCommonPlan();
        connectContext.getSessionVariable().setCboExtractCommonPlan(true);
    }

    @AfterAll
    public static void afterClass() {
        connectContext.getSessionVariable().setCboExtractCommonPlan(extractCommonPlan);
    }

    @Test
    public void testSameSkewHintInBothBranches() throws Exception {
        String plan = getFragmentPlan(SKEW1 + " union all " + SKEW1);
        assertContains(plan, "rand_col");
        plan = getFragmentPlan("select * from (" + SKEW1 + ") x union all select * from (" + SKEW1 + ") y");
        assertContains(plan, "rand_col");
    }

    @Test
    public void testDifferentHintsAreNotFused() throws Exception {
        // every hinted branch keeps its salting, the unhinted one has none
        String plan = getFragmentPlan(SKEW1 + " union all " + SKEW2);
        assertContains(plan, "rand_col");
        plan = getFragmentPlan(SKEW1 + " union all " + PLAIN);
        assertContains(plan, "rand_col");
        plan = getFragmentPlan(PLAIN + " union all " + SKEW1);
        assertContains(plan, "rand_col");
    }

    @Test
    public void testUnhintedBranchesAreStillFused() throws Exception {
        String plan = getFragmentPlan(PLAIN + " union all " + PLAIN);
        assertNotContains(plan, "rand_col");
    }
}
