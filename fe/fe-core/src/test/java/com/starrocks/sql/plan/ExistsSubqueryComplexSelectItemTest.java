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
 * EXISTS only tests whether its subquery returns a row, so the type of the subquery's first select item (an
 * ARRAY, MAP or BITMAP column) must not make the predicate invalid.
 */
public class ExistsSubqueryComplexSelectItemTest extends PlanTestBase {

    @Test
    public void testUncorrelatedExistsOnComplexColumn() throws Exception {
        String plan = getFragmentPlan("select v1 from t0 where exists (select v3 from tarray)");
        assertContains(plan, "TABLE: tarray");
        plan = getFragmentPlan("select v1 from t0 where not exists (select v3 from tmap)");
        assertContains(plan, "TABLE: tmap");
    }

    @Test
    public void testCorrelatedExistsOnComplexColumn() throws Exception {
        String plan = getFragmentPlan("select v1 from t0 where exists (select v3 from tarray where tarray.v1 = t0.v1)");
        assertContains(plan, "LEFT SEMI JOIN");
        plan = getFragmentPlan("select v1 from t0 where not exists (select v3 from tmap where tmap.v2 = t0.v2)");
        assertContains(plan, "ANTI JOIN");
        plan = getFragmentPlan("select v1 from t0 where exists (select id2 from test.bitmap_table b where b.id = t0.v1)");
        assertContains(plan, "LEFT SEMI JOIN");
    }

    @Test
    public void testExistsInHavingOnComplexColumn() throws Exception {
        String plan = getFragmentPlan("select v1, count(*) from t0 group by v1 having exists (select v3 from tarray)");
        assertContains(plan, "TABLE: tarray");
    }
}
