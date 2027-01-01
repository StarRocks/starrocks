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
 * The project that replaces a UNION ALL with one non-empty child was merged into the CTE anchor below it and got lost:
 * "Cannot convert ColumnRefOperator to Expr".
 */
public class ProjectAboveCteAnchorTest extends PlanTestBase {
    private static final String CTE = "with w as (select v1, v2 from t0) ";

    private String getPlanWithCteReuse(String sql) throws Exception {
        double ratio = connectContext.getSessionVariable().getCboCTERuseRatio();
        connectContext.getSessionVariable().setCboCTERuseRatio(0);
        try {
            return getFragmentPlan(sql);
        } finally {
            connectContext.getSessionVariable().setCboCTERuseRatio(ratio);
        }
    }

    @Test
    public void testLimitAboveAnchor() throws Exception {
        String[] sqls = {
                "select 'a' x from (select distinct 5 y from (" + CTE + "select 1 z from w join w w2) t) t1 " +
                        "union all select 'b' where false",
                "select 'a' x from (select 5 y from (" + CTE + "select w.v1 z from w join w w2 on w.v1 = w2.v1) t " +
                        "limit 1) t1 union all select 'b' where false",
        };
        for (String sql : sqls) {
            String plan = getFragmentPlan(sql);
            assertContains(plan, " : 'a'");
            assertContains(plan, "limit: 1");
            plan = getPlanWithCteReuse(sql);
            assertContains(plan, "MultiCastDataSinks");
            assertContains(plan, " : 'a'");
            assertContains(plan, "limit: 1");
        }
    }

    @Test
    public void testColumnsOfCte() throws Exception {
        String sql = "select x + 1, y from (select z x, u y from (" + CTE +
                "select w.v1 z, w2.v2 u from w join w w2 on w.v1 = w2.v1) t limit 3) t1 " +
                "union all select 1, 2 where false";
        for (String plan : new String[] {getFragmentPlan(sql), getPlanWithCteReuse(sql)}) {
            assertContains(plan, "limit: 3");
            assertContains(plan, " + 1");
        }
    }
}
