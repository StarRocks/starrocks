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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class NotInSubqueryIgnoreNullTest extends PlanTestBase {
    private static final String SINGLE = "select * from t0 where v1 not in (select v4 from t1)";
    private static final String MULTI = "select * from t0 where (v1, v2) not in (select v4, v5 from t1)";
    private static final String CORRELATED =
            "select * from t0 where v1 not in (select v4 from t1 where t1.v5 = t0.v2)";

    @BeforeEach
    public void enable() {
        connectContext.getSessionVariable().setEnableNotInSubqueryIgnoreNull(true);
    }

    @AfterEach
    public void restore() {
        connectContext.getSessionVariable().setEnableNotInSubqueryIgnoreNull(false);
    }

    @Test
    public void testStandardByDefault() throws Exception {
        connectContext.getSessionVariable().setEnableNotInSubqueryIgnoreNull(false);
        for (String sql : new String[] {SINGLE, MULTI, CORRELATED}) {
            assertContains(getFragmentPlan(sql), "join op: NULL AWARE LEFT ANTI JOIN (BROADCAST)");
        }
    }

    @Test
    public void testSingleColumn() throws Exception {
        String plan = getFragmentPlan(SINGLE);
        assertContains(plan, "LEFT ANTI JOIN", "equal join conjunct: 1: v1 = 4: v4");
        assertNotContains(plan, "NULL AWARE");
    }

    @Test
    public void testMultiColumn() throws Exception {
        String plan = getFragmentPlan(MULTI);
        assertContains(plan, "LEFT ANTI JOIN", "equal join conjunct: 1: v1 = 4: v4", "equal join conjunct: 2: v2 = 5: v5");
        assertNotContains(plan, "NULL AWARE");
    }

    @Test
    public void testCorrelated() throws Exception {
        String plan = getFragmentPlan(CORRELATED);
        assertContains(plan, "LEFT ANTI JOIN", "equal join conjunct: 1: v1 = 4: v4", "equal join conjunct: 2: v2 = 5: v5");
        assertNotContains(plan, "NULL AWARE");
    }

    @Test
    public void testCanShuffle() throws Exception {
        long limit = connectContext.getSessionVariable().getBroadcastRowCountLimit();
        connectContext.getSessionVariable().setBroadcastRowCountLimit(-1);
        try {
            assertContains(getFragmentPlan("select * from t0 where v2 not in (select v5 from t1)"),
                    "LEFT ANTI JOIN (PARTITIONED)");
        } finally {
            connectContext.getSessionVariable().setBroadcastRowCountLimit(limit);
        }
    }

    @Test
    public void testOnlySubqueryAsConjunct() throws Exception {
        // not affected: IN, and NOT IN that is not a conjunct of the WHERE clause
        assertContains(getFragmentPlan("select * from t0 where v1 in (select v4 from t1)"), "LEFT SEMI JOIN");
        String sql = "select v1 not in (select v4 from t1) from t0";
        String plan = getFragmentPlan(sql);
        connectContext.getSessionVariable().setEnableNotInSubqueryIgnoreNull(false);
        Assertions.assertEquals(getFragmentPlan(sql), plan);
    }
}
