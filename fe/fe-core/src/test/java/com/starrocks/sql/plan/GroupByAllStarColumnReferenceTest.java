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

// With SELECT * ... GROUP BY ALL every column of the star is a grouping key, so HAVING and ORDER BY may reference
// those columns by name, as when they are listed in the select list.
public class GroupByAllStarColumnReferenceTest extends PlanTestBase {

    @Test
    public void testHavingAndOrderByOnStarColumn() throws Exception {
        Assertions.assertEquals(getFragmentPlan("select v1, v2, v3 from t0 group by all having v2 = 1"),
                getFragmentPlan("select * from t0 group by all having v2 = 1"));
        Assertions.assertEquals(getFragmentPlan("select v1, v2, v3 from t0 group by all order by v2"),
                getFragmentPlan("select * from t0 group by all order by v2"));
        getFragmentPlan("select t0.* from t0 group by all having t0.v2 = 1");
        getFragmentPlan("select * exclude (v3) from t0 group by all having v2 = 1 order by v1");
        getFragmentPlan("select distinct * from t0 group by all having v2 = 1");
        getFragmentPlan("select *, count(*) from t0 group by all having v2 = 1 and count(*) > 0");
        getFragmentPlan("select * from t0 join t1 on v1 = v4 group by all having v5 = 1 order by v6");
    }

    @Test
    public void testExpressionsOnStarColumn() throws Exception {
        Assertions.assertEquals(getFragmentPlan("select v1, v2, v3 from t0 group by all order by v2 + 1 desc, v1"),
                getFragmentPlan("select * from t0 group by all order by v2 + 1 desc, v1"));
        Assertions.assertEquals(getFragmentPlan("select v1, v2, v3 from t0 group by all having abs(v2) > 1"),
                getFragmentPlan("select * from t0 group by all having abs(v2) > 1"));
    }

    @Test
    public void testQualifiedStarColumnsOfJoin() throws Exception {
        Assertions.assertEquals(
                getFragmentPlan("select t0.v1, t0.v2, t0.v3, t1.v4, t1.v5, t1.v6 from t0 join t1 on v1 = v4 " +
                        "group by all having t0.v2 = 1 order by t1.v5, t0.v1"),
                getFragmentPlan("select * from t0 join t1 on v1 = v4 group by all having t0.v2 = 1 order by t1.v5, t0.v1"));
        Assertions.assertEquals(
                getFragmentPlan("select a.v1, a.v2, a.v3, b.v1, b.v2, b.v3 from t0 a join t0 b on a.v1 = b.v1 " +
                        "group by all having a.v2 = 1 order by b.v3, a.v1"),
                getFragmentPlan("select * from t0 a join t0 b on a.v1 = b.v1 group by all having a.v2 = 1 " +
                        "order by b.v3, a.v1"));
    }

    @Test
    public void testUnnamedStarColumn() throws Exception {
        getFragmentPlan("select * from (select v1, count(*) from t0 group by v1) s group by all order by 1");
    }

    @Test
    public void testColumnOutsideTheStarStillRejected() {
        Exception e = Assertions.assertThrows(Exception.class,
                () -> getFragmentPlan("select * exclude (v3) from t0 group by all having v3 = 1"));
        assertContains(e.getMessage(), "must be an aggregate expression or appear in GROUP BY clause");
    }
}
