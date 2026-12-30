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

public class SubqueryInUnplannableClauseTest extends PlanTestBase {

    // A VALUES row and the arguments of a table function are translated without a plan builder: a scalar subquery
    // compared with something became a cast to an invalid type (bare "Unknown error"), a plain one reached the
    // backend unplanned ("Subquery needs to be rewritten before it can be sent to the backend"), and an IN / EXISTS
    // subquery dereferenced the missing builder
    @Test
    public void testSubqueryInValues() {
        String[] sqls = {
                "select * from (values ((select max(v1) from t0))) tv",
                "select * from (values ((8 not in (7, 1)) / (0.00 = (select max(v1) from t0)), 1)) tv",
                "select * from (values (1), ((select max(v1) from t0) + 1)) tv",
                "select * from (values ([1, (select max(v1) from t0)])) tv",
                "select * from (values (1 in (select v1 from t0)), (2)) tv",
                "select * from (values (exists (select v1 from t0))) tv",
        };
        for (String sql : sqls) {
            Exception e = Assertions.assertThrows(Exception.class, () -> getFragmentPlan(sql), sql);
            assertContains(e.getMessage(), "VALUES clause cannot contain subquery");
        }
    }

    @Test
    public void testSubqueryInTableFunctionArgument() {
        String[] sqls = {
                "select * from table(generate_series((select max(v1) from t0), 3)) g",
                "select * from table(generate_series(start = (cast(1.25 = (select max(v1) from t0) as int)), " +
                        "`end` = 3)) g",
                "select v1 from t0 cross join lateral generate_series(v1, v2 = (select max(v4) from t1)) g",
                "select v1 from t0, unnest([v1, (select max(v4) from t1)]) u",
        };
        for (String sql : sqls) {
            Exception e = Assertions.assertThrows(Exception.class, () -> getFragmentPlan(sql), sql);
            assertContains(e.getMessage(), "Table Function clause cannot contain subquery");
        }
    }

    // the ORDER BY of a set operation gets the error the ORDER BY of a SELECT already has, instead of
    // "slot type shouldn't be invalid" (scalar subquery) or a NullPointerException (IN / EXISTS)
    @Test
    public void testSubqueryInSetOperationOrderBy() {
        String[] sqls = {
                "select * from (select v1 from t0 union all select v4 from t1 " +
                        "order by v1 = (select max(v5) from t1) limit 3) s",
                "select * from (select v1 from t0 union all select v4 from t1 " +
                        "order by (exists (select v5 from t1)) + 1 limit 5) s",
                "select * from (select v1 from t0 except select v4 from t1 " +
                        "order by v1 in (select v5 from t1) limit 5) s",
                "(select v1 from t0) order by v1 in (select v5 from t1)",
        };
        for (String sql : sqls) {
            Exception e = Assertions.assertThrows(Exception.class, () -> getFragmentPlan(sql), sql);
            assertContains(e.getMessage(), "ORDER BY clause cannot contain subquery");
        }
    }

    @Test
    public void testWithoutSubqueryStillWorks() throws Exception {
        assertContains(getFragmentPlan("select * from (values (1, 'a'), (2, 'b')) tv"), "UNION");
        assertContains(getFragmentPlan("select * from table(generate_series(1, 3)) g"), "TableValueFunction");
        assertContains(getFragmentPlan("select * from (select v1 from t0 union all select v4 from t1 " +
                "order by v1 + 1 limit 3) s"), "TOP-N");
    }
}
