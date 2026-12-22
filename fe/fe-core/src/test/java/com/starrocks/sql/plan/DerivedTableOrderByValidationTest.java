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

// The ORDER BY of a derived table without LIMIT is dropped, but only after it has been analyzed: an ORDER BY on an
// unknown column or function is an error there as anywhere else.
public class DerivedTableOrderByValidationTest extends PlanTestBase {

    @Test
    public void testInvalidOrderByRejected() {
        String[] sqls = {
                "select * from (select v1 from t0 order by no_such_col) sub",
                "select * from ((select v1 from t0) order by no_such_col) sub",
                "select * from (select v1 from t0 union all select v4 from t1 order by no_such_col) sub",
                "select * from t1 join (select v1 from t0 order by no_such_col) sub on v1 = v4",
        };
        for (String sql : sqls) {
            Exception e = Assertions.assertThrows(Exception.class, () -> getFragmentPlan(sql), sql);
            assertContains(e.getMessage(), "Column 'no_such_col' cannot be resolved");
        }
        Assertions.assertThrows(Exception.class,
                () -> getFragmentPlan("select * from (select v1 from t0 order by no_such_func(v1)) sub"));
    }

    @Test
    public void testValidOrderByStillDropped() throws Exception {
        Assertions.assertEquals(getFragmentPlan("select * from (select v1 from t0) sub"),
                getFragmentPlan("select * from (select v1 from t0 order by v2) sub"));
        Assertions.assertEquals(getFragmentPlan("select * from (select v1 from t0) sub"),
                getFragmentPlan("select * from ((select v1 from t0) order by v1 desc) sub"));
        Assertions.assertEquals(getFragmentPlan("select * from (select v1, count(*) c from t0 group by v1) sub"),
                getFragmentPlan("select * from (select v1, count(*) c from t0 group by v1 order by c) sub"));
        // with a LIMIT the ORDER BY decides which rows are kept
        assertContains(getFragmentPlan("select * from (select v1 from t0 order by v2 limit 2) sub"), "TOP-N");
    }
}
