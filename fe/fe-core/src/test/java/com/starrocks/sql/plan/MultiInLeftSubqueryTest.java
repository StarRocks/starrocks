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

import com.starrocks.sql.analyzer.SemanticException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class MultiInLeftSubqueryTest extends PlanTestBase {

    // A subquery inside the left-hand tuple of a multi-column IN subquery leaked a NullPointerException
    // ("this.builder" is null) instead of the error the single-column IN gives
    @Test
    public void testSubqueryInLeftTuple() {
        String[] sqls = {
                "select v1 from t0 where (exists (select 1 from t1 where t1.v4 > 1), v2) in (select true, v5 from t1)",
                "select v1 from t0 where (v1 in (select v4 from t1), v2) in (select true, v5 from t1)",
                "select (v1 in (select v4 from t1), v2) in (select true, v5 from t1) from t0",
                "select v1 from t0 where (v1, (select max(v4) from t1)) not in (select v4, v5 from t1)",
        };
        for (String sql : sqls) {
            SemanticException e = Assertions.assertThrows(SemanticException.class, () -> getFragmentPlan(sql), sql);
            assertContains(e.getMessage(), "Subquery in left-side child of in-predicate is not supported");
        }
    }

    @Test
    public void testMultiInWithoutLeftSubquery() throws Exception {
        String plan = getFragmentPlan("select v1 from t0 where (v1, v2 + 1) in (select v4, v5 from t1)");
        assertContains(plan, "LEFT SEMI JOIN");
    }
}
