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

/**
 * A subquery in a JOIN ON predicate was cast to SelectRelation to find its correlated columns, so a
 * UNION / INTERSECT / EXCEPT subquery failed with a ClassCastException.
 */
public class JoinOnSetOperationSubqueryTest extends PlanTestBase {

    @Test
    public void testExistsUnionInJoinOn() throws Exception {
        String plan = getFragmentPlan("select * from t0 join t1 on exists (select 1 union all select 2)");
        assertContains(plan, "RESULT SINK");
        plan = getFragmentPlan("select * from t0 join t1 on t0.v1 = t1.v4 and " +
                "t0.v2 in (select v7 from t2 union all select v8 from t2)");
        assertContains(plan, "RESULT SINK");
        // a correlated set operation is not supported; it now gets the regular error instead of a ClassCastException
        SemanticException e = Assertions.assertThrows(SemanticException.class, () -> getFragmentPlan(
                "select * from t0 join t1 on t0.v1 = t1.v4 and " +
                        "exists (select v7 from t2 where t2.v7 = t1.v5 intersect select v8 from t2)"));
        assertContains(e.getMessage(), "Correlated subquery with UNION, INTERSECT or EXCEPT is not supported");
    }
}
