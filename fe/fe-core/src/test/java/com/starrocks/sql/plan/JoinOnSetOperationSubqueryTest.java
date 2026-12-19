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

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for JOIN ON with subqueries, including UNION / INTERSECT / EXCEPT handling
 * and correlated subqueries in nested joins.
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

    /**
     * Test for issue #86954: Correlated subquery in JOIN ON with multiple joins fails to resolve columns.
     *
     * SQL: SELECT * FROM t0 JOIN (SELECT 1 AS c) r JOIN (SELECT 2 AS d) s
     *      ON EXISTS (SELECT 1 WHERE t0.v1 = 1)
     *
     * The join tree is left-associative: (t0 JOIN r) JOIN s
     * The correlated subquery references t0.v1 which is in the left part of the nested join.
     * The bug is that isJoinLeftRelatedSubquery() only compares against immediate left/right
     * relation aliases, not traversing the left tree to find the actual table alias.
     */
    @Test
    public void testCorrelatedSubqueryInJoinOnWithMultipleJoins() throws Exception {
        String sql = "SELECT * FROM t0 JOIN (SELECT 1 AS c) r JOIN (SELECT 2 AS d) s " +
                "ON EXISTS (SELECT 1 WHERE t0.v1 = 1)";

        // This should succeed - the correlated field t0.v1 should be resolved correctly
        String plan = getFragmentPlan(sql);
        // Verify the plan is generated successfully (no exception thrown)
        assertTrue(plan.contains("RESULT SINK"), "Plan should contain RESULT SINK");
    }

    /**
     * Test FULL OUTER JOIN USING with null-alias and correlated subquery in ON clause.
     * This tests that synthesized USING columns (with null relationAlias)
     * are properly handled in correlated subquery determination.
     *
     * SQL: SELECT * FROM t0 FULL OUTER JOIN (SELECT v4 AS v1 FROM t1) r USING (v1)
     *      JOIN (SELECT 2 AS d) s ON EXISTS (SELECT 1 WHERE v1 = 1)
     *
     * The USING column v1 appears with null relationAlias in the join scope.
     */
    @Test
    public void testFullOuterJoinUsingCorrelatedSubquery() throws Exception {
        String sql = "SELECT * FROM t0 FULL OUTER JOIN (SELECT v4 AS v1 FROM t1) r USING (v1) " +
                "JOIN (SELECT 2 AS d) s ON EXISTS (SELECT 1 WHERE v1 = 1)";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "FULL OUTER JOIN");
        // Verify the plan is generated successfully (no exception thrown)
        assertTrue(plan.contains("RESULT SINK"), "Plan should contain RESULT SINK");
    }

    /**
     * Test correlated subquery in nested right subtree.
     *
     * SQL: SELECT * FROM t0 JOIN (t1 CROSS JOIN (SELECT 2 AS d) s)
     *      ON EXISTS (SELECT 1 WHERE t1.v4 = 1)
     *
     * Join tree: (t0 JOIN (t1 JOIN s))
     * The correlated field t1.v4 is in the right subtree of the outermost join,
     * specifically in the nested join's right side.
     */
    @Test
    public void testCorrelatedSubqueryInNestedRightSubtree() throws Exception {
        String sql = "SELECT * FROM t0 JOIN (t1 CROSS JOIN (SELECT 2 AS d) s) " +
                "ON EXISTS (SELECT 1 WHERE t1.v4 = 1)";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "CROSS JOIN");
        // Verify the plan is generated successfully (no exception thrown)
        assertTrue(plan.contains("RESULT SINK"), "Plan should contain RESULT SINK");
    }
}
