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

import com.starrocks.qe.SetExecutor;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

// A user variable in the LIMIT / OFFSET of a set operation or of a parenthesized query has to be analyzed like the
// LIMIT of a plain SELECT; it used to reach the planner unanalyzed and fail with a bare IllegalStateException.
public class SetOperationLimitUserVariableTest extends PlanTestBase {

    private static void set(String sql) throws Exception {
        SetStmt stmt = (SetStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        new SetExecutor(connectContext, stmt).execute();
    }

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        set("set @setop_limit = 2");
        set("set @setop_offset = 1");
        set("set @setop_limit_str = 'a'");
    }

    @Test
    public void testSetOperationLimitUserVariable() throws Exception {
        String plan = getFragmentPlan("select v1 from t0 union all select v4 from t1 limit @setop_limit");
        assertContains(plan, "limit: 2");
        plan = getFragmentPlan("select v1 from t0 intersect select v4 from t1 limit @setop_limit");
        assertContains(plan, "limit: 2");
        plan = getFragmentPlan("select v1 from t0 except select v4 from t1 limit @setop_limit");
        assertContains(plan, "limit: 2");
        plan = getFragmentPlan("select v1 from t0 union all select v4 from t1 order by 1 " +
                "limit @setop_offset, @setop_limit");
        assertContains(plan, "offset: 1");
        assertContains(plan, "limit: 2");
    }

    @Test
    public void testParenthesizedQueryLimitUserVariable() throws Exception {
        String plan = getFragmentPlan("(select v1 from t0) limit @setop_limit");
        assertContains(plan, "limit: 2");
        plan = getFragmentPlan("(select v1 from t0) order by v1 limit @setop_limit offset @setop_offset");
        assertContains(plan, "offset: 1");
        assertContains(plan, "limit: 2");
        plan = getFragmentPlan("select * from ((select v1 from t0) limit @setop_limit) s");
        assertContains(plan, "limit: 2");
    }

    @Test
    public void testNonIntegerUserVariable() {
        Exception e = Assertions.assertThrows(Exception.class,
                () -> getFragmentPlan("select v1 from t0 union all select v4 from t1 limit @setop_limit_str"));
        assertContains(e.getMessage(), "LIMIT clause @setop_limit_str must be number");
        e = Assertions.assertThrows(Exception.class,
                () -> getFragmentPlan("(select v1 from t0) limit 1 offset @setop_limit_str"));
        assertContains(e.getMessage(), "OFFSET clause @setop_limit_str must be number");
    }
}
