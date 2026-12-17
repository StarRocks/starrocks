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

import com.starrocks.sql.common.LargeInPredicateException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * LargeInPredicateToJoinRule turns a large IN list into a semi / anti join. It fired on an IN nested inside another
 * expression (IS NULL, CASE, CAST, ...), which it cannot strip from the filter, and recursed until a
 * StackOverflowError; and on an IN with a constant left side, which became a constant join key and failed in the
 * cost model. Both shapes must take the LargeInPredicateException retry, as OR already does.
 */
public class LargeInPredicatePositionTest extends PlanTestBase {

    @BeforeEach
    public void setUpThreshold() {
        connectContext.getSessionVariable().setLargeInPredicateThreshold(2);
    }

    @AfterEach
    public void resetThreshold() {
        connectContext.getSessionVariable().setLargeInPredicateThreshold(100000);
        connectContext.getSessionVariable().setEnableLargeInPredicate(true);
    }

    // what StmtExecutor does on a LargeInPredicateException: plan the statement again without the large IN rewrite
    private String planWithRetry(String sql) throws Exception {
        try {
            return getFragmentPlan(sql);
        } catch (LargeInPredicateException e) {
            connectContext.getSessionVariable().setEnableLargeInPredicate(false);
            try {
                return getFragmentPlan(sql);
            } finally {
                connectContext.getSessionVariable().setEnableLargeInPredicate(true);
            }
        }
    }

    @Test
    public void testNestedOrConstantLeftLargeInIsRetried() {
        String[] sqls = {
                "SELECT count(*) FROM t0 WHERE (v1 IN (1, 2)) IS NULL",
                "SELECT count(*) FROM t0 WHERE coalesce(v1 IN (1, 2), false)",
                "SELECT count(*) FROM t0 WHERE CAST(v1 IN (1, 2) AS INT) = 1",
                "SELECT v1 FROM t0 WHERE CASE WHEN v2 > 0 THEN v1 IN (1, 2) ELSE false END",
                "SELECT v1 FROM t0 WHERE IF(v2 > 0, v1 IN (1, 2), false)",
                "SELECT count(*) FROM t0 WHERE 3 IN (1, 2)",
                "SELECT count(*) FROM t0 WHERE 3 NOT IN (1, 2)",
                "SELECT 1 WHERE 1 IN (1, 2, 3)",
                "SELECT count(*) FROM t0 HAVING 'n2' IN ('n2', 'n2')",
                "SELECT count(*) FROM t0 HAVING IF(false, false, 'n2' IN ('n2', 'n2'))",
        };
        for (String sql : sqls) {
            Assertions.assertThrows(LargeInPredicateException.class, () -> getFragmentPlan(sql), sql);
            Assertions.assertDoesNotThrow(() -> planWithRetry(sql), sql);
        }
    }

    @Test
    public void testConjunctLargeInStillRewritten() throws Exception {
        assertContains(getFragmentPlan("SELECT v1 FROM t0 WHERE v1 IN (1, 2)"), "LEFT SEMI JOIN");
        assertContains(getFragmentPlan("SELECT v1 FROM t0 WHERE v2 > 1 AND v1 NOT IN (1, 2)"),
                "NULL AWARE LEFT ANTI JOIN");
        assertContains(getFragmentPlan("SELECT v1 FROM t0 WHERE v1 + 1 IN (1, 2)"), "LEFT SEMI JOIN");
    }
}
