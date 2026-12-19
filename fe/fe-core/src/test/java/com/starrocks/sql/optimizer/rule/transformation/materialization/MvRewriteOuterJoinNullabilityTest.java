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

package com.starrocks.sql.optimizer.rule.transformation.materialization;

import com.starrocks.sql.plan.PlanTestBase;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Regression tests for the null-extended side of an outer join: the base column is declared NOT NULL,
 * but it can still be NULL in the join result. Rewrite must not fold `col IS NULL` based on the
 * column's declared nullability.
 */
public class MvRewriteOuterJoinNullabilityTest extends MVTestBase {
    private static final String TABLE = "ti_null_ext";
    private static final String MV = "mv_agg_null_ext";
    private static final String QUERY = "SELECT a0.g, a1.k, COUNT(*)\n" +
            " FROM " + TABLE + " a0 LEFT JOIN " + TABLE + " a1 ON a0.k = a1.j\n" +
            " WHERE a1.k IS NULL\n" +
            " GROUP BY a0.g, a1.k";

    @BeforeAll
    public static void beforeClass() throws Exception {
        MVTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE " + TABLE + " (\n" +
                " k DATE NOT NULL,\n" +
                " j DATE NOT NULL,\n" +
                " g INT NOT NULL)\n" +
                " DUPLICATE KEY(k)\n" +
                " DISTRIBUTED BY HASH(k) BUCKETS 1\n" +
                " PROPERTIES ('replication_num' = '1')");
        // a0.k = 2020-01-02 has no a1.j match, so out of this LEFT JOIN a1.k is NULL while the
        // declared column is NOT NULL.
        cluster.runSql(DB_NAME, "INSERT INTO " + TABLE +
                " VALUES ('2020-01-01', '2021-01-01', 1), ('2020-01-02', '2020-01-01', 2)");
        createAndRefreshMv("CREATE MATERIALIZED VIEW " + MV + "\n" +
                " DISTRIBUTED BY HASH(c1) BUCKETS 1\n" +
                " REFRESH MANUAL\n" +
                " AS SELECT a0.g AS c0, a1.k AS c1, COUNT(*) AS m1\n" +
                " FROM " + TABLE + " a0 LEFT JOIN " + TABLE + " a1 ON a0.k = a1.j\n" +
                " GROUP BY a0.g, a1.k");
    }

    @AfterAll
    public static void afterClass() throws Exception {
        try {
            starRocksAssert.dropMaterializedView(MV);
            starRocksAssert.dropTable(TABLE);
        } catch (Exception e) {
            // ignore cleanup exceptions
        }
    }

    @Test
    public void testIsNullOnNullExtendedSideCanRewrite() throws Exception {
        String plan = getFragmentPlan(QUERY);
        // The MV keeps the NULL group produced by the unmatched left row, so this predicate can be
        // answered by scanning the MV. It must never be folded into a false predicate.
        PlanTestBase.assertNotContains(plan, "PREDICATES: FALSE");
        PlanTestBase.assertContains(plan, MV);
        PlanTestBase.assertContains(plan, "c1 IS NULL");
    }
}
