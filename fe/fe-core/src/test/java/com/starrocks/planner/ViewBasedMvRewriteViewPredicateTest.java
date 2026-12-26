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

package com.starrocks.planner;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

// When only some view usages of a query are rewritten to an MV, the others are replaced back by the plans of their
// views, and the query's filter on such a usage is moved onto that plan. It must be added to the predicate the view
// already has, and must not move below the view's limit.
public class ViewBasedMvRewriteViewPredicateTest extends MaterializedViewTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        MaterializedViewTestBase.beforeClass();
        starRocksAssert.useDatabase(MATERIALIZED_DB_NAME);
        starRocksAssert.withTable("CREATE TABLE t_vp (k int, v int) DUPLICATE KEY(k) " +
                "DISTRIBUTED BY HASH(k) BUCKETS 3 PROPERTIES('replication_num'='1')");
        starRocksAssert.withTable("CREATE TABLE t_vp_const_a (id int, name varchar(32)) DUPLICATE KEY(id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 3 PROPERTIES('replication_num'='1')");
        starRocksAssert.withTable("CREATE TABLE t_vp_const_b (id int, name varchar(32)) DUPLICATE KEY(id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 3 PROPERTIES('replication_num'='1')");
        starRocksAssert.withView("CREATE VIEW v_vp_where AS SELECT k, v FROM t_vp WHERE v > 10");
        starRocksAssert.withView("CREATE VIEW v_vp_having AS SELECT k, sum(v) s FROM t_vp GROUP BY k HAVING sum(v) > 10");
        starRocksAssert.withView("CREATE VIEW v_vp_limit AS SELECT k, v FROM t_vp ORDER BY v LIMIT 2");
        starRocksAssert.withView("CREATE VIEW v_vp_const_union AS " +
                "SELECT 'tenant_a' AS tenant, id, name FROM t_vp_const_a " +
                "UNION ALL SELECT 'tenant_b' AS tenant, id, name FROM t_vp_const_b WHERE 1 = 0");
        createAndRefreshMV(MATERIALIZED_DB_NAME, "CREATE MATERIALIZED VIEW mv_vp_where DISTRIBUTED BY RANDOM " +
                "REFRESH DEFERRED MANUAL PROPERTIES('replication_num'='1') AS " +
                "SELECT k, count(1) AS c FROM v_vp_where GROUP BY k");
        createAndRefreshMV(MATERIALIZED_DB_NAME, "CREATE MATERIALIZED VIEW mv_vp_having DISTRIBUTED BY RANDOM " +
                "REFRESH DEFERRED MANUAL PROPERTIES('replication_num'='1') AS " +
                "SELECT k, count(1) AS c FROM v_vp_having GROUP BY k");
        createAndRefreshMV(MATERIALIZED_DB_NAME, "CREATE MATERIALIZED VIEW mv_vp_const_union DISTRIBUTED BY RANDOM " +
                "REFRESH DEFERRED MANUAL PROPERTIES('replication_num'='1') AS " +
                "SELECT tenant, id FROM v_vp_const_union WHERE id = -1");
        connectContext.getSessionVariable().setEnableViewBasedMvRewrite(true);
        connectContext.getSessionVariable().setEnableMaterializedViewMultiStagesRewrite(true);
    }

    private static final String MV_BRANCH = "SELECT k, c FROM (SELECT k, count(1) c FROM v_vp_where GROUP BY k) a ";

    private void assertReplacedPlanContains(String sql, String... expected) {
        String plan = Assertions.assertDoesNotThrow(() -> getQueryPlan(sql));
        Assertions.assertTrue(plan.contains("TABLE: mv_vp_"), plan);
        for (String e : expected) {
            Assertions.assertTrue(plan.contains(e), "expected: " + e + "\n" + plan);
        }
    }

    @Test
    public void testKeepViewWhere() {
        assertReplacedPlanContains(MV_BRANCH + "UNION ALL SELECT k, v FROM v_vp_where WHERE k = 1",
                "PREDICATES: 7: v > 10, 6: k = 1");
    }

    @Test
    public void testKeepViewHaving() {
        assertReplacedPlanContains("SELECT k, c FROM (SELECT k, count(1) c FROM v_vp_having GROUP BY k) a " +
                "UNION ALL SELECT k, s FROM v_vp_having WHERE k = 1", "having: 9: sum > 10, 7: k = 1");
    }

    @Test
    public void testFilterAboveViewLimit() {
        String expected = "  7:SELECT\n" +
                "  |  predicates: 6: k = 1\n" +
                "  |  \n" +
                "  6:MERGING-EXCHANGE\n" +
                "     limit: 2";
        assertReplacedPlanContains(MV_BRANCH + "UNION ALL SELECT k, v FROM v_vp_limit WHERE k = 1", expected,
                "<slot 8> : CAST(7: v AS BIGINT)\n");
        assertReplacedPlanContains(MV_BRANCH + "UNION ALL SELECT k, v + 1 FROM v_vp_limit WHERE k = 1", expected,
                "<slot 8> : CAST(7: v AS BIGINT) + 1\n");
    }

    @Test
    public void testFoldConstantPredicateOnReplacedView() {
        // After pruning the second branch (WHERE 1 = 0), v_vp_const_union optimizes to a single scan over
        // t_vp_const_a with a constant projection `'tenant_a' AS tenant`. Replacing back the unrewritten view
        // scan rewrites `tenant = 'tenant_a'`, `tenant = 'tenant_b'`, and `tenant = name` through that
        // projection; the resulting constant comparisons must be normalized and folded before statistics
        // estimation.
        assertReplacedPlanContains(
                MV_BRANCH + "UNION ALL SELECT id, id FROM v_vp_const_union WHERE tenant = 'tenant_a'",
                "TABLE: mv_vp_where", "TABLE: t_vp_const_a");
        // Constant-false predicate folds to FALSE without throwing ConstantRef-cmp-ConstantRef.
        assertReplacedPlanContains(
                MV_BRANCH + "UNION ALL SELECT id, id FROM v_vp_const_union WHERE tenant = 'tenant_b'",
                "TABLE: mv_vp_where");
        // Constant-cmp-Column normalizes to Column-cmp-Constant.
        assertReplacedPlanContains(
                MV_BRANCH + "UNION ALL SELECT id, id FROM v_vp_const_union WHERE tenant = name",
                "TABLE: mv_vp_where", "TABLE: t_vp_const_a", "name = 'tenant_a'");
    }
}
