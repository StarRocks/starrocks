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

import com.starrocks.pseudocluster.PseudoCluster;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.plan.PlanTestBase;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class PushDownAggregationWithMVTest extends MVTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PseudoCluster.getOrCreateWithRandomPort(true, 1);
        GlobalStateMgr.getCurrentState().getTabletChecker().setInterval(500);
        cluster = PseudoCluster.getInstance();
        MVTestBase.beforeClass();
        // Create test tables needed for the tests
        createTestTables();
    }

    private static void createTestTables() throws Exception {
        // Create base table
        connectContext.getSessionVariable().setEnableMaterializedViewRewrite(true);

        // Create base table
        String createTableStmt = "CREATE TABLE test_agg_pushdown.base_table (\n" +
                "  `id` int NOT NULL COMMENT \"\",\n" +
                "  `name` varchar(50) NOT NULL COMMENT \"\",\n" +
                "  `city` varchar(50) NOT NULL COMMENT \"\",\n" +
                "  `amount` int NOT NULL COMMENT \"\"\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`id`)\n" +
                "DISTRIBUTED BY HASH(`id`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\"\n" +
                ");";
        String db = "test_agg_pushdown";
        starRocksAssert.withDatabase(db).useDatabase(db);
        starRocksAssert.withTable(createTableStmt);

        // Create materialized view
        String createMvStmt = "CREATE MATERIALIZED VIEW test_agg_pushdown.mv1 \n" +
                "DISTRIBUTED BY HASH(`id`) BUCKETS 3\n" +
                "REFRESH ON_CHANGE\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\"\n" +
                ")\n" +
                "AS SELECT id, name, city, amount FROM test_agg_pushdown.base_table;";
        starRocksAssert.withMaterializedView(createMvStmt);

    }

    @Test
    public void testAggregationPushDown1() throws Exception {
        ConnectContext testContext = starRocksAssert.getCtx();
        testContext.getSessionVariable().setCboPushDownAggregateMode(1);

        // SQL using MV with aggregation that should be pushed down
        String sql = "SELECT t1.city, SUM(t1.amount) as total_amount " +
                "FROM base_table t1 JOIN base_table t2 ON t1.id = t2.id " +
                "GROUP BY t1.city";

        // Get the execution plan with push down enabled
        String planWithPushDown = getFragmentPlan(sql);
        PlanTestBase.assertContains(planWithPushDown, "  1:AGGREGATE (update finalize)\n" +
                "  |  output: sum(19: amount)\n" +
                "  |  group by: 18: city, 16: id\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     TABLE: mv1\n" +
                "     PREAGGREGATION: ON\n" +
                "     partitions=1/1\n" +
                "     rollup: mv1");
        // Now test with push down disabled
        testContext.getSessionVariable().setCboPushDownAggregateMode(-1);
        String planWithoutPushDown = getFragmentPlan(sql);

        // Check that the aggregation is not pushed down
        PlanTestBase.assertContains(planWithoutPushDown, "  4:HASH JOIN\n" +
                "  |  join op: INNER JOIN (COLOCATE)\n" +
                "  |  colocate: true\n" +
                "  |  equal join conjunct: 1: id = 5: id\n" +
                "  |  \n" +
                "  |----3:Project\n" +
                "  |    |  <slot 5> : 10: id\n" +
                "  |    |  \n" +
                "  |    2:OlapScanNode\n" +
                "  |       TABLE: mv1\n" +
                "  |       PREAGGREGATION: ON\n" +
                "  |       partitions=1/1\n" +
                "  |       rollup: mv1\n" +
                "  |       tabletRatio=3/3\n" +
                "  |       tabletList=10017,10019,10021\n" +
                "  |       cardinality=1\n" +
                "  |       avgRowSize=2.0\n" +
                "  |       MaterializedView: true\n" +
                "  |    \n" +
                "  1:Project\n" +
                "  |  <slot 1> : 16: id\n" +
                "  |  <slot 3> : 18: city\n" +
                "  |  <slot 4> : 19: amount\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     TABLE: mv1\n" +
                "     PREAGGREGATION: ON\n" +
                "     partitions=1/1\n" +
                "     rollup: mv1");
    }

    @Test
    public void testAggregationPushDown2() throws Exception {
        ConnectContext testContext = starRocksAssert.getCtx();
        // SQL using MV with aggregation that should be pushed down
        String sql = "SELECT t1.city, SUM(t1.amount) as total_amount " +
                "FROM base_table t1 JOIN base_table t2 ON t1.id = t2.id " +
                "GROUP BY t1.city";
        testContext.getSessionVariable().setEnableMaterializedViewPushDownRewrite(false);
        String planWithoutPushDown = getFragmentPlan(sql);

        // Check that the aggregation is not pushed down
        PlanTestBase.assertContains(planWithoutPushDown, "  4:HASH JOIN\n" +
                "  |  join op: INNER JOIN (COLOCATE)\n" +
                "  |  colocate: true\n" +
                "  |  equal join conjunct: 1: id = 5: id\n" +
                "  |  \n" +
                "  |----3:Project\n" +
                "  |    |  <slot 5> : 10: id\n" +
                "  |    |  \n" +
                "  |    2:OlapScanNode\n" +
                "  |       TABLE: mv1\n" +
                "  |       PREAGGREGATION: ON\n" +
                "  |       partitions=1/1\n" +
                "  |       rollup: mv1\n" +
                "  |       tabletRatio=3/3\n" +
                "  |       tabletList=10017,10019,10021\n" +
                "  |       cardinality=1\n" +
                "  |       avgRowSize=2.0\n" +
                "  |       MaterializedView: true\n" +
                "  |    \n" +
                "  1:Project\n" +
                "  |  <slot 1> : 16: id\n" +
                "  |  <slot 3> : 18: city\n" +
                "  |  <slot 4> : 19: amount\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     TABLE: mv1\n" +
                "     PREAGGREGATION: ON\n" +
                "     partitions=1/1\n" +
                "     rollup: mv1");
        testContext.getSessionVariable().setEnableMaterializedViewPushDownRewrite(true);
    }

    @Test
    public void testRewriteSubqueryWhenOuterAggregateFails() throws Exception {
        starRocksAssert.withTable("CREATE TABLE fact (\n" +
                "    tenant_id INT NOT NULL,\n" +
                "    dt DATE NOT NULL,\n" +
                "    item VARCHAR(64) NOT NULL,\n" +
                "    cnt INT\n" +
                ") DUPLICATE KEY (tenant_id, dt)\n" +
                "PARTITION BY date_trunc('month', dt)\n" +
                "DISTRIBUTED BY HASH (tenant_id) BUCKETS 4\n" +
                "PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE dim (\n" +
                "    item VARCHAR(64) NOT NULL,\n" +
                "    name VARCHAR(255)\n" +
                ") DUPLICATE KEY (item) DISTRIBUTED BY HASH (item) BUCKETS 1\n" +
                "PROPERTIES ('replication_num' = '1')");
        executeInsertSql("INSERT INTO fact VALUES (2, '2026-05-29', 'a', 10), (2, '2026-06-02', 'b', 7), " +
                "(3, '2026-06-02', 'c', 9)");
        executeInsertSql("INSERT INTO dim VALUES ('a', 'Item A'), ('b', 'Item B'), ('c', 'Item C')");
        createAndRefreshMv("CREATE MATERIALIZED VIEW fact_day\n" +
                "PARTITION BY date_trunc('month', dt)\n" +
                "DISTRIBUTED BY HASH (tenant_id) BUCKETS 4\n" +
                "REFRESH DEFERRED MANUAL\n" +
                "PROPERTIES ('replication_num' = '1')\n" +
                "AS SELECT dt, tenant_id, item, sum(cnt) AS total, count(*) AS row_count\n" +
                "FROM fact GROUP BY dt, tenant_id, item");
        String plan = getFragmentPlan("SELECT name, DATE(dt) AS day, sum(cnt) AS total\n" +
                "FROM fact LEFT JOIN dim ON dim.item = fact.item\n" +
                "INNER JOIN (SELECT dim.name AS top_name, sum(cnt) AS s\n" +
                "            FROM fact LEFT JOIN dim ON dim.item = fact.item\n" +
                "            WHERE dt >= '2026-01-01' AND dt < '2026-11-12'\n" +
                "            GROUP BY dim.name ORDER BY s DESC LIMIT 10) AS top ON name = top_name\n" +
                "WHERE dt >= '2026-01-01' AND dt < '2026-11-12'\n" +
                "GROUP BY name, DATE(dt)\n" +
                "ORDER BY day, name");
        // The outer aggregate cannot be pushed down by DATE(dt), the one of the top-N subquery can.
        PlanTestBase.assertContains(plan, "TABLE: fact_day", "TABLE: fact\n");
    }
}
