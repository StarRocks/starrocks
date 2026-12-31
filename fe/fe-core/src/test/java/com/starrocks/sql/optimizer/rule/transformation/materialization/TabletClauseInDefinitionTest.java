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

import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Tablet;
import com.starrocks.planner.OlapScanNode;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.starrocks.sql.plan.PlanTestNoneDBBase.assertContains;

/** A view defined with a TABLET clause reads the named tablets only. A materialized view rejects the clause. */
public class TabletClauseInDefinitionTest extends MVTestBase {
    private static long tabletId;

    @BeforeAll
    public static void beforeClass() throws Exception {
        MVTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE tablet_clause_t (k INT, v INT) DUPLICATE KEY(k)" +
                " DISTRIBUTED BY HASH(k) BUCKETS 3 PROPERTIES('replication_num' = '1')");
        cluster.runSql("test", "INSERT INTO tablet_clause_t VALUES (1, 1), (2, 2), (3, 3)");
        OlapTable table = (OlapTable) starRocksAssert.getTable("test", "tablet_clause_t");
        tabletId = table.getPartitions().iterator().next().getDefaultPhysicalPartition().getLatestBaseIndex()
                .getTablets().get(0).getId();
    }

    @Test
    public void testViewReadsNamedTablets() throws Exception {
        starRocksAssert.withView("CREATE VIEW tablet_clause_v AS SELECT k FROM tablet_clause_t TABLET(" + tabletId + ")");
        Assertions.assertEquals(List.of(tabletId), scannedTablets("SELECT * FROM tablet_clause_v"));
    }

    @Test
    public void testLimitKeepsTabletOfNamedReplica() throws Exception {
        new MockUp<LocalTablet>() {
            @Mock
            public long getRowCount(long version) {
                return 10;
            }
        };
        OlapTable table = (OlapTable) starRocksAssert.getTable("test", "tablet_clause_t");
        List<Tablet> tablets = table.getPartitions().iterator().next().getDefaultPhysicalPartition().getLatestBaseIndex()
                .getTablets();
        Tablet last = tablets.get(tablets.size() - 1);
        long replicaId = ((LocalTablet) last).getImmutableReplicas().get(0).getId();
        starRocksAssert.withView("CREATE VIEW replica_clause_v AS SELECT k FROM tablet_clause_t REPLICA(" + replicaId + ")");

        Assertions.assertEquals(List.of(tabletId), scannedTablets("SELECT k FROM tablet_clause_t LIMIT 1"));
        Assertions.assertTrue(scannedTablets("SELECT k FROM replica_clause_v LIMIT 1").contains(last.getId()));
    }

    @Test
    public void testReactivationRejectsClauseAddedByAlterView() throws Exception {
        String viewQuery = "SELECT k, v FROM tablet_clause_t";
        starRocksAssert.withView("CREATE VIEW altered_v AS " + viewQuery);
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv_on_altered_v REFRESH DEFERRED MANUAL" +
                " AS SELECT k, v FROM altered_v");
        MaterializedView mv = (MaterializedView) starRocksAssert.getTable("test", "mv_on_altered_v");

        starRocksAssert.ddl("ALTER VIEW altered_v AS " + viewQuery + " TABLET(" + tabletId + ")");
        Assertions.assertFalse(mv.isActive());
        Exception e = Assertions.assertThrows(Exception.class,
                () -> starRocksAssert.ddl("ALTER MATERIALIZED VIEW mv_on_altered_v ACTIVE"));
        assertContains(e.getMessage(), "TABLET clause on table");
        Assertions.assertFalse(mv.isActive());

        starRocksAssert.ddl("ALTER VIEW altered_v AS " + viewQuery);
        starRocksAssert.ddl("ALTER MATERIALIZED VIEW mv_on_altered_v ACTIVE");
        Assertions.assertTrue(mv.isActive(), mv.getInactiveReason());
    }

    @Test
    public void testMaterializedViewRejectsTabletAndReplicaClauses() throws Exception {
        starRocksAssert.withView("CREATE VIEW tablet_clause_base_v AS SELECT k, v FROM tablet_clause_t TABLET(" +
                tabletId + ")");
        String createMv = "CREATE MATERIALIZED VIEW tablet_clause_mv REFRESH DEFERRED MANUAL AS ";
        assertRejected(createMv + "SELECT k, v FROM tablet_clause_t TABLET(" + tabletId + ")", "TABLET clause on table");
        assertRejected(createMv + "SELECT k, v FROM tablet_clause_t REPLICA(1)", "REPLICA clause on table");
        assertRejected(createMv + "SELECT k, v FROM tablet_clause_base_v", "TABLET clause on table");
        // A synchronous materialized view.
        assertRejected("CREATE MATERIALIZED VIEW tablet_clause_mv AS SELECT v, k FROM tablet_clause_t TABLET(" +
                tabletId + ")", "Do not support create synchronous materialized view with TABLET clause on table");
    }

    private List<Long> scannedTablets(String sql) throws Exception {
        ExecPlan plan = UtFrameUtils.getPlanAndFragment(connectContext, sql).second;
        return ((OlapScanNode) plan.getScanNodes().get(0)).getScanTabletIds();
    }

    private static void assertRejected(String sql, String message) {
        Exception e = Assertions.assertThrows(Exception.class, () -> starRocksAssert.withMaterializedView(sql), sql);
        assertContains(e.getMessage(), message);
    }
}
