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

package com.starrocks.scheduler.mv.ivm;

import com.starrocks.catalog.MaterializedView;
import com.starrocks.common.Config;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.scheduler.MvTaskRunContext;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TExplainLevel;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A refresh that reads its base tables at a pinned snapshot cannot be answered by another materialized view, which
 * holds the base tables as of its own refresh.
 */
public class MVRefreshRewriteIsolationTest extends MVIVMIcebergTestBase {
    private static final String FACT_QUERY = "SELECT id, data, date FROM `iceberg0`.`partitioned_db`.`t1`";

    @BeforeAll
    public static void beforeClass() throws Exception {
        MVIVMIcebergTestBase.beforeClass();
        starRocksAssert.useDatabase("test");
    }

    @BeforeEach
    public void mockFactSnapshot() {
        advanceTableVersionTo(2);
        mockListTableDeltaTraitsPerVersion(1, 1);
    }

    @Test
    public void testPctRefreshReadsAFreshSibling() throws Exception {
        MaterializedView sibling = createRefreshedSibling("sibling_fresh");
        MaterializedView mv = createFactMv("mv_fresh_sibling", "pct");

        String plan = refreshPlanOf(withMVRefreshTaskRun("test", mv));
        Assertions.assertTrue(plan.contains(sibling.getName()), plan);
    }

    @Test
    public void testBootstrapReadsTheBaseTable() throws Exception {
        MaterializedView sibling = createRefreshedSibling("sibling_bootstrap");
        MaterializedView mv = createFactMv("mv_bootstrap", "incremental");

        assertPinnedRefreshDoesNotRead(withMVRefreshTaskRun("test", mv), sibling);
    }

    @Test
    public void testSessionPropertiesDoNotReopenRewriteForAPinnedRefresh() throws Exception {
        MaterializedView sibling = createRefreshedSibling("sibling_session_props");
        boolean refreshRewrite = Config.enable_mv_refresh_query_rewrite;
        Config.enable_mv_refresh_query_rewrite = false;
        try {
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW `test`.`mv_session_props` " +
                    "PARTITION BY `date` REFRESH DEFERRED MANUAL " +
                    "PROPERTIES ('refresh_mode' = 'incremental', 'partition_refresh_number' = '1', " +
                    "'partition_refresh_strategy' = 'strict', " +
                    "'session.enable_materialized_view_rewrite' = 'true', " +
                    "'session.enable_materialized_view_for_insert' = 'true') AS " + FACT_QUERY);

            assertPinnedRefreshDoesNotRead(withMVRefreshTaskRun("test", getMv("mv_session_props")), sibling);
        } finally {
            Config.enable_mv_refresh_query_rewrite = refreshRewrite;
        }
    }

    private MaterializedView createFactMv(String name, String refreshMode) throws Exception {
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW `test`.`" + name + "` " +
                "PARTITION BY `date` REFRESH DEFERRED MANUAL " +
                "PROPERTIES ('refresh_mode' = '" + refreshMode + "', " +
                "'partition_refresh_number' = '1', 'partition_refresh_strategy' = 'strict') AS " + FACT_QUERY);
        return getMv(name);
    }

    private MaterializedView createRefreshedSibling(String name) throws Exception {
        MaterializedView sibling = createFactMv(name, "pct");
        TaskRun batch = withMVRefreshTaskRun("test", sibling);
        for (batch = nextOf(batch); batch != null; batch = nextOf(batch)) {
            batch.initStatus(UUIDUtil.genUUID().toString(), System.currentTimeMillis());
            batch.executeTaskRun();
        }
        return sibling;
    }

    private static TaskRun nextOf(TaskRun executed) {
        return getMVTaskRunProcessor(executed).getMVRefreshProcessor().getNextTaskRun();
    }

    private static void assertPinnedRefreshDoesNotRead(TaskRun batch, MaterializedView sibling) throws Exception {
        MvTaskRunContext context = getMVTaskRunProcessor(batch).getMvTaskRunContext();
        Assertions.assertFalse(context.getRefreshRuntimeState().getPinnedTvrMap().isEmpty(),
                "the refresh is expected to read pinned base table snapshots");
        String plan = refreshPlanOf(batch);
        Assertions.assertFalse(plan.contains(sibling.getName()), plan);
        Assertions.assertFalse(context.getCtx().getSessionVariable().isEnableMaterializedViewRewriteForInsert());
    }

    private static String refreshPlanOf(TaskRun batch) {
        ExecPlan execPlan = getMVTaskRunProcessor(batch).getMvTaskRunContext().getExecPlan();
        Assertions.assertNotNull(execPlan);
        return execPlan.getExplainString(TExplainLevel.NORMAL);
    }
}
