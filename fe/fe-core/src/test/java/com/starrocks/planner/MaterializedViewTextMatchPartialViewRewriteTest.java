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

import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.MvRefreshArbiter;
import com.starrocks.catalog.MvUpdateInfo;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.mv.MVTimelinessArbiter;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.CachingMvPlanContextBuilder;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression tests for text-matched MVs disappearing when a later view rewrite replaces the query plan.
 */
class MaterializedViewTextMatchPartialViewRewriteTest extends MaterializedViewTestBase {
    private static final String VIEW_NAME = "tm_union_view";
    private static final String ROW_MV_NAME = "tm_rows_mv";
    private static final String COUNT_MV_NAME = "tm_count_mv";
    private static final String ROW_QUERY = "SELECT k FROM " + VIEW_NAME + " UNION ALL SELECT k FROM tm_t2";
    private static final String COUNT_QUERY = "SELECT COUNT(*) AS total FROM " + VIEW_NAME;
    private SessionVariable originalSessionVariables;

    @BeforeAll
    public static void beforeClass() throws Exception {
        // Native sampling can crash during mock class redefinition on macOS and is unrelated to plan assertions.
        Config.proc_profile_cpu_enable = false;
        Config.proc_profile_mem_enable = false;
        MaterializedViewTestBase.beforeClass();
        for (String table : new String[] {"tm_t1", "tm_t2"}) {
            starRocksAssert.withTable("CREATE TABLE " + table + " (k INT) DUPLICATE KEY(k)"
                    + " DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES (\"replication_num\" = \"1\")");
        }
        // Counting the union requires matching the named view, preventing an ordinary table-based count rewrite.
        starRocksAssert.withView("CREATE VIEW " + VIEW_NAME
                + " AS SELECT k FROM tm_t1 UNION ALL SELECT k FROM tm_t2");
    }

    @BeforeEach
    void setUpRewrite() throws Exception {
        originalSessionVariables = (SessionVariable) connectContext.getSessionVariable().clone();
        connectContext.getSessionVariable().setEnableMaterializedViewTextMatchRewrite(true);
        connectContext.getSessionVariable().setEnableViewBasedMvRewrite(true);
        // UNION ALL is not SPJG, so the row MV requires text matching.
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW " + ROW_MV_NAME
                + " DISTRIBUTED BY RANDOM REFRESH MANUAL AS " + ROW_QUERY);
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW " + COUNT_MV_NAME
                + " DISTRIBUTED BY RANDOM REFRESH MANUAL AS " + COUNT_QUERY);
    }

    @AfterEach
    void restoreSessionVariables() {
        connectContext.setSessionVariable(originalSessionVariables);
    }

    @Test
    void firstTextMatchWorksWithColdCaches() throws Exception {
        MaterializedView mv = getMv(MATERIALIZED_DB_NAME, ROW_MV_NAME);
        CachingMvPlanContextBuilder cache = CachingMvPlanContextBuilder.getInstance();
        cache.getPlanContext(connectContext.getSessionVariable(), mv);
        cache.evictMaterializedViewCache(mv);
        assertFalse(cache.contains(mv));
        assertTrue(cache.getMvsByAst(new CachingMvPlanContextBuilder.AstKey(mv.getDefineQueryParseNode())).isEmpty());

        // Exercise production cache loading instead of forcing MV plans to be built for unit tests.
        boolean runningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = false;
        try {
            String plan = getFragmentPlan(ROW_QUERY);
            assertContains(plan, "TABLE: " + ROW_MV_NAME);
            assertNotContains(plan, "TABLE: tm_t1", "TABLE: tm_t2");
        } finally {
            FeConstants.runningUnitTest = runningUnitTest;
        }
    }

    @Test
    void viewRewritePreservesBothTextMatchedMvs() throws Exception {
        // GIVEN
        connectContext.getSessionVariable().setEnableMaterializedViewMultiStagesRewrite(true);
        String query = "SELECT r.k, c.total FROM (" + ROW_QUERY + ") r"
                + " CROSS JOIN (" + COUNT_QUERY + ") c";

        // WHEN
        Pair<ExecPlan, String> planAndTrace = UtFrameUtils.getFragmentPlanWithTrace(connectContext, query, "MV").second;

        // THEN
        assertBothMvScans(planAndTrace.first);
        assertContains(planAndTrace.second, "TEXT_BASED_REWRITE: text matched with " + ROW_MV_NAME,
                "TEXT_BASED_REWRITE: text matched with " + COUNT_MV_NAME);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void viewRewriteUsesCountMvAndPreservesTextMatchedRowMv(boolean multiStages) throws Exception {
        // GIVEN
        connectContext.getSessionVariable().setEnableMaterializedViewMultiStagesRewrite(multiStages);
        // COUNT(*) + 1 prevents a text match with the count MV, requiring view-based rewriting.
        String query = "SELECT r.k, c.total FROM (" + ROW_QUERY + ") r"
                + " CROSS JOIN (SELECT COUNT(*) + 1 AS total FROM " + VIEW_NAME + ") c";

        // WHEN
        Pair<ExecPlan, String> planAndTrace = UtFrameUtils.getFragmentPlanWithTrace(connectContext, query, "MV").second;

        // THEN
        assertBothMvScans(planAndTrace.first);
        assertContains(planAndTrace.second, "TEXT_BASED_REWRITE: text matched with " + ROW_MV_NAME,
                "try VIEW_BASED_MV_REWRITE", "[" + COUNT_MV_NAME + "] Rewrite Succeed");
        assertNotContains(planAndTrace.second, "TEXT_BASED_REWRITE: text matched with " + COUNT_MV_NAME);
    }

    @Test
    void compensatedAggregatePreservesViewRewrite() throws Exception {
        String aggregate = "SELECT d, SUM(v) + 1 AS s FROM tm_sum_t GROUP BY d";
        starRocksAssert.withTable("CREATE TABLE tm_sum_t (d DATE, v BIGINT) DUPLICATE KEY(d)"
                + " PARTITION BY RANGE(d) (PARTITION p1 VALUES LESS THAN ('2024-01-02'),"
                + " PARTITION p2 VALUES LESS THAN ('2024-01-03'))"
                + " DISTRIBUTED BY HASH(d) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        starRocksAssert.updateTablePartitionVersion(MATERIALIZED_DB_NAME, "tm_sum_t", 2);
        starRocksAssert.withRefreshedMaterializedView("CREATE MATERIALIZED VIEW tm_sum_mv PARTITION BY d"
                + " DISTRIBUTED BY RANDOM REFRESH MANUAL AS " + aggregate);
        UtFrameUtils.setPartitionVersion(
                ((OlapTable) getTable(MATERIALIZED_DB_NAME, "tm_sum_t")).getPartition("p2"), 3);
        // Use real freshness checks for this MV instead of the fixture's always-fresh mock.
        new MockUp<MvRefreshArbiter>() {
            @Mock
            public MvUpdateInfo getMVTimelinessUpdateInfo(MaterializedView mv,
                    MVTimelinessArbiter.QueryRewriteParams params) throws Exception {
                return mv.getName().equals("tm_sum_mv")
                        ? MvRefreshArbiter.buildMVTimelinessArbiter(mv, params)
                                .getMVTimelinessUpdateInfo(mv.getTableProperty().getQueryRewriteConsistencyMode())
                        : MvUpdateInfo.noRefresh(mv);
            }
        };
        String query = "SELECT a.s, c.total FROM (" + aggregate + ") a"
                + " CROSS JOIN (SELECT COUNT(*) + 1 AS total FROM " + VIEW_NAME + ") c";
        Pair<ExecPlan, String> result = UtFrameUtils.getFragmentPlanWithTrace(connectContext, query, "MV").second;
        assertContains(result.second, "TEXT_BASED_REWRITE: text matched with tm_sum_mv", "compensate it with union rewrite");
        assertContains(result.first.getExplainString(TExplainLevel.NORMAL), "TABLE: tm_sum_mv", "TABLE: " + COUNT_MV_NAME);
    }

    private void assertBothMvScans(ExecPlan execPlan) {
        String plan = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertEquals(1, plan.lines().filter(line -> line.trim().equals("TABLE: " + ROW_MV_NAME)).count(), plan);
        assertEquals(1, plan.lines().filter(line -> line.trim().equals("TABLE: " + COUNT_MV_NAME)).count(), plan);
        assertNotContains(plan, "TABLE: tm_t1", "TABLE: tm_t2");
    }
}
