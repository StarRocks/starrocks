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

import com.starrocks.qe.SessionVariable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

// The sort and the exchange a window needs are in the memo group of the operator below them and share its
// LogicalProperty. The global late materialization rewrite must not change that shared object, or a FETCH placed
// above the sort loses the columns a FETCH below the sort has already materialized.
public class GlobalLateMaterializeWindowOrderTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE t_glm_win (k_int INT NOT NULL, k_varchar VARCHAR(50) NOT NULL, " +
                "k_date DATE NOT NULL, c_varchar_nn VARCHAR(50) NOT NULL) " +
                "DUPLICATE KEY(k_int, k_varchar, k_date) DISTRIBUTED BY HASH(k_int) BUCKETS 3 " +
                "PROPERTIES('replication_num'='1')");
        SessionVariable sv = connectContext.getSessionVariable();
        sv.setEnableGlobalLateMaterialization(true);
        sv.setEnableGlobalLateMaterializationCostBased(false);
    }

    @AfterAll
    public static void afterClass() {
        SessionVariable sv = connectContext.getSessionVariable();
        sv.setEnableGlobalLateMaterialization(false);
        sv.setEnableGlobalLateMaterializationCostBased(true);
    }

    // The window reads k_date (ORDER BY) and k_int (the function). k_date is fetched below the sort and k_int
    // between the sort and the window, so the second FETCH has to pass k_date through.
    @Test
    public void testWindowOrderColumnFetchedBelowSort() throws Exception {
        String plan = getFragmentPlan("SELECT sum(k_int) OVER (PARTITION BY c_varchar_nn NOT IN " +
                "(SELECT k_varchar FROM t_glm_win tr5), EXISTS (SELECT k_varchar FROM t_glm_win tr6) " +
                "ORDER BY k_date) FROM t_glm_win");
        assertContains(plan, "  |  order by: 3: k_date ASC\n" +
                "  |  window: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n" +
                "  |  \n" +
                "  31:Project\n" +
                "  |  <slot 1> : 1: k_int\n" +
                "  |  <slot 3> : 3: k_date\n" +
                "  |  <slot 9> : 9: expr\n" +
                "  |  <slot 14> : 14: expr\n" +
                "  |  \n" +
                "  30:FETCH\n" +
                "  |  lookup node: 29\n" +
                "  |  table: t_glm_win\n" +
                "  |    <slot 1> => k_int\n" +
                "  |  \n" +
                "  28:SORT");
        assertContains(plan, "  26:FETCH\n" +
                "  |  lookup node: 25\n" +
                "  |  table: t_glm_win\n" +
                "  |    <slot 3> => k_date");
    }

    @Test
    public void testWindowOrderColumnFetchedBelowSortWithIn() throws Exception {
        String plan = getFragmentPlan("SELECT k_date, sum(k_int) OVER (PARTITION BY c_varchar_nn IN " +
                "(SELECT k_varchar FROM t_glm_win tr4), EXISTS (SELECT k_varchar FROM t_glm_win tr6) " +
                "ORDER BY k_date) FROM t_glm_win");
        assertContains(plan, "  31:Project\n" +
                "  |  <slot 1> : 1: k_int\n" +
                "  |  <slot 3> : 3: k_date\n");
        assertContains(plan, "  |    <slot 1> => k_int\n" +
                "  |  \n" +
                "  28:SORT");
    }
}
