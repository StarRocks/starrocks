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

import com.starrocks.utframe.StarRocksAssert;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class DistinctOverWindowNoStatsTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        new StarRocksAssert(connectContext).withTable("create table t_distinct_expr_win(" +
                "k_int INT NOT NULL, k_varchar VARCHAR(50) NOT NULL, c_varchar_nn VARCHAR(50) NOT NULL, " +
                "c_int_nn INT NOT NULL) duplicate key(k_int) distributed by hash(k_int) buckets 1 " +
                "properties('replication_num'='1')");
    }

    @AfterEach
    public void resetOption() {
        connectContext.getSessionVariable().setOptimizeDistinctAggOverFramedWindow(0);
    }

    private static final String[] SQLS = {
            "select count(distinct k_varchar :: boolean) over (partition by cast(c_varchar_nn as decimal(10,2)) " +
                    "order by upper(k_varchar)) from t_distinct_expr_win",
            "select count(distinct k_varchar :: boolean) over (order by upper(k_varchar)) from t_distinct_expr_win",
            "select count(distinct k_varchar :: boolean) over (order by upper(k_varchar)), " +
                    "sum(distinct cast(k_varchar as int)) over (order by upper(k_varchar)) from t_distinct_expr_win",
            "select count(distinct c_int_nn) over (partition by cast(c_varchar_nn as decimal(10,2)) " +
                    "order by upper(k_varchar)) from t_distinct_expr_win",
            "select sum(distinct cast(k_varchar as int)) over (order by k_int) from t_distinct_expr_win",
    };

    // A DISTINCT window argument that is an expression is pushed into the projection of the window input.
    // It reads the output of that input, but was put into its projection as is, which is evaluated over the input
    // of the projection. When the input already had a projection (upper(k_varchar) for the ORDER BY), the pushed-down
    // cast read a column that does not exist there: the statistics of the input could not be computed and
    // shouldOptimizeFramedWindow dereferenced them ("inputStatistics" is null), or, with the rewrite forced on or
    // off, planning failed with "missing statistic of col".
    @Test
    public void testDistinctExprArgOverWindowWithProjectedInput() throws Exception {
        for (int option : new int[] {0, 1, -1}) {
            connectContext.getSessionVariable().setOptimizeDistinctAggOverFramedWindow(option);
            for (String sql : SQLS) {
                String plan = getFragmentPlan(sql);
                assertContains(plan, "ANALYTIC");
                if (sql.contains("k_varchar :: ") || sql.contains("cast(k_varchar")) {
                    // the pushed-down DISTINCT argument reads the scanned column
                    assertContains(plan, "CAST(2: k_varchar AS ");
                }
            }
        }
    }
}
