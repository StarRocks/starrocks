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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The rewrite of a DISTINCT aggregate over a framed window groups by the window keys and the DISTINCT argument.
 * When one expression is both a PARTITION BY and an ORDER BY key, or both a key and the DISTINCT argument, it is
 * a single column ref, and the group-by list used to hold it twice: Collectors.toMap threw "Duplicate key".
 */
public class DistinctWindowRepeatedKeyTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        new StarRocksAssert(connectContext).withTable("create table t_dwrk(" +
                "k_int INT NOT NULL, k_varchar VARCHAR(20) NOT NULL) duplicate key(k_int) " +
                "distributed by hash(k_int) buckets 1 properties('replication_num'='1')");
    }

    @AfterEach
    public void resetOption() {
        connectContext.getSessionVariable().setOptimizeDistinctAggOverFramedWindow(0);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // the same expression in PARTITION BY and ORDER BY
            "select count(distinct k_varchar) over (partition by cast(k_varchar as boolean) " +
                    "order by cast(k_varchar as boolean)) from t_dwrk",
            // the DISTINCT argument is the PARTITION BY key
            "select sum(distinct (cast(k_varchar as boolean) = k_varchar)) over (" +
                    "partition by cast(k_varchar as boolean) = k_varchar order by k_varchar is null) from t_dwrk",
            // the DISTINCT argument is the ORDER BY key
            "select count(distinct k_int) over (order by k_int) from t_dwrk",
            // the same column twice in PARTITION BY
            "select count(distinct k_varchar) over (partition by k_int, k_int order by k_varchar) from t_dwrk",
            // both at once
            "select count(distinct k_int) over (partition by k_int order by k_int) from t_dwrk",
    })
    public void testRepeatedWindowKeyWithForcedRewrite(String sql) throws Exception {
        connectContext.getSessionVariable().setOptimizeDistinctAggOverFramedWindow(1);
        String plan = getFragmentPlan(sql);
        // the rewrite ran: the distinct values are joined back to the input with null-safe equality
        assertContains(plan, "<=>");
        assertContains(plan, "ANALYTIC");
    }
}
