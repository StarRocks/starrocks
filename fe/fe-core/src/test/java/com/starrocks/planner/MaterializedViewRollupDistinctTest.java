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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * COUNT(DISTINCT f(k)) rolled up from a materialized view that groups by k: the distinct values of f(k) must be
 * counted, not those of k.
 */
public class MaterializedViewRollupDistinctTest extends MaterializedViewTestBase {

    @AfterEach
    public void resetVariables() {
        connectContext.getSessionVariable().setNewPlanerAggStage(0);
    }

    @Test
    public void testDistinctExpressionOfGroupingKey() throws Exception {
        starRocksAssert.withTable("create table rd_t (k int not null, g int, s varchar(20) not null, v int) " +
                "duplicate key(k) distributed by hash(k) buckets 2 properties('replication_num'='1')");
        starRocksAssert.withMaterializedView("create materialized view rd_mv distributed by random " +
                "refresh deferred manual properties('replication_num'='1') " +
                "as select g, s, sum(v) sv from rd_t group by g, s");
        String[] sqls = {
                "select count(distinct split_part(s, 'a', 1)) from rd_t",
                "select g, count(distinct split_part(s, 'a', 1)) from rd_t group by g",
                "select g, count(distinct split_part(s, 'a', 1)), sum(v) from rd_t group by g",
                "select g + 1, count(distinct split_part(s, 'a', 1)) from rd_t group by g + 1",
        };
        // the plans that group by the distinct columns first
        for (int stage = 3; stage <= 4; stage++) {
            connectContext.getSessionVariable().setNewPlanerAggStage(stage);
            for (String sql : sqls) {
                String plan = getFragmentPlan(sql);
                assertContains(plan, "rd_mv");
                assertContains(plan, " : split_part(");
                assertNotContains(plan, "count(split_part(");
            }
        }
        // the projection does not keep the columns of the mv that are not used
        String scan = getFragmentPlan(sqls[0]).split("0:OlapScanNode")[0];
        scan = scan.substring(scan.lastIndexOf(":Project"));
        assertContains(scan, " : split_part(");
        assertNotContains(scan, ": sv");
        assertNotContains(scan, ": g\n");
        // an argument that is a column already is used as it is
        assertContains(getFragmentPlan("select count(distinct s) from rd_t"), "rd_mv");
    }
}
