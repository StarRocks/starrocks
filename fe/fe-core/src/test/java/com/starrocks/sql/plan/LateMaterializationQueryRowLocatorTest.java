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

import com.starrocks.common.Config;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Global late materialization re-uses the query's own _tablet_id_ (or other hidden row locator column) as the scan's
 * row locator. A projection that already passes that column through must not pass the locator as a second plain
 * reference to it, or the plan is rejected with "Operator ... has reused column".
 */
public class LateMaterializationQueryRowLocatorTest extends PlanTestBase {
    private static boolean enableVirtualColumns;

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        enableVirtualColumns = Config.enable_virtual_columns;
        Config.enable_virtual_columns = true;
        // s is a string column, so the cost-based gate keeps late materialization on for this table
        starRocksAssert.withTable("CREATE TABLE t_lm (id INT NOT NULL, k INT NULL, v DECIMAL(18,6) NULL, " +
                "ts DATETIME NULL, s VARCHAR(100) NULL) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 3 " +
                "PROPERTIES('replication_num'='1')");
        connectContext.getSessionVariable().setEnableGlobalLateMaterialization(true);
    }

    @AfterAll
    public static void afterClass() {
        Config.enable_virtual_columns = enableVirtualColumns;
        connectContext.getSessionVariable().setEnableGlobalLateMaterialization(false);
    }

    @Test
    public void testQueryReadsRowLocatorColumn() throws Exception {
        String[] sqls = {
                "SELECT _tablet_id_, id, v, ts, s, v IN (SELECT v FROM t_lm tr2) AS x FROM t_lm LIMIT 10",
                "SELECT _tablet_id_, _row_id_, id, ts, s, v IN (SELECT v FROM t_lm tr2) AS x FROM t_lm LIMIT 10",
        };
        for (String sql : sqls) {
            // planning validates the plan, which rejects a projection mapping two outputs to one column
            String plan = getFragmentPlan(sql);
            assertContains(plan, "FETCH");
            assertContains(plan, "clone(");
        }
    }

    @Test
    public void testVirtualColumnIsNotFetchedLater() throws Exception {
        // a virtual column is produced by the scan, the BE cannot fetch it by row id ("invalid field name")
        String plan = getVerboseExplain("SELECT _rowset_id_, _segment_id_, id, v, ts, k, s, " +
                "v IN (SELECT v FROM t_lm tr2) AS x FROM t_lm LIMIT 10");
        assertContains(plan, "FETCH");
        assertNotContains(plan, "=> [_rowset_id_");
        assertNotContains(plan, "=> [_segment_id_");
    }
}
