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
 * The common-plan extraction fuses identical pieces into one scan. The fused scan created column refs for the real
 * columns only, so a piece that reads a virtual column (_tablet_id_, ...) was mapped to null and the rewrite failed
 * with a NullPointerException ("mapperOperator" is null).
 */
public class ReuseFusionVirtualColumnTest extends PlanTestBase {
    private static boolean enableVirtualColumns;

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        enableVirtualColumns = Config.enable_virtual_columns;
        Config.enable_virtual_columns = true;
        starRocksAssert.withTable("CREATE TABLE t_vcol (g VARCHAR(10), k INT, v INT) DUPLICATE KEY(g) " +
                "DISTRIBUTED BY HASH(g) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        connectContext.getSessionVariable().setCboExtractCommonPlan(true);
    }

    @AfterAll
    public static void afterClass() {
        Config.enable_virtual_columns = enableVirtualColumns;
        connectContext.getSessionVariable().setCboExtractCommonPlan(false);
    }

    @Test
    public void testFuseAggregationsOverVirtualColumn() throws Exception {
        String plan = getFragmentPlan("SELECT count(*) FROM (" +
                "SELECT _tablet_id_, sum(v) AS s FROM t_vcol GROUP BY _tablet_id_ UNION ALL " +
                "SELECT _tablet_id_, sum(v) AS s FROM t_vcol GROUP BY _tablet_id_) u");
        assertContains(plan, "_tablet_id_");
        assertContains(plan, "MultiCastDataSinks");

        plan = getFragmentPlan("SELECT * FROM (SELECT _tablet_id_, sum(v) AS s FROM t_vcol GROUP BY _tablet_id_) a " +
                "JOIN (SELECT _tablet_id_, max(k) AS m FROM t_vcol GROUP BY _tablet_id_) b " +
                "ON a._tablet_id_ = b._tablet_id_");
        assertContains(plan, "_tablet_id_");

        plan = getFragmentPlan("SELECT count(*) FROM (" +
                "SELECT _row_id_, v FROM t_vcol WHERE k = 1 UNION ALL SELECT _row_id_, v FROM t_vcol WHERE k = 2) u");
        assertContains(plan, "t_vcol");
    }
}
