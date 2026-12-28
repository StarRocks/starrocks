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

import com.starrocks.common.FeConstants;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * SplitScanORToUnionRule splits a scan OR into a UNION ALL whose outputs include the columns only the branch
 * predicates read. When such a column has a global dictionary, every branch encodes it, so the union output must be
 * encoded too, even though the union's own projection drops it.
 */
public class LowCardinalitySplitOrUnionTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE t_dict_or (k INT NOT NULL, s1 VARCHAR(50) NOT NULL, " +
                "s2 VARCHAR(50) NOT NULL, v INT NULL) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 3 " +
                "PROPERTIES('replication_num'='1')");
        FeConstants.USE_MOCK_DICT_MANAGER = true;
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
        connectContext.getSessionVariable().setScanOrToUnionThreshold(-1);
        connectContext.getSessionVariable().setSelectRatioThreshold(-1);
    }

    @AfterAll
    public static void afterClass() {
        FeConstants.USE_MOCK_DICT_MANAGER = false;
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
        connectContext.getSessionVariable().setScanOrToUnionThreshold(50000000);
        connectContext.getSessionVariable().setSelectRatioThreshold(0.15);
    }

    @Test
    public void testPredicateOnlyDictColumnUnderSplitUnion() throws Exception {
        String[] sqls = {
                "SELECT s2 FROM t_dict_or WHERE s1 = 'a1' AND (s2 = 'b3' OR v > 9)",
                "SELECT s2 FROM t_dict_or WHERE s1 = 'a1' AND (s2 = 'b3' OR v > 9) ORDER BY s2",
                "SELECT 1 WHERE 'b3' NOT IN (SELECT s2 FROM t_dict_or WHERE s1 = 'a1')",
                "SELECT s1, s2 FROM t_dict_or WHERE s1 = 'a1' AND (s2 = 'b3' OR v > 9)",
                "SELECT v, s2 FROM t_dict_or WHERE s1 = 'a1' AND (s2 = 'b3' OR v > 9)",
        };
        for (String sql : sqls) {
            String plan = getVerboseExplain(sql);
            assertContains(plan, "UNION");
        }
    }
}
