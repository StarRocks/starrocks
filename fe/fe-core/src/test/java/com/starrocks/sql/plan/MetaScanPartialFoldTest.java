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

import com.starrocks.sql.optimizer.base.ColumnIdentifier;
import com.starrocks.sql.optimizer.statistics.ColumnMinMaxMgr;
import com.starrocks.sql.optimizer.statistics.IMinMaxStatsMgr;
import com.starrocks.sql.optimizer.statistics.StatsVersion;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Optional;

/**
 * RewriteSimpleAggToMetaScanRule folds the aggregates it can answer from metadata (count, cached min / max) and
 * keeps the others. The project above the remaining aggregation listed only the folded constants, so a sort or
 * window above that reads a kept aggregate failed ("Input dependency cols check failed" / "slot_id N not found").
 */
public class MetaScanPartialFoldTest extends PlanTestBase {

    @BeforeEach
    public void enableRule() {
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(true);
        new MockUp<ColumnMinMaxMgr>() {
            @Mock
            public Optional<IMinMaxStatsMgr.ColumnMinMax> getStats(ColumnIdentifier identifier, StatsVersion version) {
                // v3 is answered from the cached min / max, v2 is not
                if (identifier.getColumnName().getId().equals("v3")) {
                    return Optional.of(new IMinMaxStatsMgr.ColumnMinMax("1", "200"));
                }
                return Optional.empty();
            }
        };
    }

    @AfterEach
    public void disableRule() {
        connectContext.getSessionVariable().setEnableRewriteSimpleAggToMetaScan(false);
    }

    @Test
    public void testKeptAggregateReadAboveTheFold() throws Exception {
        String[] sqls = {
                "SELECT max(v3), row_number() OVER (ORDER BY max(v2)) FROM t0",
                "SELECT max(v3), max(v2), row_number() OVER (ORDER BY max(v2)) FROM t0",
                "SELECT max(v3) FROM t0 ORDER BY max(v2), row_number() OVER (ORDER BY max(v3))",
                "SELECT min(v3), row_number() OVER (ORDER BY min(v2)) FROM t0",
        };
        for (String sql : sqls) {
            String plan = getFragmentPlan(sql);
            assertContains(plan, "(2: v2)");
        }
    }
}
