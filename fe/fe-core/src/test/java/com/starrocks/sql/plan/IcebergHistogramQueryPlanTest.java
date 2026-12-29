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

import org.junit.jupiter.api.Test;

/**
 * The histogram() aggregate reads its input in order, so the top-n under it must end in a merging exchange. A
 * statistics connection reads no statistics for the table it collects from: its scan must still get a row count.
 */
public class IcebergHistogramQueryPlanTest extends IcebergOnlyPlanTestBase {
    private static final String SQL = "SELECT histogram(`column_key`, cast(64 as int), cast(0.1 as double)) " +
            "FROM (SELECT column_key FROM (SELECT if(id in (1,2), NULL, id) as column_key " +
            "FROM iceberg0.unpartitioned_db.t0 where rand() <= 0.1 and id is not null) s " +
            "where column_key is not null ORDER BY column_key LIMIT 10000000) t";

    @Test
    public void testHistogramInputIsMergedUnderStatisticsConnection() throws Exception {
        int aggStage = connectContext.getSessionVariable().getNewPlannerAggStage();
        connectContext.getSessionVariable().setNewPlanerAggStage(1);
        connectContext.setStatisticsConnection(true);
        try {
            String plan = getFragmentPlan(SQL);
            assertContains(plan, "MERGING-EXCHANGE");
            assertContains(plan, "TOP-N");
        } finally {
            connectContext.setStatisticsConnection(false);
            connectContext.getSessionVariable().setNewPlanerAggStage(aggStage);
        }
    }
}
