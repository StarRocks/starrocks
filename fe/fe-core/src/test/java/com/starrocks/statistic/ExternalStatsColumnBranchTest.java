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

package com.starrocks.statistic;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ExternalStatsColumnBranchTest {
    @Test
    public void testColumnsPerBranch() {
        // parallelism 1 keeps the single all-column aggregation.
        Assertions.assertEquals(23, ExternalFullStatisticsCollectJob.columnsPerBranch(23, 1, 0));
        Assertions.assertEquals(23, ExternalFullStatisticsCollectJob.columnsPerBranch(23, 1, 4));

        // 23 columns with parallelism 6 and minimum width 4 -> 6 branches of 4 columns (last 3).
        Assertions.assertEquals(4, ExternalFullStatisticsCollectJob.columnsPerBranch(23, 6, 4));

        // Minimum width caps the branch count: parallelism 16 with min width 4 -> 6 branches.
        Assertions.assertEquals(4, ExternalFullStatisticsCollectJob.columnsPerBranch(23, 16, 4));

        // Without a minimum, width is derived from parallelism.
        Assertions.assertEquals(2, ExternalFullStatisticsCollectJob.columnsPerBranch(23, 16, 0));
        Assertions.assertEquals(3, ExternalFullStatisticsCollectJob.columnsPerBranch(7, 3, 0));

        // parallelism 4 with min width 4 -> ceil(23/4)=6 columns per branch, 4 branches.
        Assertions.assertEquals(6, ExternalFullStatisticsCollectJob.columnsPerBranch(23, 4, 4));

        // Single-column table never splits.
        Assertions.assertEquals(1, ExternalFullStatisticsCollectJob.columnsPerBranch(1, 16, 0));

        // Keep the stats-session CTE limit above the maximum number of branch CTEs.
        Assertions.assertEquals(17, ExternalFullStatisticsCollectJob.statsJobCteMaxLimit(10, 16));
        Assertions.assertEquals(10, ExternalFullStatisticsCollectJob.statsJobCteMaxLimit(10, 1));
        Assertions.assertEquals(64, ExternalFullStatisticsCollectJob.statsJobCteMaxLimit(64, 16));

        // Split the configured DOP budget across branches (matching the old UNION-ALL tail behavior),
        // capped by the branch pipeline_dop config (default 4).
        Assertions.assertEquals(8, ExternalFullStatisticsCollectJob.pipelineDopForTask(0, 8, 4));
        Assertions.assertEquals(8, ExternalFullStatisticsCollectJob.pipelineDopForTask(1, 8, 4));
        Assertions.assertEquals(4, ExternalFullStatisticsCollectJob.pipelineDopForTask(2, 8, 4));
        Assertions.assertEquals(4, ExternalFullStatisticsCollectJob.pipelineDopForTask(2, 16, 4));
        Assertions.assertEquals(4, ExternalFullStatisticsCollectJob.pipelineDopForTask(3, 16, 4));
        Assertions.assertEquals(1, ExternalFullStatisticsCollectJob.pipelineDopForTask(12, 16, 4));
        Assertions.assertEquals(1, ExternalFullStatisticsCollectJob.pipelineDopForTask(2, 8, 0));
    }
}
