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

package com.starrocks.sql.optimizer.statistics.scan;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ScanStatsWorkTest {
    @Test
    public void testCachedEntriesWithBoundsFitTheDefaultBudget() {
        // 122,883 cached entries took 241-274 ms for the row count and 245-291 ms with the bounds of 1 to 29 columns:
        // asking for the bounds must not push such a scan over the 500 ms budget.
        ScanStatsWork rows = new ScanStatsWork(0, 0, 122_883, false);
        ScanStatsWork bounds = new ScanStatsWork(0, 0, 122_883, true);
        assertEquals(245.8, rows.estimateMillis(), 0.1);
        assertTrue(bounds.estimateMillis() > rows.estimateMillis());
        assertTrue(bounds.estimateMillis() < 500, String.valueOf(bounds.estimateMillis()));
    }

    @Test
    public void testColdManifestsDominate() {
        ScanStatsWork cold = new ScanStatsWork(10, 1000, false);
        assertEquals(10 * 20.0 + 1000 * 20.0 / 1000, cold.estimateMillis(), 1e-9);
    }
}
