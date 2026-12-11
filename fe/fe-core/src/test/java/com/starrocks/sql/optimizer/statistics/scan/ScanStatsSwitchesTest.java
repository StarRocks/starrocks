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

import com.starrocks.common.Config;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ScanStatsSwitchesTest {
    private static ScanStatsSwitches switches(boolean incremental, boolean blocked, boolean singleTable,
                                              boolean limited) {
        return new ScanStatsSwitches(incremental, blocked, singleTable, limited);
    }

    @Test
    public void testFileSourceOff() {
        assertFalse(switches(false, false, false, false).fileSourceOff());
        assertTrue(switches(true, false, false, false).fileSourceOff());
        assertTrue(switches(false, false, false, true).fileSourceOff());
        // the blacklist and the single-table switch gate the metadata, not the file-level source
        assertFalse(switches(false, true, true, false).fileSourceOff());
    }

    @Test
    public void testMetadataAllowed() {
        assertTrue(switches(false, false, false, false).metadataAllowed());
        assertFalse(switches(false, true, false, false).metadataAllowed());
        assertFalse(switches(false, false, true, false).metadataAllowed());
        // incremental reads and limits do not gate the table-format metadata
        assertTrue(switches(true, false, false, true).metadataAllowed());
    }

    @Test
    public void testIcebergBudgetTakesPrecedenceOverTheExternalOne() {
        long iceberg = Config.iceberg_scan_stats_planning_budget_ms;
        long external = Config.external_scan_stats_planning_budget_ms;
        try {
            Config.external_scan_stats_planning_budget_ms = 1000;
            Config.iceberg_scan_stats_planning_budget_ms = 250;
            assertEquals(250, ScanStatsSwitches.configuredIcebergFileSourceBudgetMs());

            // the legacy name still applies while the Iceberg one is at its default
            Config.iceberg_scan_stats_planning_budget_ms = Config.DEFAULT_ICEBERG_SCAN_STATS_BUDGET_MS;
            assertEquals(1000, ScanStatsSwitches.configuredIcebergFileSourceBudgetMs());

            Config.iceberg_scan_stats_planning_budget_ms = 0;
            assertEquals(0, ScanStatsSwitches.configuredIcebergFileSourceBudgetMs());
        } finally {
            Config.iceberg_scan_stats_planning_budget_ms = iceberg;
            Config.external_scan_stats_planning_budget_ms = external;
        }
    }
}
