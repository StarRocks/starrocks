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
package com.starrocks.server;

import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

public class MetadataScanStatsSourcesTest {
    @Test
    public void testParseUpdateTimeOfCachedStatistics() {
        assertEquals(LocalDateTime.of(2026, 12, 6, 16, 59, 20),
                MetadataScanStatsSources.parseUpdateTime("2026-12-06 16:59:20"));
        assertEquals(LocalDateTime.of(2026, 12, 6, 16, 59, 20, 500_000_000),
                MetadataScanStatsSources.parseUpdateTime("2026-12-06 16:59:20.5"));
        // statistics without a time, or one that is not a datetime, give no time to compare snapshots with
        assertNull(MetadataScanStatsSources.parseUpdateTime(null));
        assertNull(MetadataScanStatsSources.parseUpdateTime(""));
        assertNull(MetadataScanStatsSources.parseUpdateTime("not a time"));
    }
}
