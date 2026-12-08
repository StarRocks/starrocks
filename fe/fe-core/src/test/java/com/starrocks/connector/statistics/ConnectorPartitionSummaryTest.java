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

package com.starrocks.connector.statistics;

import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.statistic.ColumnStatsMeta;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ConnectorPartitionSummaryTest {
    private static ConnectorTableColumnStats stats(long collectedPartitions) {
        return new ConnectorTableColumnStats(ColumnStatistic.unknown(), 100, "", collectedPartitions, 0);
    }

    @Test
    public void testPartitionLimit() {
        assertTrue(ConnectorColumnStatsCacheLoader.isWithinPartitionLimit(stats(100000), 100000));
        assertFalse(ConnectorColumnStatsCacheLoader.isWithinPartitionLimit(stats(100001), 100000));
        // a backend that did not report the partition count leaves the query's LIMIT to bound it
        assertTrue(ConnectorColumnStatsCacheLoader.isWithinPartitionLimit(stats(0), 100000));
        // 0 turns the per-partition estimate off
        assertFalse(ConnectorColumnStatsCacheLoader.isWithinPartitionLimit(stats(10), 0));
    }

    @Test
    public void testSampledColumnIsSkipped() {
        LocalDateTime now = LocalDateTime.now();
        assertTrue(ConnectorColumnStatsCacheLoader.isSampled(
                new ColumnStatsMeta("c", StatsConstants.AnalyzeType.SAMPLE, now)));
        assertFalse(ConnectorColumnStatsCacheLoader.isSampled(
                new ColumnStatsMeta("c", StatsConstants.AnalyzeType.FULL, now)));
        // metadata not committed yet: not a reason to skip
        assertFalse(ConnectorColumnStatsCacheLoader.isSampled(null));
    }

    @Test
    public void testMinMaxDomain() {
        assertEquals(42, ConnectorPartitionSummaryLoader.toDouble(IntegerType.BIGINT, "42"));
        assertEquals(Utils.getLongFromDateTime(LocalDateTime.of(2026, 10, 28, 1, 2, 3)),
                ConnectorPartitionSummaryLoader.toDouble(DateType.DATETIME, "2026-10-28 01:02:03"));
        assertEquals(Utils.getLongFromDateTime(LocalDateTime.of(2026, 10, 28, 0, 0, 0)),
                ConnectorPartitionSummaryLoader.toDouble(DateType.DATE, "2026-10-28"));
        assertTrue(Double.isNaN(ConnectorPartitionSummaryLoader.toDouble(IntegerType.BIGINT, "")));
        assertTrue(Double.isNaN(ConnectorPartitionSummaryLoader.toDouble(IntegerType.BIGINT, null)));
        assertTrue(Double.isNaN(ConnectorPartitionSummaryLoader.toDouble(IntegerType.BIGINT, "not a number")));
    }
}
