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

package com.starrocks.connector.delta;

import com.starrocks.catalog.Column;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.type.CharType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public class DeltaLakeFileStatsTest {
    private StructType schema;

    private static void checkColumnStatisticsEqual(ColumnStatistic left, ColumnStatistic right) {
        Assertions.assertEquals(left.toString(), right.toString());
        Assertions.assertEquals(left.getMinString(), right.getMinString());
        Assertions.assertEquals(left.getMaxString(), right.getMaxString());
    }

    @BeforeEach
    public void setUp() throws Exception {
        schema = new StructType()
                .add("c_int", IntegerType.INTEGER)
                .add("c_char", StringType.STRING)
                .add("c_string", StringType.STRING);
    }

    @Test
    public void testGetMinMaxString() {
        Map<String, Object> minValues = new HashMap<>() {
            {
                put("c_char", "char_111");
                put("c_string", "string_111");
            }
        };

        Map<String, Object> maxValues = new HashMap<>() {
            {
                put("c_char", "char_999");
                put("c_string", "string_999");
            }
        };

        Map<String, Object> nullCounts = new HashMap<>() {
            {
                put("c_char", 0d);
                put("c_string", 0d);
            }
        };

        Set<String> nonPartitionPrimitiveColumns = new HashSet<>() {
            {
                add("c_int");
                add("c_char");
                add("c_string");
            }
        };

        DeltaLakeAddFileStatsSerDe stat = new DeltaLakeAddFileStatsSerDe(10, minValues, maxValues, nullCounts);
        DeltaLakeFileStats stats = new DeltaLakeFileStats(schema, nonPartitionPrimitiveColumns,
                null, stat, null, 10, 4096);

        ColumnStatistic columnStatistic = stats.fillColumnStats(new Column("c_char", CharType.CHAR));
        ColumnStatistic checkStatistic = new ColumnStatistic(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY,
                0, 16, 1, null, ColumnStatistic.StatisticType.UNKNOWN);
        checkStatistic.setMinString("char_111");
        checkStatistic.setMaxString("char_999");
        checkColumnStatisticsEqual(checkStatistic, columnStatistic);

        columnStatistic = stats.fillColumnStats(new Column("c_string", com.starrocks.type.StringType.STRING));
        checkStatistic = new ColumnStatistic(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY,
                0, 16, 1, null, ColumnStatistic.StatisticType.UNKNOWN);
        checkStatistic.setMinString("string_111");
        checkStatistic.setMaxString("string_999");
        checkColumnStatisticsEqual(checkStatistic, columnStatistic);
    }

    @Test
    public void testUpdateStringStats() {
        Map<String, Object> minValues1 = new HashMap<>() {
            {
                put("c_string", "string_111");
            }
        };
        Map<String, Object> minValues2 = new HashMap<>() {
            {
                put("c_string", "string_000");
            }
        };
        Map<String, Object> minValues3 = new HashMap<>() {
            {
                put("c_string", "string_222");
            }
        };

        Map<String, Object> maxValues1 = new HashMap<>() {
            {
                put("c_string", "string_555");
            }
        };
        Map<String, Object> maxValues2 = new HashMap<>() {
            {
                put("c_string", "string_444");
            }
        };
        Map<String, Object> maxValues3 = new HashMap<>() {
            {
                put("c_string", "string_666");
            }
        };

        Map<String, Object> nullCounts1 = new HashMap<>() {
            {
                put("c_string", 0d);
            }
        };
        Map<String, Object> nullCounts2 = new HashMap<>() {
            {
                put("c_string", 0d);
            }
        };
        Map<String, Object> nullCounts3 = new HashMap<>() {
            {
                put("c_string", 0d);
            }
        };

        Set<String> nonPartitionPrimitiveColumns = new HashSet<>() {
            {
                add("c_string");
            }
        };

        DeltaLakeAddFileStatsSerDe stat1 = new DeltaLakeAddFileStatsSerDe(10, minValues1, maxValues1, nullCounts1);
        DeltaLakeFileStats stats = new DeltaLakeFileStats(schema, nonPartitionPrimitiveColumns, null,
                stat1, null, 10, 4096);

        DeltaLakeAddFileStatsSerDe stat2 = new DeltaLakeAddFileStatsSerDe(10, minValues2, maxValues2, nullCounts2);
        stats.update(stat2, null, 10, 4096);

        DeltaLakeAddFileStatsSerDe stat3 = new DeltaLakeAddFileStatsSerDe(10, minValues3, maxValues3, nullCounts3);
        stats.update(stat3, null, 10, 4096);

        ColumnStatistic checkStatistic = new ColumnStatistic(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY,
                0, 16, 1, null, ColumnStatistic.StatisticType.UNKNOWN);
        checkStatistic.setMinString("string_000");
        checkStatistic.setMaxString("string_666");
        checkColumnStatisticsEqual(checkStatistic,
                stats.fillColumnStats(new Column("c_string", com.starrocks.type.StringType.STRING)));
    }

    // The Delta protocol writes a NULL partition value as null or "".
    @Test
    public void testEmptyPartitionValueIsNull() {
        StructType partitioned = new StructType().add("c_int", IntegerType.INTEGER).add("p", IntegerType.INTEGER);
        DeltaLakeAddFileStatsSerDe stat = new DeltaLakeAddFileStatsSerDe(10, Map.<String, Object>of("c_int", 1),
                Map.<String, Object>of("c_int", 9), Map.<String, Object>of("c_int", 0d));
        DeltaLakeFileStats stats = new DeltaLakeFileStats(partitioned, Set.of("c_int"), Set.of("p"), stat,
                Map.of("p", ""), 10, 4096);
        stats.update(stat, Map.of("p", "7"), 10, 4096);

        ColumnStatistic p = stats.fillColumnStats(new Column("p", com.starrocks.type.IntegerType.INT));
        Assertions.assertEquals(7d, p.getMinValue());
        Assertions.assertEquals(7d, p.getMaxValue());
        Assertions.assertEquals(0.5, p.getNullsFraction());
    }

    // A TIMESTAMP partition value in the standard form is a wall clock, the same in every session; one in the
    // ISO-8601 form is an instant, which a scan reads as its wall clock in the session zone. Both bounds are that
    // wall clock, encoded as UTC, whatever the FE's time zone.
    @Test
    public void testTimestampPartitionValueStats() {
        assertTimestampPartitionBounds("UTC", "2024-03-31T01:30:00Z", "2024-03-31T02:30:00Z");
        // 2024-03-31T01:30:00Z is 09:30 in Asia/Shanghai, past the standard-form 02:30
        assertTimestampPartitionBounds("Asia/Shanghai", "2024-03-31T02:30:00Z", "2024-03-31T09:30:00Z");
    }

    private static void assertTimestampPartitionBounds(String timeZone, String min, String max) {
        StructType partitioned = new StructType().add("c_int", IntegerType.INTEGER).add("p", TimestampType.TIMESTAMP);
        DeltaLakeAddFileStatsSerDe stat = new DeltaLakeAddFileStatsSerDe(10, Map.<String, Object>of("c_int", 1),
                Map.<String, Object>of("c_int", 9), Map.<String, Object>of("c_int", 0d));
        ConnectContext ctx = new ConnectContext();
        ctx.getSessionVariable().setTimeZone(timeZone);
        ctx.setThreadLocalInfo();
        DeltaLakeFileStats stats;
        try {
            stats = new DeltaLakeFileStats(partitioned, Set.of("c_int"), Set.of("p"), stat,
                    Map.of("p", "2024-03-31T01:30:00.000000Z"), 10, 4096);
            stats.update(stat, Map.of("p", "2024-03-31 02:30:00"), 10, 4096);
        } finally {
            ConnectContext.remove();
        }

        ColumnStatistic p = stats.fillColumnStats(new Column("p", com.starrocks.type.DateType.DATETIME));
        Assertions.assertEquals((double) Instant.parse(min).getEpochSecond(), p.getMinValue(), timeZone);
        Assertions.assertEquals((double) Instant.parse(max).getEpochSecond(), p.getMaxValue(), timeZone);
    }
}
