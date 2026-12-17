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
package com.starrocks.connector.partitiontraits;

import com.google.common.collect.ImmutableMap;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.hive.Partition;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public class PartitionTraitsRefreshTsUnitTest {

    /**
     * maxPartitionRefreshTs() must return epoch millis: Hive partition modified times are epoch
     * seconds (transient_lastDdlTime, default SECONDS unit), so they must be converted, otherwise the
     * MV rewrite staleness gap against the wall-clock-millis confirmed baseline is hugely negative
     * and the MV is judged fresh forever.
     */
    @Test
    public void testHiveMaxPartitionRefreshTsNormalizedToMillis() {
        new MockUp<HivePartitionTraits>() {
            @Mock
            public Map<String, PartitionInfo> getPartitionNameWithPartitionInfo() {
                PartitionInfo p1 = () -> 1_700_000_000L; // epoch seconds
                PartitionInfo p2 = () -> 1_700_000_600L; // epoch seconds, the max
                return ImmutableMap.of("p1", p1, "p2", p2);
            }
        };
        HivePartitionTraits traits = new HivePartitionTraits();
        Assertions.assertEquals(Optional.of(1_700_000_600_000L), traits.maxPartitionRefreshTs());
    }

    /** Paimon already reports millis (unit override): the conversion must be an identity. */
    @Test
    public void testPaimonMaxPartitionRefreshTsIdentity() {
        new MockUp<PaimonPartitionTraits>() {
            @Mock
            public Map<String, PartitionInfo> getPartitionNameWithPartitionInfo() {
                PartitionInfo p = new PartitionInfo() {
                    @Override
                    public long getModifiedTime() {
                        return 1_700_000_600_000L; // already millis
                    }

                    @Override
                    public TimeUnit getModifiedTimeUnit() {
                        return TimeUnit.MILLISECONDS;
                    }
                };
                return ImmutableMap.of("p", p);
            }
        };
        PaimonPartitionTraits traits = new PaimonPartitionTraits();
        Assertions.assertEquals(Optional.of(1_700_000_600_000L), traits.maxPartitionRefreshTs());
    }

    /**
     * JDBC partition modified times come from java.sql.Timestamp.getTime() (epoch millis) and the
     * Partition class declares MILLISECONDS accordingly: the contract conversion must be an identity.
     */
    @Test
    public void testJdbcMaxPartitionRefreshTsIdentity() {
        new MockUp<JDBCPartitionTraits>() {
            @Mock
            public Map<String, PartitionInfo> getPartitionNameWithPartitionInfo() {
                return ImmutableMap.of("p",
                        new com.starrocks.connector.jdbc.Partition("p", 1_700_000_600_000L));
            }
        };
        JDBCPartitionTraits traits = new JDBCPartitionTraits();
        Assertions.assertEquals(Optional.of(1_700_000_600_000L), traits.maxPartitionRefreshTs());
    }

    private static final long T1 = 1_700_000_000L; // epoch seconds
    private static final long T2 = 1_700_086_400L; // epoch seconds, one day after T1

    private static Partition hivePartition(Long lastDdlTime, long createTime) {
        Map<String, String> params = lastDdlTime == null ? ImmutableMap.of()
                : ImmutableMap.of(Partition.TRANSIENT_LAST_DDL_TIME, String.valueOf(lastDdlTime));
        return Partition.builder().setParams(params).setCreateTime(createTime).build();
    }

    private static void mockHivePartitions(Map<String, PartitionInfo> partitions) {
        new MockUp<HivePartitionTraits>() {
            @Mock
            public Map<String, PartitionInfo> getPartitionNameWithPartitionInfo() {
                return partitions;
            }
        };
    }

    private static LocalDateTime toLocalDateTime(long epochSeconds) {
        return LocalDateTime.ofInstant(Instant.ofEpochSecond(epochSeconds), Clock.systemDefaultZone().getZone());
    }

    /**
     * A partition added without transient_lastDdlTime (for example straight through the Glue API) still moves the
     * table's last update time forward, through its create time. Before, it counted as 0 and the last update time
     * stayed at the newest partition that had the parameter (T1), so statistics analyzed after T1 were "up to date"
     * forever.
     */
    @Test
    public void testHiveTableLastUpdateTimeFallsBackToCreateTime() {
        Partition p1 = hivePartition(T1, T1);
        Partition p2 = hivePartition(null, T2);
        mockHivePartitions(ImmutableMap.of("p1", p1, "p2", p2));
        HivePartitionTraits traits = new HivePartitionTraits();

        Assertions.assertEquals(toLocalDateTime(T2 + 60), traits.getTableLastUpdateTime(60));

        // MV refresh and the metadata cache keep reading the raw transient_lastDdlTime
        Assertions.assertEquals(0L, p2.getModifiedTime());
        Assertions.assertEquals(T2, p2.getStatisticsModifiedTime());
        Assertions.assertEquals(Optional.of(T1 * 1000), traits.maxPartitionRefreshTs());
    }

    /** Every partition has transient_lastDdlTime: it wins over the create time, as before. */
    @Test
    public void testHiveTableLastUpdateTimeUsesLastDdlTimeWhenPresent() {
        mockHivePartitions(ImmutableMap.of(
                "p1", hivePartition(T1, T2 + 3600), // a later create time must not win over the parameter
                "p2", hivePartition(T2, T1)));
        HivePartitionTraits traits = new HivePartitionTraits();

        Assertions.assertEquals(toLocalDateTime(T2 + 60), traits.getTableLastUpdateTime(60));
    }

    /** No transient_lastDdlTime and no create time: the partition still counts as 0 and is ignored, as before. */
    @Test
    public void testHiveTableLastUpdateTimeIgnoresPartitionWithoutAnyTime() {
        mockHivePartitions(ImmutableMap.of("p1", hivePartition(T1, T1), "p2", hivePartition(null, 0)));
        HivePartitionTraits traits = new HivePartitionTraits();
        Assertions.assertEquals(toLocalDateTime(T1 + 60), traits.getTableLastUpdateTime(60));

        mockHivePartitions(ImmutableMap.of("p1", hivePartition(null, 0)));
        Assertions.assertNull(new HivePartitionTraits().getTableLastUpdateTime(60));
    }

    /** The partitions an incremental analyze collects use the same fallback as the table's last update time. */
    @Test
    public void testHiveUpdatedPartitionNamesFallBackToCreateTime() {
        mockHivePartitions(ImmutableMap.of(
                "p1", hivePartition(T1, T1),
                "p2", hivePartition(null, T2),
                "p3", hivePartition(null, 0)));
        HivePartitionTraits traits = new HivePartitionTraits();

        LocalDateTime analyzedBetween = toLocalDateTime(T1 + 3600);
        Assertions.assertEquals(Set.of("p2"), traits.getUpdatedPartitionNames(analyzedBetween, 60));
    }
}
