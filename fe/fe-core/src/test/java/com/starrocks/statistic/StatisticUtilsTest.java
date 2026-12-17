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

import com.starrocks.common.Config;
import com.starrocks.server.RunMode;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.system.SystemInfoService;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class StatisticUtilsTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        UtFrameUtils.createMinStarRocksCluster();
        if (!starRocksAssert.databaseExist("_statistics_")) {
            StatisticsMetaManager m = new StatisticsMetaManager();
            m.createStatisticsTablesForTest();
        }
        UtFrameUtils.addMockBackend(123);
        UtFrameUtils.addMockBackend(124);
    }

    @Test
    void alterSystemTableReplicationNumIfNecessary() {
        // 1. Has sufficient backends
        new MockUp<SystemInfoService>() {
            @Mock
            public int getRetainedBackendNumber() {
                return 100;
            }
        };
        final String tableName = "column_statistics";
        Assertions.assertTrue(StatisticUtils.alterSystemTableReplicationNumIfNecessary(tableName));
        Assertions.assertFalse(StatisticUtils.alterSystemTableReplicationNumIfNecessary(tableName));
        Assertions.assertEquals("3",
                starRocksAssert.getTable(StatsConstants.STATISTICS_DB_NAME, tableName).getProperties().get(
                        "replication_num"));

        // 2. change default_replication_num
        Config.default_replication_num = 1;
        Assertions.assertTrue(StatisticUtils.alterSystemTableReplicationNumIfNecessary(tableName));
        Assertions.assertFalse(StatisticUtils.alterSystemTableReplicationNumIfNecessary(tableName));
        Assertions.assertEquals("1",
                starRocksAssert.getTable(StatsConstants.STATISTICS_DB_NAME, tableName).getProperties().get(
                        "replication_num"));
        Config.default_replication_num = 3;
        Assertions.assertTrue(StatisticUtils.alterSystemTableReplicationNumIfNecessary(tableName));

        // 3. Has no sufficient backends
        new MockUp<SystemInfoService>() {
            @Mock
            public int getRetainedBackendNumber() {
                return 1;
            }
        };
        Assertions.assertTrue(StatisticUtils.alterSystemTableReplicationNumIfNecessary(tableName));
        Assertions.assertFalse(StatisticUtils.alterSystemTableReplicationNumIfNecessary(tableName));
        Assertions.assertEquals("1",
                starRocksAssert.getTable(StatsConstants.STATISTICS_DB_NAME, tableName).getProperties().get(
                        "replication_num"));
    }

    @Test
    void testToStoredColumnName() {
        int max = StatisticUtils.COLUMN_NAME_PK_MAX_BYTES;
        Assertions.assertEquals("c1", StatisticUtils.toStoredColumnName("c1"));
        Assertions.assertEquals("", StatisticUtils.toStoredColumnName(""));

        String atLimit = "c".repeat(max);
        Assertions.assertEquals(atLimit, StatisticUtils.toStoredColumnName(atLimit));

        String overLimit = "c".repeat(max + 1);
        String hashed = StatisticUtils.toStoredColumnName(overLimit);
        Assertions.assertNotEquals(overLimit, hashed);
        Assertions.assertTrue(hashed.startsWith(StatisticUtils.HASHED_COLUMN_NAME_PREFIX), hashed);
        Assertions.assertEquals(StatisticUtils.HASHED_COLUMN_NAME_PREFIX.length() + 32, hashed.length());
    }

    @Test
    void testToStoredHistogramColumnName() {
        int max = StatisticUtils.HISTOGRAM_COLUMN_NAME_PK_MAX_BYTES;
        Assertions.assertEquals("c1", StatisticUtils.toStoredHistogramColumnName("c1"));
        Assertions.assertEquals("", StatisticUtils.toStoredHistogramColumnName(""));

        String atLimit = "c".repeat(max);
        Assertions.assertEquals(atLimit, StatisticUtils.toStoredHistogramColumnName(atLimit));

        String overLimit = "c".repeat(max + 1);
        String hashed = StatisticUtils.toStoredHistogramColumnName(overLimit);
        Assertions.assertNotEquals(overLimit, hashed);
        Assertions.assertTrue(hashed.startsWith(StatisticUtils.HASHED_COLUMN_NAME_PREFIX), hashed);
        Assertions.assertEquals(StatisticUtils.HASHED_COLUMN_NAME_PREFIX.length() + 32, hashed.length());
    }

    // A short name that looks like a stored hash must not share a row with the long name it was hashed from.
    @Test
    void testShortNameWithHashPrefixIsHashed() {
        String longName = "c".repeat(StatisticUtils.COLUMN_NAME_PK_MAX_BYTES + 1);
        String hashOfLong = StatisticUtils.toStoredColumnName(longName);

        String hashOfLookalike = StatisticUtils.toStoredColumnName(hashOfLong);
        Assertions.assertNotEquals(hashOfLong, hashOfLookalike);
        Assertions.assertTrue(hashOfLookalike.startsWith(StatisticUtils.HASHED_COLUMN_NAME_PREFIX), hashOfLookalike);
    }

    // Shared-data stats tables are UNIQUE_KEYS without a key size limit, and old rows hold raw long names.
    @Test
    void testSharedDataStoresRawNames() {
        // Reverted by JMockit when the test ends.
        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };
        String longName = "c".repeat(StatisticUtils.HISTOGRAM_COLUMN_NAME_PK_MAX_BYTES + 1);
        String prefixed = StatisticUtils.HASHED_COLUMN_NAME_PREFIX + "c1";
        Assertions.assertEquals(longName, StatisticUtils.toStoredColumnName(longName));
        Assertions.assertEquals(longName, StatisticUtils.toStoredHistogramColumnName(longName));
        Assertions.assertEquals(prefixed, StatisticUtils.toStoredColumnName(prefixed));
    }
}
