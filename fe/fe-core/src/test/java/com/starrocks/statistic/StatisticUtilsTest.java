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

import com.starrocks.catalog.Type;
import com.starrocks.common.Config;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.system.SystemInfoService;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
<<<<<<< HEAD
=======
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
>>>>>>> 7a2b480 ([BugFix] Collect external partitions committed while an incremental analyze runs, and bound partition lists in stats logs (#87598))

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
<<<<<<< HEAD
=======
    public void testSummarizeNamesForLogIsBounded() {
        Assertions.assertEquals("null", StatisticUtils.summarizeNamesForLog(null));
        Assertions.assertEquals("0 []", StatisticUtils.summarizeNamesForLog(List.of()));
        Assertions.assertEquals("2 [p0, p1]", StatisticUtils.summarizeNamesForLog(List.of("p0", "p1")));

        List<String> many = new ArrayList<>();
        for (int i = 0; i < 55_000; i++) {
            many.add("par_col=" + i);
        }
        String summary = StatisticUtils.summarizeNamesForLog(many);
        Assertions.assertTrue(summary.startsWith("55000 [par_col=0, par_col=1, "), summary);
        Assertions.assertTrue(summary.endsWith("par_col=9, ...]"), summary);
        Assertions.assertFalse(summary.contains("par_col=10"), summary);
        Assertions.assertTrue(summary.length() < 200, summary);
    }

    @Test
    public void testHistogramNeedsAGroupableColumn() {
        // the most common values are grouped by the column
        Assertions.assertTrue(StatisticUtils.isUnsupportedHistogramColumnType(VariantType.VARIANT));
        Assertions.assertFalse(StatisticUtils.isUnsupportedHistogramColumnType(IntegerType.BIGINT));
    }

    @Test
>>>>>>> 7a2b480 ([BugFix] Collect external partitions committed while an incremental analyze runs, and bound partition lists in stats logs (#87598))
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
    void hashTableUuidForPkStorageIsDeterministicAndFixedLength() {
        String tableUuid = "iceberg.udp_abx_etl_db1_datawarehouse.tenant.account_buying_group." +
                "d6cfa1ed-0000-0000-0000-000000000000";
        String hash1 = StatisticUtils.hashTableUuidForPkStorage(tableUuid);
        String hash2 = StatisticUtils.hashTableUuidForPkStorage(tableUuid);
        Assertions.assertEquals(hash1, hash2, "hash must be deterministic for the same input");
        Assertions.assertEquals(32, hash1.length(), "murmur3_128 hex-encoded hash must be 32 chars");
        Assertions.assertTrue(hash1.length() < tableUuid.length(),
                "hash must be shorter than a realistic long Iceberg table_uuid");

        String otherTableUuid = "iceberg.udp_abx_etl_db1_datawarehouse.tenant.buying_group_member." +
                "d6cfa1ed-0000-0000-0000-000000000000";
        Assertions.assertNotEquals(hash1, StatisticUtils.hashTableUuidForPkStorage(otherTableUuid),
                "different table_uuid values must not collide for realistic inputs");
    }

    @Test
    void testFilterOnColumnWithoutStatisticType() throws Exception {
        Assertions.assertTrue(StatisticUtils.convertStatisticsToDouble(Type.VARBINARY, "abc").isEmpty());

        // Planning an equality filter on a VARBINARY column used to fail with "Error statistic type : varbinary".
        starRocksAssert.withTable("CREATE TABLE test.varbinary_filter (id INT, bin VARBINARY) " +
                "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        try {
            String plan = getFragmentPlan("SELECT id FROM test.varbinary_filter WHERE bin = X'616263'");
            assertContains(plan, "PREDICATES: 2: bin = '616263'");
        } finally {
            starRocksAssert.dropTable("test.varbinary_filter");
        }
    }
}
