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

package com.starrocks.sql.optimizer.statistics;

import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.Status;
import com.starrocks.metric.MetricRepo;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.statistic.StatisticExecutor;
import com.starrocks.thrift.TGlobalDict;
import com.starrocks.thrift.TStatisticData;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

// Drives CacheDictManager's real loader against a catalog table, with the [_META_] scan itself mocked.
public class CacheDictManagerTabletLimitTest extends PlanTestBase {
    private static final String TABLE = "dict_tablet_limit_t";
    // 2 partitions x 3 buckets
    private static final int TABLET_NUM = 6;
    private static final ColumnId COLUMN = ColumnId.create("s1");
    private static final long DICT_VERSION = 100L;

    private int savedMaxTablets;
    private AtomicInteger scans;
    private AtomicInteger tabletChecks;
    private CacheDictManager mgr;
    private OlapTable table;

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE `" + TABLE + "` (\n" +
                "  `k1` int NULL,\n" +
                "  `s1` varchar(10) NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "PARTITION BY RANGE(`k1`) (\n" +
                "  PARTITION p1 VALUES LESS THAN (\"10\"),\n" +
                "  PARTITION p2 VALUES LESS THAN (\"20\")\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
    }

    @BeforeEach
    public void setUp() {
        savedMaxTablets = Config.dict_collect_max_tablets;
        scans = new AtomicInteger();
        tabletChecks = new AtomicInteger();
        mgr = new CacheDictManager();
        table = getOlapTable(TABLE);
        table.maySetDatabaseId(connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test").getId());
        new MockUp<StatisticExecutor>() {
            @Mock
            public Pair<List<TStatisticData>, Status> queryDictSync(Long dbId, Long tableId, ColumnId columnId) {
                scans.incrementAndGet();
                TGlobalDict dict = new TGlobalDict();
                dict.setIds(List.of(1));
                dict.setStrings(List.of(ByteBuffer.wrap("a".getBytes(StandardCharsets.UTF_8))));
                TStatisticData data = new TStatisticData();
                data.setDict(dict);
                data.setMeta_version(DICT_VERSION);
                return Pair.create(List.of(data), Status.OK);
            }
        };
        new MockUp<ColumnMinMaxMgr>() {
            @Mock
            long countMetaScanTablets(Invocation invocation, OlapTable olapTable) {
                long tabletNum = invocation.proceed(olapTable);
                tabletChecks.incrementAndGet();
                return tabletNum;
            }
        };
    }

    @AfterEach
    public void tearDown() {
        Config.dict_collect_max_tablets = savedMaxTablets;
    }

    private boolean lookup(long version) {
        return mgr.hasGlobalDict(table, COLUMN, version);
    }

    private void awaitDict() {
        await().atMost(30, TimeUnit.SECONDS).until(() -> lookup(DICT_VERSION));
    }

    @Test
    public void testTableOverTheLimitIsNotScanned() {
        Config.dict_collect_max_tablets = TABLET_NUM - 1;
        // Keep looking up until the loader has checked the table more than once: a skip is not remembered.
        await().atMost(30, TimeUnit.SECONDS).until(() -> {
            assertFalse(lookup(DICT_VERSION));
            return tabletChecks.get() >= 2;
        });
        assertEquals(0, scans.get());

        // A raised limit applies without a restart or a load.
        Config.dict_collect_max_tablets = TABLET_NUM;
        awaitDict();
        assertEquals(1, scans.get());
    }

    private static long collectCount(String result) {
        return MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT.getMetric(result).getValue();
    }

    // A collection that is skipped for the limit scanned nothing: it is not counted as a collection, not even
    // as failed. The collection that runs once the limit is raised is counted as collected.
    @Test
    public void testASkippedCollectionIsNotCounted() {
        boolean savedInit = MetricRepo.hasInit;
        MetricRepo.hasInit = true;
        try {
            long failed = collectCount(CacheDictManager.COLLECT_FAILED);
            long collected = collectCount(CacheDictManager.COLLECT_COLLECTED);
            Config.dict_collect_max_tablets = TABLET_NUM - 1;
            await().atMost(30, TimeUnit.SECONDS).until(() -> {
                assertFalse(lookup(DICT_VERSION));
                return tabletChecks.get() >= 2;
            });
            assertEquals(failed, collectCount(CacheDictManager.COLLECT_FAILED));
            assertEquals(collected, collectCount(CacheDictManager.COLLECT_COLLECTED));

            Config.dict_collect_max_tablets = TABLET_NUM;
            awaitDict();
            assertEquals(collected + 1, collectCount(CacheDictManager.COLLECT_COLLECTED));
            assertEquals(failed, collectCount(CacheDictManager.COLLECT_FAILED));
        } finally {
            MetricRepo.hasInit = savedInit;
        }
    }

    @Test
    public void testNonPositiveLimitIsDisabled() {
        Config.dict_collect_max_tablets = 0;
        awaitDict();
        assertEquals(1, scans.get());
        assertEquals(0, tabletChecks.get());
    }

    @Test
    public void testCachedDictIsUsedOverTheLimitUntilItIsStale() {
        Config.dict_collect_max_tablets = TABLET_NUM;
        awaitDict();
        assertEquals(1, scans.get());

        Config.dict_collect_max_tablets = TABLET_NUM - 1;
        assertTrue(lookup(DICT_VERSION));
        assertTrue(mgr.getGlobalDict(table.getId(), COLUMN).isPresent());

        // Newer data: the dict is dropped and not collected again.
        int checks = tabletChecks.get();
        await().atMost(30, TimeUnit.SECONDS).until(() -> {
            assertFalse(lookup(DICT_VERSION + 1));
            return tabletChecks.get() > checks;
        });
        assertEquals(1, scans.get());
    }
}
