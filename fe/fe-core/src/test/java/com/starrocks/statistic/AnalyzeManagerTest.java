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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.common.Config;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.HiveMetaClient;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.plan.PlanTestBase;
import mockit.Mock;
import mockit.MockUp;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaHookLoader;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.RetryingMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.UnknownDBException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.thrift.TException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.glue.model.GlueException;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

public class AnalyzeManagerTest extends PlanTestBase {
    @Test
    public void testClearStatisticFromDroppedTable() {
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().addBasicStatsMeta(new BasicStatsMeta(
                1, 2, Lists.newArrayList(), StatsConstants.AnalyzeType.FULL,
                LocalDateTime.MIN, Maps.newHashMap()));
        Assertions.assertNotNull(GlobalStateMgr.getCurrentState().getAnalyzeMgr().getBasicStatsMetaMap().get(2L));
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().clearStatisticFromNativeDroppedTable();
        Assertions.assertNull(GlobalStateMgr.getCurrentState().getAnalyzeMgr().getBasicStatsMetaMap().get(2L));
    }

    @Test
    public void testClearStatisticFromExternalDroppedTable() {
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().addExternalBasicStatsMeta(new ExternalBasicStatsMeta(
                "catalogName", "dbName", "tableName", Lists.newArrayList(), StatsConstants.AnalyzeType.FULL,
                LocalDateTime.MIN, Maps.newHashMap()));
        Assertions.assertEquals(1, GlobalStateMgr.getCurrentState().getAnalyzeMgr().getExternalBasicStatsMetaMap().size());
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().clearStatisticFromExternalDroppedTable();
        Assertions.assertEquals(0, GlobalStateMgr.getCurrentState().getAnalyzeMgr().getExternalBasicStatsMetaMap().size());


        GlobalStateMgr.getCurrentState().getAnalyzeMgr().addExternalBasicStatsMeta(new ExternalBasicStatsMeta(
                "catalogName", "dbName", "tableName", Lists.newArrayList(), StatsConstants.AnalyzeType.FULL,
                LocalDateTime.MIN, Maps.newHashMap()));
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().addExternalHistogramStatsMeta(new ExternalHistogramStatsMeta(
                "catalogName", "dbName", "tableName", "column", StatsConstants.AnalyzeType.FULL,
                LocalDateTime.MIN, Maps.newHashMap()));
        Assertions.assertEquals(1, GlobalStateMgr.getCurrentState().getAnalyzeMgr().getExternalHistogramStatsMetaMap().size());
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().clearStatisticFromExternalDroppedTable();
        Assertions.assertEquals(0, GlobalStateMgr.getCurrentState().getAnalyzeMgr().getExternalHistogramStatsMetaMap().size());
    }

    @Test
    public void testKeepExternalStatisticsWhenExistenceIsUnknown() {
        // Hive on Glue
        assertExternalStatsKept(() -> hiveTableExists(new MetaException("Rate exceeded")));
        // Iceberg on Glue
        assertExternalStatsKept(() -> {
            throw GlueException.builder().message("Rate exceeded").build();
        });
        // The connector itself could not be initialized
        assertExternalStatsKept(() -> {
            throw new StarRocksConnectorException("Failed to init connector");
        });
        assertExternalStatsKept(() -> true);
    }

    @Test
    public void testClearExternalStatisticsWhenTableOrDatabaseIsMissing() {
        assertExternalStatsCleared(() -> false);
        // Hive on Glue
        assertExternalStatsCleared(() -> hiveTableExists(new UnknownDBException("Database: db does not exist.")));
        // Iceberg REST catalog
        assertExternalStatsCleared(() -> {
            throw new NoSuchNamespaceException("Namespace does not exist: db");
        });
        // ODPS
        assertExternalStatsCleared(() -> {
            throw new RuntimeException("Project not found",
                    new com.aliyun.odps.NoSuchObjectException("Project not found"));
        });
    }

    @Test
    public void testClearExternalStatisticsWhenCatalogIsMissing() {
        AnalyzeMgr analyzeMgr = GlobalStateMgr.getCurrentState().getAnalyzeMgr();
        addExternalStats(analyzeMgr, "missing_catalog", "tbl");
        analyzeMgr.clearStatisticFromExternalDroppedTable();
        Assertions.assertFalse(hasExternalBasicStats(analyzeMgr, "missing_catalog", "tbl"));
        Assertions.assertFalse(hasExternalHistogramStats(analyzeMgr, "missing_catalog", "tbl"));
    }

    @Test
    public void testUnknownExistenceDoesNotBlockClearingOtherTables() {
        AnalyzeMgr analyzeMgr = GlobalStateMgr.getCurrentState().getAnalyzeMgr();
        addExternalStats(analyzeMgr, "catalog", "throttled");
        addExternalStats(analyzeMgr, "catalog", "dropped");
        new MockUp<MetadataMgr>() {
            @Mock
            public boolean tableExists(ConnectContext context, String catalogName, String dbName, String tblName) {
                return tblName.equals("throttled") && hiveTableExists(new MetaException("Rate exceeded"));
            }
        };
        analyzeMgr.clearStatisticFromExternalDroppedTable();
        Assertions.assertTrue(hasExternalBasicStats(analyzeMgr, "catalog", "throttled"));
        Assertions.assertFalse(hasExternalBasicStats(analyzeMgr, "catalog", "dropped"));

        // The next round clears it once the metastore answers that it is gone
        assertExternalStatsAfterClear("throttled", () -> false, false);
    }

    /**
     * Goes through the real HiveMetaClient, because finding the cause depends on how it wraps the exception.
     */
    private static boolean hiveTableExists(TException metastoreException) {
        new MockUp<RetryingMetaStoreClient>() {
            @Mock
            public IMetaStoreClient getProxy(Configuration hiveConf, HiveMetaHookLoader hookLoader,
                                             ConcurrentHashMap<String, Long> metaCallTimeMap, String mscClassName,
                                             boolean allowEmbedded) {
                return (IMetaStoreClient) Proxy.newProxyInstance(IMetaStoreClient.class.getClassLoader(),
                        new Class<?>[] {IMetaStoreClient.class}, (proxy, method, args) -> {
                            if (method.getName().equals("tableExists")) {
                                throw metastoreException;
                            }
                            return null;
                        });
            }
        };
        return new HiveMetaClient(new HiveConf()).tableExists("db", "tbl");
    }

    private static void assertExternalStatsKept(Supplier<Boolean> tableExists) {
        addExternalStats(GlobalStateMgr.getCurrentState().getAnalyzeMgr(), "catalog", "tbl");
        assertExternalStatsAfterClear("tbl", tableExists, true);
        assertExternalStatsAfterClear("tbl", () -> false, false);
    }

    private static void assertExternalStatsCleared(Supplier<Boolean> tableExists) {
        addExternalStats(GlobalStateMgr.getCurrentState().getAnalyzeMgr(), "catalog", "tbl");
        assertExternalStatsAfterClear("tbl", tableExists, false);
    }

    private static void assertExternalStatsAfterClear(String table, Supplier<Boolean> tableExists, boolean kept) {
        AnalyzeMgr analyzeMgr = GlobalStateMgr.getCurrentState().getAnalyzeMgr();
        new MockUp<MetadataMgr>() {
            @Mock
            public boolean tableExists(ConnectContext context, String catalogName, String dbName, String tblName) {
                return tableExists.get();
            }
        };
        analyzeMgr.clearStatisticFromExternalDroppedTable();
        Assertions.assertEquals(kept, hasExternalBasicStats(analyzeMgr, "catalog", table));
        Assertions.assertEquals(kept, hasExternalHistogramStats(analyzeMgr, "catalog", table));
    }

    private static void addExternalStats(AnalyzeMgr analyzeMgr, String catalog, String table) {
        analyzeMgr.addExternalBasicStatsMeta(new ExternalBasicStatsMeta(catalog, "db", table, Lists.newArrayList(),
                StatsConstants.AnalyzeType.FULL, LocalDateTime.MIN, Maps.newHashMap()));
        analyzeMgr.addExternalHistogramStatsMeta(new ExternalHistogramStatsMeta(catalog, "db", table, "column",
                StatsConstants.AnalyzeType.FULL, LocalDateTime.MIN, Maps.newHashMap()));
    }

    private static boolean hasExternalBasicStats(AnalyzeMgr analyzeMgr, String catalog, String table) {
        return analyzeMgr.getExternalBasicStatsMetaMap()
                .containsKey(new AnalyzeMgr.StatsMetaKey(catalog, "db", table));
    }

    private static boolean hasExternalHistogramStats(AnalyzeMgr analyzeMgr, String catalog, String table) {
        return analyzeMgr.getExternalHistogramStatsMetaMap()
                .containsKey(new AnalyzeMgr.StatsMetaColumnKey(catalog, "db", table, "column"));
    }

    @Test
    public void testCheckoutAnalyzeTime() {
        //2022-12-01 16:01:02
        LocalTime time = Instant.ofEpochMilli(1669881662000L).atZone(TimeUtils.getTimeZone().toZoneId()).toLocalTime();

        StatisticAutoCollector statisticAutoCollector
                = Deencapsulation.newInstance(StatisticAutoCollector.class);
        boolean result = Deencapsulation.invoke(statisticAutoCollector, "checkoutAnalyzeTime", time);
        Assertions.assertTrue(result);

        Config.statistic_auto_analyze_start_time = "20:00:00";
        Config.statistic_auto_analyze_end_time = "06:00:00";
        statisticAutoCollector = Deencapsulation.newInstance(StatisticAutoCollector.class);
        result = Deencapsulation.invoke(statisticAutoCollector, "checkoutAnalyzeTime", time);
        Assertions.assertFalse(result);

        Config.statistic_auto_analyze_start_time = "06:00:00";
        Config.statistic_auto_analyze_end_time = "17:00:00";
        statisticAutoCollector = Deencapsulation.newInstance(StatisticAutoCollector.class);
        result = Deencapsulation.invoke(statisticAutoCollector, "checkoutAnalyzeTime", time);
        Assertions.assertTrue(result);

        Config.statistic_auto_analyze_start_time = "36:00:00";
        Config.statistic_auto_analyze_end_time = "xx:00:00";
        statisticAutoCollector = Deencapsulation.newInstance(StatisticAutoCollector.class);
        result = Deencapsulation.invoke(statisticAutoCollector, "checkoutAnalyzeTime", time);
        Assertions.assertTrue(result);
    }

    @Test
    public void testCheckoutAnalyzeTimeIncludesBothEnds() {
        String startTime = Config.statistic_auto_analyze_start_time;
        String endTime = Config.statistic_auto_analyze_end_time;
        StatisticAutoCollector collector = Deencapsulation.newInstance(StatisticAutoCollector.class);
        try {
            // The default window covers the whole day, including the last second before midnight.
            Config.statistic_auto_analyze_start_time = "00:00:00";
            Config.statistic_auto_analyze_end_time = "23:59:59";
            for (LocalTime time : List.of(LocalTime.MIDNIGHT, LocalTime.of(12, 0),
                    LocalTime.of(23, 59, 59), LocalTime.of(23, 59, 59, 500_000_000), LocalTime.MAX)) {
                Assertions.assertTrue((boolean) Deencapsulation.invoke(collector, "checkoutAnalyzeTime", time),
                        time.toString());
            }

            Config.statistic_auto_analyze_start_time = "06:00:00";
            Config.statistic_auto_analyze_end_time = "17:00:00";
            Assertions.assertTrue((boolean) Deencapsulation.invoke(collector, "checkoutAnalyzeTime",
                    LocalTime.of(6, 0)));
            Assertions.assertTrue((boolean) Deencapsulation.invoke(collector, "checkoutAnalyzeTime",
                    LocalTime.of(17, 0, 0, 999_000_000)));
            Assertions.assertFalse((boolean) Deencapsulation.invoke(collector, "checkoutAnalyzeTime",
                    LocalTime.of(5, 59, 59, 999_000_000)));
            Assertions.assertFalse((boolean) Deencapsulation.invoke(collector, "checkoutAnalyzeTime",
                    LocalTime.of(17, 0, 1)));

            // A window that crosses midnight.
            Config.statistic_auto_analyze_start_time = "20:00:00";
            Config.statistic_auto_analyze_end_time = "06:00:00";
            for (LocalTime time : List.of(LocalTime.of(20, 0), LocalTime.MIDNIGHT, LocalTime.of(6, 0, 0, 500_000_000))) {
                Assertions.assertTrue((boolean) Deencapsulation.invoke(collector, "checkoutAnalyzeTime", time),
                        time.toString());
            }
            for (LocalTime time : List.of(LocalTime.of(19, 59, 59), LocalTime.of(6, 0, 1), LocalTime.of(12, 0))) {
                Assertions.assertFalse((boolean) Deencapsulation.invoke(collector, "checkoutAnalyzeTime", time),
                        time.toString());
            }
        } finally {
            Config.statistic_auto_analyze_start_time = startTime;
            Config.statistic_auto_analyze_end_time = endTime;
        }
    }
}
