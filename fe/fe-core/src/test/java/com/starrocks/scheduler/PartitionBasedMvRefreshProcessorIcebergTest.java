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

package com.starrocks.scheduler;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.Table;
import com.starrocks.clone.DynamicPartitionScheduler;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.util.RuntimeProfile;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.iceberg.MockIcebergMetadata;
import com.starrocks.qe.ConnectContext;
import com.starrocks.scheduler.mv.pct.MVPCTRefreshProcessor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.ast.RefreshMaterializedViewStatement;
import com.starrocks.sql.common.QueryDebugOptions;
import com.starrocks.sql.optimizer.QueryMaterializationContext;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MVTestBase;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.utframe.LockProbe;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer.MethodName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

@TestMethodOrder(MethodName.class)
public class PartitionBasedMvRefreshProcessorIcebergTest extends MVTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        MVTestBase.beforeClass();
        ConnectorPlanTestBase.mockCatalog(connectContext, MockIcebergMetadata.MOCKED_ICEBERG_CATALOG_NAME);
    }

    private static void triggerRefreshMv(Database testDb, MaterializedView partitionedMaterializedView)
                throws Exception {
        Task task = TaskBuilder.buildMvTask(partitionedMaterializedView, testDb.getFullName());
        TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();
        initAndExecuteTaskRun(taskRun);
    }

    @Test
    public void testRefreshExternalTablePreciseFallsBackToWholeTable() throws Exception {
        String mvName = "iceberg_precise_mv";
        boolean originalConfig = Config.enable_materialized_view_external_table_precise_refresh;
        List<List<String>> calls = Lists.newArrayList();
        List<Boolean> onlyCachedPartitions = Lists.newArrayList();
        Config.enable_materialized_view_external_table_precise_refresh = true;
        try (ConnectContext.ScopeGuard ignored = connectContext.bindScope()) {
            starRocksAssert.useDatabase("test")
                    .withMaterializedView("CREATE MATERIALIZED VIEW `test`.`" + mvName + "`\n" +
                            "PARTITION BY str2date(`date`, '%Y-%m-%d')\n" +
                            "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                            "REFRESH DEFERRED MANUAL\n" +
                            "PROPERTIES (\n" +
                            "\"replication_num\" = \"1\",\n" +
                            "\"partition_refresh_number\" = \"1\"\n" +
                            ")\n" +
                            "AS SELECT id, data, date FROM `iceberg0`.`partitioned_db`.`t1` as a;");

            new MockUp<MetadataMgr>() {
                @Mock
                public void refreshTable(String catalogName, String srDbName, Table table,
                                         List<String> partitionNames, boolean onlyCached) {
                    if (table.isIcebergTable()) {
                        calls.add(Lists.newArrayList(partitionNames));
                        onlyCachedPartitions.add(onlyCached);
                    }
                }
            };

            String sql = "refresh materialized view " + mvName + " partition start('2020-01-01') end('2020-01-03')";
            RefreshMaterializedViewStatement stmt =
                    (RefreshMaterializedViewStatement) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
            MaterializedView mv = getMv(stmt.getDbName(), stmt.getMvName());
            Map<String, String> properties = new HashMap<>();
            properties.put(TaskRun.PARTITION_START, stmt.getPartitionRangeDesc().getPartitionStart());
            properties.put(TaskRun.PARTITION_END, stmt.getPartitionRangeDesc().getPartitionEnd());
            properties.put(TaskRun.FORCE, "true");
            properties.put(TaskRun.IS_TEST, "true");
            Task task = TaskBuilder.rebuildMvTask(mv, stmt.getDbName(), properties, null);
            TaskRun taskRun = TaskRunBuilder.newBuilder(task).properties(properties).build();

            // IS_TEST hands the next batch back to us instead of scheduling it. The first context never advances.
            for (int batch = 0; batch < 2; batch++) {
                Assertions.assertNotNull(taskRun);
                Assertions.assertEquals("true", taskRun.getProperties().get(TaskRun.IS_TEST));
                Assertions.assertEquals("true", taskRun.getProperties().get(TaskRun.FORCE));
                taskRun.initStatus(UUIDUtil.genUUID().toString(), System.currentTimeMillis());
                Assertions.assertEquals(Constants.TaskRunState.SUCCESS, taskRun.executeTaskRun());
                Assertions.assertEquals(batch + 1, mv.getPartitions().stream()
                        .filter(p -> p.getDefaultPhysicalPartition().getVisibleVersion() > 1L).count());
                MVPCTRefreshProcessor processor = getPartitionBasedRefreshProcessor(taskRun);
                Assertions.assertEquals(batch == 0, processor.hasNextBatchRun());
                taskRun = processor.getNextTaskRun();
            }
            Assertions.assertNull(taskRun);
            Map<String, Long> versions = mv.getPartitions().stream().collect(Collectors.toMap(
                    Partition::getName, p -> p.getDefaultPhysicalPartition().getVisibleVersion()));
            Assertions.assertEquals(ImmutableMap.of("p20200101_20200102", 2L, "p20200102_20200103", 2L), versions);
            Assertions.assertFalse(calls.isEmpty());
            Assertions.assertTrue(calls.stream().allMatch(List::isEmpty));
            Assertions.assertTrue(onlyCachedPartitions.stream().allMatch(value -> !value));
        } finally {
            Config.enable_materialized_view_external_table_precise_refresh = originalConfig;
            starRocksAssert.dropMaterializedView(mvName);
        }
    }

    @Test
    public void testCreateNonPartitionedMVForIceberg() throws Exception {
        starRocksAssert.useDatabase("test")
                    .withMaterializedView("CREATE MATERIALIZED VIEW `test`.`iceberg_mv1` " +
                                "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                                "REFRESH DEFERRED MANUAL\n" +
                                "PROPERTIES (\n" +
                                "\"replication_num\" = \"1\",\n" +
                                "\"storage_medium\" = \"HDD\"\n" +
                                ")\n" +
                                "AS SELECT id, data, date  FROM `iceberg0`.`unpartitioned_db`.`t0` as a;")
                    .withMaterializedView("CREATE MATERIALIZED VIEW `test`.`iceberg_mv2` " +
                                "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                                "REFRESH DEFERRED MANUAL\n" +
                                "PROPERTIES (\n" +
                                "\"replication_num\" = \"1\",\n" +
                                "\"storage_medium\" = \"HDD\"\n" +
                                ")\n" +
                                "AS SELECT id, data, date  FROM `iceberg0`.`partitioned_db`.`t1` as a;");

        // Partitioned base table
        {
            String mvName = "iceberg_mv2";
            Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
            MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(testDb.getFullName(), mvName));
            refreshMVRange(mvName, true);
            List<String> partitionNames = mv.getPartitions().stream().map(Partition::getName)
                        .sorted().collect(Collectors.toList());
            Assertions.assertEquals(ImmutableList.of(mvName), partitionNames);
            String querySql = "SELECT id, data, date  FROM `iceberg0`.`partitioned_db`.`t1`";
            starRocksAssert.query(querySql).explainContains(mvName);
            starRocksAssert.dropMaterializedView(mvName);
        }

        // Non-Partitioned base table
        {
            String mvName = "iceberg_mv1";
            Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
            MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(testDb.getFullName(), mvName));
            refreshMVRange(mvName, true);
            List<String> partitionNames = mv.getPartitions().stream().map(Partition::getName)
                        .sorted().collect(Collectors.toList());
            Assertions.assertEquals(ImmutableList.of(mvName), partitionNames);

            // test rewrite
            String querySql = "SELECT id, data, date  FROM `iceberg0`.`unpartitioned_db`.`t0`";
            starRocksAssert.query(querySql).explainContains(mvName);
            starRocksAssert.dropMaterializedView(mvName);
        }
    }

    @Test
    public void testCreatePartitionedMVForIceberg() throws Exception {
        String mvName = "iceberg_parttbl_mv1";
        starRocksAssert.useDatabase("test")
                    .withMaterializedView("CREATE MATERIALIZED VIEW `test`.`iceberg_parttbl_mv1`\n" +
                                "PARTITION BY str2date(`date`, '%Y-%m-%d')\n" +
                                "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                                "REFRESH DEFERRED MANUAL\n" +
                                "PROPERTIES (\n" +
                                "\"replication_num\" = \"1\",\n" +
                                "\"storage_medium\" = \"HDD\"\n" +
                                ")\n" +
                                "AS SELECT id, data, date  FROM `iceberg0`.`partitioned_db`.`t1` as a;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView partitionedMaterializedView = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(testDb.getFullName(), "iceberg_parttbl_mv1"));
        triggerRefreshMv(testDb, partitionedMaterializedView);

        Collection<Partition> partitions = partitionedMaterializedView.getPartitions();
        Assertions.assertEquals(4, partitions.size());

        MockIcebergMetadata mockIcebergMetadata =
                    (MockIcebergMetadata) connectContext.getGlobalStateMgr().getMetadataMgr().
                                getOptionalMetadata(MockIcebergMetadata.MOCKED_ICEBERG_CATALOG_NAME).get();
        mockIcebergMetadata.updatePartitions("partitioned_db", "t1",
                    ImmutableList.of("date=2020-01-02"));
        // refresh only one partition
        Task task = TaskBuilder.buildMvTask(partitionedMaterializedView, testDb.getFullName());
        TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();
        initAndExecuteTaskRun(taskRun);
        MVPCTRefreshProcessor processor = getPartitionBasedRefreshProcessor(taskRun);

        MvTaskRunContext mvContext = processor.getMvContext();
        ExecPlan execPlan = mvContext.getExecPlan();
        Assertions.assertNotNull(mvContext.getPartitionTopology());
        Assertions.assertNotNull(mvContext.getRefreshScope());
        Assertions.assertTrue(Strings.isNullOrEmpty(taskRun.getStatus().getErrorMessage()));
        assertPlanContains(execPlan, "3: date >= '2020-01-02', 3: date < '2020-01-03'");

        Map<String, Long> partitionVersionMap = new HashMap<>();
        for (Partition p : partitionedMaterializedView.getPartitions()) {
            partitionVersionMap.put(p.getName(), p.getDefaultPhysicalPartition().getVisibleVersion());
        }

        Assertions.assertEquals(
                    ImmutableMap.of("p20200104_20200105", 2L,
                                "p20200101_20200102", 2L,
                                "p20200103_20200104", 2L,
                                "p20200102_20200103", 3L),
                    ImmutableMap.copyOf(partitionVersionMap));

        // add new row and refresh again
        mockIcebergMetadata.updatePartitions("partitioned_db", "t1",
                    ImmutableList.of("date=2020-01-01"));
        taskRun = TaskRunBuilder.newBuilder(task).build();
        initAndExecuteTaskRun(taskRun);
        processor = getPartitionBasedRefreshProcessor(taskRun);

        mvContext = processor.getMvContext();
        execPlan = mvContext.getExecPlan();
        assertPlanContains(execPlan, "3: date >= '2020-01-01', 3: date < '2020-01-02'");

        // test rewrite
        starRocksAssert.query("SELECT id, data, date  FROM `iceberg0`.`partitioned_db`.`t1`")
                    .explainContains(mvName);
        starRocksAssert.query("SELECT id, data, date  FROM `iceberg0`.`partitioned_db`.`t1` where date = '2020-01-01'")
                    .explainContains(mvName);
        starRocksAssert.dropMaterializedView(mvName);
    }

    @Test
    public void testCreatePartitionedMVForIcebergWithPartitionTransform1() throws Exception {
        // test partition by year(ts)
        String mvName = "iceberg_year_mv1";
        starRocksAssert.useDatabase("test")
                .withMaterializedView("CREATE MATERIALIZED VIEW `test`.`iceberg_year_mv1`\n" +
                        "PARTITION BY date_trunc('year', ts)\n" +
                        "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                        "REFRESH DEFERRED MANUAL\n" +
                        "PROPERTIES (\n" +
                        "\"replication_num\" = \"1\",\n" +
                        "\"storage_medium\" = \"HDD\"\n" +
                        ")\n" +
                        "AS SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_year` as a;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView partitionedMaterializedView =
                ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(testDb.getFullName(), "iceberg_year_mv1"));
        Assertions.assertTrue(partitionedMaterializedView.getPartitionInfo().isListPartition());
        triggerRefreshMv(testDb, partitionedMaterializedView);

        Collection<Partition> partitions = partitionedMaterializedView.getPartitions();
        Assertions.assertEquals(5, partitions.size());
        Set<String> expectedPartitionNames = ImmutableSet.of("p20190101000000", "p20210101000000", "p20220101000000",
                "p20200101000000", "p20230101000000");
        Assertions.assertEquals(expectedPartitionNames,
                partitions.stream().map(Partition::getName).collect(Collectors.toSet()));

        MockIcebergMetadata mockIcebergMetadata =
                (MockIcebergMetadata) connectContext.getGlobalStateMgr().getMetadataMgr().
                        getOptionalMetadata(MockIcebergMetadata.MOCKED_ICEBERG_CATALOG_NAME).get();
        mockIcebergMetadata.updatePartitions("partitioned_transforms_db", "t0_year",
                ImmutableList.of("ts_year=2020"));
        // refresh only one partition
        Task task = TaskBuilder.buildMvTask(partitionedMaterializedView, testDb.getFullName());
        TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();
        initAndExecuteTaskRun(taskRun);
        MVPCTRefreshProcessor processor = getPartitionBasedRefreshProcessor(taskRun);

        MvTaskRunContext mvContext = processor.getMvContext();
        ExecPlan execPlan = mvContext.getExecPlan();
        assertPlanContains(execPlan, "3: ts >= '2020-01-01 00:00:00', 3: ts < '2021-01-01 00:00:00'");

        // test rewrite
        starRocksAssert.query("SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_year`")
                .explainContains(mvName);
        starRocksAssert.dropMaterializedView(mvName);
    }

    @Test
    public void testCreatePartitionedMVForIcebergWithPartitionTransform2() throws Exception {
        // test partition by month(ts)
        String mvName = "iceberg_month_mv1";
        starRocksAssert.useDatabase("test")
                .withMaterializedView("CREATE MATERIALIZED VIEW `test`.`iceberg_month_mv1`\n" +
                        "PARTITION BY date_trunc('month', ts)\n" +
                        "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                        "REFRESH DEFERRED MANUAL\n" +
                        "PROPERTIES (\n" +
                        "\"replication_num\" = \"1\",\n" +
                        "\"storage_medium\" = \"HDD\"\n" +
                        ")\n" +
                        "AS SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_month` as a;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView partitionedMaterializedView =
                ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(testDb.getFullName(), "iceberg_month_mv1"));
        Assertions.assertTrue(partitionedMaterializedView.getPartitionInfo().isListPartition());
        triggerRefreshMv(testDb, partitionedMaterializedView);

        Collection<Partition> partitions = partitionedMaterializedView.getPartitions();
        Assertions.assertEquals(5, partitions.size());

        Set<String> expectedPartitionNames = ImmutableSet.of("p20220301000000", "p20220101000000", "p20220401000000",
                "p20220201000000", "p20220501000000");
        Assertions.assertEquals(expectedPartitionNames,
                partitions.stream().map(Partition::getName).collect(Collectors.toSet()));

        // test rewrite
        starRocksAssert.query("SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_month`")
                .explainContains(mvName);
        starRocksAssert.dropMaterializedView(mvName);
    }

    @Test
    public void testCreatePartitionedMVForIcebergWithPartitionTransform3() throws Exception {
        // test partition by day(ts)
        String mvName = "iceberg_day_mv1";
        starRocksAssert.useDatabase("test")
                .withMaterializedView("CREATE MATERIALIZED VIEW `test`.`iceberg_day_mv1`\n" +
                        "PARTITION BY date_trunc('day', ts)\n" +
                        "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                        "REFRESH DEFERRED MANUAL\n" +
                        "PROPERTIES (\n" +
                        "\"replication_num\" = \"1\",\n" +
                        "\"storage_medium\" = \"HDD\"\n" +
                        ")\n" +
                        "AS SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_day` as a;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView partitionedMaterializedView =
                ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(testDb.getFullName(), "iceberg_day_mv1"));
        triggerRefreshMv(testDb, partitionedMaterializedView);

        Collection<Partition> partitions = partitionedMaterializedView.getPartitions();
        Assertions.assertEquals(5, partitions.size());
        Set<String> expectedPartitionNames = ImmutableSet.of("p20220102000000", "p20220103000000", "p20220105000000",
                "p20220101000000", "p20220104000000");
        Assertions.assertEquals(expectedPartitionNames,
                partitions.stream().map(Partition::getName).collect(Collectors.toSet()));
        // test rewrite
        starRocksAssert.query("SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_day`")
                .explainContains(mvName);
        starRocksAssert.dropMaterializedView(mvName);
    }

    @Test
    public void testCreatePartitionedMVForIcebergWithPartitionTransform4() throws Exception {
        // test partition by hour(ts)
        String mvName = "iceberg_hour_mv1";
        starRocksAssert.useDatabase("test")
                .withMaterializedView("CREATE MATERIALIZED VIEW `test`.`iceberg_hour_mv1`\n" +
                        "PARTITION BY date_trunc('hour', ts)\n" +
                        "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                        "REFRESH DEFERRED MANUAL\n" +
                        "PROPERTIES (\n" +
                        "\"replication_num\" = \"1\",\n" +
                        "\"storage_medium\" = \"HDD\"\n" +
                        ")\n" +
                        "AS SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_hour` as a;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView partitionedMaterializedView =
                ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(testDb.getFullName(), "iceberg_hour_mv1"));
        triggerRefreshMv(testDb, partitionedMaterializedView);

        Collection<Partition> partitions = partitionedMaterializedView.getPartitions();
        Assertions.assertEquals(5, partitions.size());
        Set<String> expectedPartitionNames = ImmutableSet.of("p20220101020000", "p20220101040000", "p20220101030000",
                "p20220101010000", "p20220101000000");
        Assertions.assertEquals(expectedPartitionNames,
                partitions.stream().map(Partition::getName).collect(Collectors.toSet()));
        // test rewrite
        starRocksAssert.query("SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_hour`")
                .explainContains(mvName);
        starRocksAssert.dropMaterializedView(mvName);
    }

    @Test
    public void testRefreshWithCachePartitionTraits() {
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW `test_mv1`\n" +
                                "PARTITION BY str2date(`date`, '%Y-%m-%d')\n" +
                                "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                                "REFRESH DEFERRED MANUAL\n" +
                                "AS SELECT id, data, date  FROM `iceberg0`.`partitioned_db`.`t1` as a;",
                    () -> {
                        UtFrameUtils.mockEnableQueryContextCache();
                        MaterializedView mv = getMv("test", "test_mv1");
                        MVTaskRunProcessor mvTaskRunProcessor = getMVTaskRunProcessor("test", mv);
                        RuntimeProfile runtimeProfile = mvTaskRunProcessor.getRuntimeProfile();
                        QueryMaterializationContext.QueryCacheStats queryCacheStats = getQueryCacheStats(runtimeProfile);
                        Assertions.assertTrue(queryCacheStats != null);
                        queryCacheStats.getCounter().forEach((key, value) -> {
                            if (key.contains("cache_partitionNames_")) {
                                // After removing getPartitionKeyRange from CachedPartitionTraits,
                                // MVPartitionCellBuilder calls getPartitionNames directly each time,
                                // increasing cache hits while the actual remote call remains cached.
                                Assertions.assertTrue(value.longValue() >= 2L);
                            } else if (key.contains("cache_getPartitionNameWithPartitionInfo_")) {
                                Assertions.assertEquals(1L, value.longValue());
                            } else if (key.contains("cache_getUpdatedPartitionNames_")) {
                                Assertions.assertTrue(value.longValue() >= 1L);
                            }
                        });
                        Set<String> partitionsToRefresh1 = getPartitionNamesToRefreshForMv(mv);
                        Assertions.assertTrue(partitionsToRefresh1.isEmpty());
                    });
    }

    private void testCreateMVWithMultiPartitionColumns(String icebergTable,
                                                       String transform,
                                                       String updatePartitionName,
                                                       List<String> expectedPartitionNames,
                                                       String expectedExecPlan) throws Exception {
        String mvName = "test_mv1";
        try {
            String query = String.format("SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.%s as a",
                    icebergTable);
            String ddl = String.format("CREATE MATERIALIZED VIEW `%s`\n" +
                    "PARTITION BY (id, data, date_trunc('%s', ts))\n" +
                    "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                    "REFRESH DEFERRED MANUAL\n" +
                    "AS %s;", mvName, transform, query);
            starRocksAssert.useDatabase("test").withMaterializedView(ddl);

            Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
            MaterializedView partitionedMaterializedView =
                    ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                            .getTable(testDb.getFullName(), mvName));
            triggerRefreshMv(testDb, partitionedMaterializedView);

            Collection<Partition> partitions = partitionedMaterializedView.getPartitions();
            Assertions.assertEquals(expectedPartitionNames.size(), partitions.size());
            List<String> partitionNames = partitions.stream().map(Partition::getName).collect(Collectors.toList());
            Assertions.assertTrue(partitionNames.stream().allMatch(expectedPartitionNames::contains));

            // update partition
            MockIcebergMetadata mockIcebergMetadata =
                    (MockIcebergMetadata) connectContext.getGlobalStateMgr().getMetadataMgr().
                            getOptionalMetadata(MockIcebergMetadata.MOCKED_ICEBERG_CATALOG_NAME).get();
            mockIcebergMetadata.updatePartitions("partitioned_transforms_db", icebergTable,
                    ImmutableList.of(updatePartitionName));

            // refresh only one partition
            Task task = TaskBuilder.buildMvTask(partitionedMaterializedView, testDb.getFullName());
            TaskRun taskRun = TaskRunBuilder.newBuilder(task).build();
            initAndExecuteTaskRun(taskRun);
            MVPCTRefreshProcessor processor = getPartitionBasedRefreshProcessor(taskRun);

            MvTaskRunContext mvContext = processor.getMvContext();
            ExecPlan execPlan = mvContext.getExecPlan();
            assertPlanContains(execPlan, expectedExecPlan);

            // test rewrite
            QueryDebugOptions debugOptions = new QueryDebugOptions();
            debugOptions.setEnableQueryTraceLog(true);
            connectContext.getSessionVariable().setQueryDebugOptions(debugOptions.toString());
            String plan = UtFrameUtils.getFragmentPlan(connectContext, query);
            PlanTestBase.assertContains(plan, mvName);
        } catch (Exception e) {
            throw e;
        } finally {
            try {
                starRocksAssert.dropMaterializedView(mvName);
            } catch (Exception e) {
                // do nothing
            }
        }
    }

    @Test
    public void testCreatePartitionedMVWithMultiPartitionColumnsHour() throws Exception {
        testCreateMVWithMultiPartitionColumns("t0_multi_hour", "hour",
                "id=1/data=a/ts_hour=2022-01-01-00",
                ImmutableList.of("p1_a_20220101000000", "p2_a_20220101010000"),
                "PREDICATES: 1: id = 1, 2: data = 'a', 3: ts >= '2022-01-01 00:00:00', " +
                        "3: ts < '2022-01-01 01:00:00'");
    }

    @Test
    public void testCreatePartitionedMVWithMultiPartitionColumnsDay() throws Exception {
        testCreateMVWithMultiPartitionColumns("t0_multi_day", "day",
                "id=1/data=a/ts_day=2022-01-01",
                ImmutableList.of("p1_a_20220101000000", "p2_a_20220102000000"),
                "PREDICATES: 1: id = 1, 2: data = 'a', 3: ts >= '2022-01-01 00:00:00', " +
                        "3: ts < '2022-01-02 00:00:00'");
    }

    @Test
    public void testCreatePartitionedMVWithMultiPartitionColumnsMonth() throws Exception {
        testCreateMVWithMultiPartitionColumns("t0_multi_month", "month",
                "id=1/data=a/ts_month=2022-01",
                ImmutableList.of("p1_a_20220101000000", "p2_a_20220201000000"),
                "PREDICATES: 1: id = 1, 2: data = 'a', 3: ts >= '2022-01-01 00:00:00', " +
                        "3: ts < '2022-02-01 00:00:00'");
    }

    @Test
    public void testCreatePartitionedMVWithMultiPartitionColumnsYear() throws Exception {
        testCreateMVWithMultiPartitionColumns("t0_multi_year", "year",
                "id=2/data=a/ts_year=2024", ImmutableList.of("p1_a_20240101000000", "p2_a_20240101000000"),
                "PREDICATES: 1: id = 2, 2: data = 'a', 3: ts >= '2024-01-01 00:00:00', " +
                        "3: ts < '2025-01-01 00:00:00'");
    }

    @Test
    public void testCreatePartitionedMVWithMultiPartitionColumnsBucket() {
        try {
            testCreateMVWithMultiPartitionColumns("t0_multi_bucket", "bucket",
                    "id=1/data=a/ts_bucket=0",
                    ImmutableList.of("p1_a_20240101000000", "p2_a_20240101000000"),
                    "3: ts >= '2024-01-01 00:00:00', 3: ts < '2025-01-01 00:00:00'");
            Assertions.fail();
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().contains("Unsupported expr 'date_trunc('bucket', ts)' in PARTITION BY clause"));
        }
    }

    @Test
    public void testCreateMVForIcebergWithRetentionCondition1() throws Exception {
        // test partition by day(ts)
        String mvName = "iceberg_day_mv1";
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW `test`.`iceberg_day_mv1`\n" +
                "PARTITION BY date_trunc('day', ts)\n" +
                "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                "REFRESH DEFERRED MANUAL\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"partition_retention_condition\" = \"date_trunc('day', ts) >= current_date() - interval 1 year\"" +
                ")\n" +
                "AS SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_day` as a;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView partitionedMaterializedView = getMv(testDb.getFullName(), "iceberg_day_mv1");
        triggerRefreshMv(testDb, partitionedMaterializedView);

        Collection<Partition> partitions = partitionedMaterializedView.getPartitions();
        Assertions.assertEquals(0, partitions.size());
        starRocksAssert.dropMaterializedView(mvName);
    }

    @Test
    public void testCreateMVForIcebergWithRetentionCondition2() throws Exception {
        // test partition by day(ts)
        String mvName = "iceberg_day_mv1";
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW `test`.`iceberg_day_mv1`\n" +
                "PARTITION BY (id, data, date_trunc('day', ts))\n" +
                "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                "REFRESH DEFERRED MANUAL\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"partition_retention_condition\" = \"date_trunc('day', ts) >= current_date() - interval 1 year\"" +
                ")\n" +
                "AS SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_multi_day` as a;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView partitionedMaterializedView =
                ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(testDb.getFullName(), "iceberg_day_mv1"));
        triggerRefreshMv(testDb, partitionedMaterializedView);

        Collection<Partition> partitions = partitionedMaterializedView.getPartitions();
        Assertions.assertEquals(0, partitions.size());
        starRocksAssert.query("SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_day`")
                .explainWithout(mvName);
        starRocksAssert.dropMaterializedView(mvName);
    }

    @Test
    public void testCreateMVForIcebergWithRetentionCondition3() throws Exception {
        // test partition by day(ts)
        String mvName = "iceberg_day_tz_mv1";
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW `test`.`iceberg_day_tz_mv1`\n" +
                "PARTITION BY (id, data, date_trunc('day', ts))\n" +
                "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                "REFRESH DEFERRED MANUAL\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"partition_retention_condition\" = \"date_trunc('day', ts) >= current_date() - interval 1 year\"" +
                ")\n" +
                "AS SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_multi_day_tz` as a;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView partitionedMaterializedView =
                ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(testDb.getFullName(), "iceberg_day_tz_mv1"));
        triggerRefreshMv(testDb, partitionedMaterializedView);

        Collection<Partition> partitions = partitionedMaterializedView.getPartitions();
        Assertions.assertEquals(0, partitions.size());
        starRocksAssert.query("SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_multi_day_tz`")
                .explainContains(mvName);
        starRocksAssert.dropMaterializedView(mvName);
    }

    @Test
    public void testCreateMVForIcebergWithRetentionCondition4() throws Exception {
        // test partition by day(ts)
        String mvName = "iceberg_day_tz_mv1";
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW `test`.`iceberg_day_tz_mv1`\n" +
                "PARTITION BY (id, data, date_trunc('day', ts))\n" +
                "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                "REFRESH DEFERRED MANUAL\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\"\n" +
                ")\n" +
                "AS SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_multi_day_tz` as a;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView partitionedMaterializedView =
                ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(testDb.getFullName(), "iceberg_day_tz_mv1"));
        triggerRefreshMv(testDb, partitionedMaterializedView);
        Collection<Partition> partitions = partitionedMaterializedView.getPartitions();
        Assertions.assertEquals(2, partitions.size());
        starRocksAssert.query("SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_multi_day_tz`")
                .explainContains(mvName);
        String alterTableSql = String.format("alter materialized view %s set (" +
                "\"partition_retention_condition\" = \"date_trunc('day', ts) >= current_date() - interval 1 year\")",
                mvName);
        starRocksAssert.alterMvProperties(alterTableSql);
        triggerRefreshMv(testDb, partitionedMaterializedView);

        // trigger ttl
        DynamicPartitionScheduler scheduler = GlobalStateMgr.getCurrentState()
                .getDynamicPartitionScheduler();
        scheduler.runOnceForTest();

        partitions = partitionedMaterializedView.getPartitions();
        Assertions.assertEquals(0, partitions.size());
        FeConstants.enablePruneEmptyOutputScan = true;
        starRocksAssert.query("SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_multi_day_tz`")
                .explainWithout(mvName);
        starRocksAssert.dropMaterializedView(mvName);
        FeConstants.enablePruneEmptyOutputScan = false;
    }

    @Test
    public void testCreateMVForIcebergWithRetentionCondition5() throws Exception {
        String mvName = "iceberg_day_mv1";
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW `test`.`iceberg_day_mv1`\n" +
                "PARTITION BY dt\n" +
                "REFRESH DEFERRED MANUAL\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"partition_retention_condition\" = \"dt >= current_date() - interval 10 year\"" +
                ")\n" +
                "AS SELECT count(1), date_trunc('day', ts) as dt " +
                "FROM `iceberg0`.`partitioned_transforms_db`.`t0_day_with_null_partition` as a " +
                "group by date_trunc('day', ts);");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView partitionedMaterializedView =
                ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .getTable(testDb.getFullName(), "iceberg_day_mv1"));
        triggerRefreshMv(testDb, partitionedMaterializedView);

        Collection<Partition> partitions = partitionedMaterializedView.getPartitions();
        Assertions.assertEquals(5, partitions.size());
        starRocksAssert.dropMaterializedView(mvName);
    }

    @Test
    public void testRefreshMvWithIcebergPartitionEvolution() throws Exception {
        String mvName = "iceberg_refresh_evolution_unpartitioned_mv";
        starRocksAssert.useDatabase("test")
                .withMaterializedView("CREATE MATERIALIZED VIEW `test`.`" + mvName + "`\n" +
                        "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                        "REFRESH DEFERRED MANUAL\n" +
                        "PROPERTIES (\n" +
                        "\"replication_num\" = \"1\"\n" +
                        ")\n" +
                        "AS SELECT id, data, ts FROM `iceberg0`.`partitioned_transforms_db`."
                        + "`t0_date_month_identity_evolution` as a;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), mvName));
        Assertions.assertTrue(mv.getPartitionInfo().isUnPartitioned());

        triggerRefreshMv(testDb, mv);

        String mvName2 = "iceberg_evolution_partitioned_mv";
        try {
            starRocksAssert.useDatabase("test")
                    .withMaterializedView("CREATE MATERIALIZED VIEW `test`.`" + mvName2 + "`\n" +
                            "PARTITION BY date_trunc('month', ts)\n" +
                            "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                            "REFRESH DEFERRED MANUAL\n" +
                            "PROPERTIES (\n" +
                            "\"replication_num\" = \"1\"\n" +
                            ")\n" +
                            "AS SELECT id, data, ts FROM `iceberg0`.`partitioned_transforms_db`."
                            + "`t0_date_month_identity_evolution` as a;");
            Assertions.fail("Should fail because Iceberg table has partition evolution");
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().contains("partition evolution"));
        }

        starRocksAssert.dropMaterializedView(mvName);
    }

    /**
     * ALTER MATERIALIZED VIEW ... SET ("partition_retention_condition" = ...) runs under the MV's write lock,
     * and analyzing the condition re-gets the external ref base table from its connector -- an HMS / REST
     * round trip for iceberg. The lookups have to happen before the lock. A list-partitioned MV is used so
     * that every lookup site is exercised (partition-expr adjust map, partition selector, retention analysis).
     * Sampled where the real connector would be contacted, confined to the test thread: the async MV plan
     * cache resolves the same table from its own executor.
     */
    @Test
    public void testAlterMVRetentionConditionResolvesIcebergBaseTableOutsideTheLock() throws Exception {
        String mvName = "iceberg_retention_lock_mv";
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW `test`.`" + mvName + "`\n" +
                "PARTITION BY (id, data, date_trunc('day', ts))\n" +
                "DISTRIBUTED BY HASH(`id`) BUCKETS 10\n" +
                "REFRESH DEFERRED MANUAL\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\"\n" +
                ")\n" +
                "AS SELECT id, data, ts  FROM `iceberg0`.`partitioned_transforms_db`.`t0_multi_day_tz` as a;");
        LockProbe probe = LockProbe.onCurrentThread();
        new MockUp<MvUtils>() {
            @Mock
            public Optional<Table> getTable(Invocation invocation, BaseTableInfo baseTableInfo) {
                probe.record("getTable");
                return invocation.proceed(baseTableInfo);
            }
        };
        try {
            starRocksAssert.alterMvProperties(String.format("alter materialized view %s set (" +
                    "\"partition_retention_condition\" = \"date_trunc('day', ts) >= current_date() - interval 1 year\")",
                    mvName));

            MaterializedView mv = (MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable("test", mvName);
            Assertions.assertEquals("date_trunc('day', ts) >= current_date() - interval 1 year",
                    mv.getTableProperty().getPartitionRetentionCondition());
            Assertions.assertTrue(mv.getRetentionConditionExpr().isPresent());
            probe.assertReachedOutsideTheLock("getTable",
                    "ALTER MV SET partition_retention_condition re-got the iceberg base table under the MV's lock");
        } finally {
            starRocksAssert.dropMaterializedView(mvName);
        }
    }
}
