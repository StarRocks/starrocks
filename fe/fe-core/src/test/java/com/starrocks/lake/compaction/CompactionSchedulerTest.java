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

package com.starrocks.lake.compaction;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.alter.reshard.ReshardingPhysicalPartition;
import com.starrocks.alter.reshard.SplitTabletJob;
import com.starrocks.alter.reshard.TabletReshardJob;
import com.starrocks.alter.reshard.TabletReshardJobMgr;
import com.starrocks.alter.reshard.TabletReshardUtils;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableProperty;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.util.DnsCache;
import com.starrocks.lake.LakeAggregator;
import com.starrocks.lake.LakeTable;
import com.starrocks.lake.LakeTablet;
import com.starrocks.metric.MetricRepo;
import com.starrocks.proto.AggregateCompactRequest;
import com.starrocks.proto.CompactRequest;
import com.starrocks.proto.ComputeNodePB;
import com.starrocks.rpc.BrpcProxy;
import com.starrocks.rpc.LakeService;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.transaction.DatabaseTransactionMgr;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TransactionState;
import com.starrocks.utframe.MockedWarehouseManager;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import mockit.Verifications;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class CompactionSchedulerTest {
    // Config.enable_metric_calculator is JVM-global; MetricRepo.init() schedules a fixed-rate timer
    // when it is true. Save the original value here so @AfterAll can restore it and the toggle does
    // not leak into other FE tests.
    private static boolean savedEnableMetricCalculator;

    @BeforeAll
    public static void initMetrics() {
        // CompactionScheduler dereferences MetricRepo.COUNTER_LAKE_COMPACTION_* and
        // GAUGE_LAKE_COMPACTION_SCORE_AT_TRIGGER guarded by MetricRepo.hasInit. Initialise the repo
        // once so tests that drive runOneCycle()/scheduleNewCompaction() exercise the metric paths
        // instead of short-circuiting. MetricRepo.init() is idempotent (guarded by hasInit).
        savedEnableMetricCalculator = Config.enable_metric_calculator;
        Config.enable_metric_calculator = false;
        MetricRepo.init();
    }

    @AfterAll
    public static void restoreConfig() {
        Config.enable_metric_calculator = savedEnableMetricCalculator;
    }

    @Mocked
    private GlobalStateMgr globalStateMgr;
    @Mocked
    private GlobalTransactionMgr globalTransactionMgr;
    @Mocked
    private DatabaseTransactionMgr dbTransactionMgr;
    @Mocked
    private LakeService lakeService;
    @Mocked
    private SystemInfoService systemInfoService;
    @Mocked
    private WarehouseManager warehouseManager;
    @Mocked
    private Warehouse warehouse;

    @Test
    public void testDisableCompaction() {
        Config.lake_compaction_disable_ids = "23456";
        CompactionMgr compactionManager = new CompactionMgr();
        CompactionScheduler compactionScheduler =
                new CompactionScheduler(compactionManager, GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo(),
                        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr(), GlobalStateMgr.getCurrentState(),
                        Config.lake_compaction_disable_ids);

        Assertions.assertTrue(compactionScheduler.isTableDisabled(23456L));
        Assertions.assertTrue(compactionScheduler.isPartitionDisabled(23456L));

        compactionScheduler.disableTableOrPartitionId("34567;45678;56789");

        Assertions.assertFalse(compactionScheduler.isPartitionDisabled(23456L));
        Assertions.assertTrue(compactionScheduler.isTableDisabled(34567L));
        Assertions.assertTrue(compactionScheduler.isTableDisabled(45678L));
        Assertions.assertTrue(compactionScheduler.isPartitionDisabled(56789L));

        compactionScheduler.disableTableOrPartitionId("");
        Assertions.assertFalse(compactionScheduler.isTableDisabled(34567L));
        Config.lake_compaction_disable_ids = "";
    }

    @Test
    public void testCompactionAllowlist() {
        CompactionScheduler scheduler = new CompactionScheduler(new CompactionMgr(), systemInfoService,
                globalTransactionMgr, globalStateMgr, "");
        PartitionIdentifier first = new PartitionIdentifier(1, 2, 3);
        PartitionIdentifier sameTable = new PartitionIdentifier(1, 2, 4);
        PartitionIdentifier otherTable = new PartitionIdentifier(1, 5, 6);
        Assertions.assertTrue(scheduler.isCompactionAllowed(first));
        scheduler.updateCompactionAllowlist("NORMAL", "");
        Assertions.assertTrue(scheduler.isCompactionAllowed(first));
        scheduler.updateCompactionAllowlist("NORMAL", "bad-id");
        Assertions.assertTrue(scheduler.isCompactionAllowed(first));
        scheduler.updateCompactionAllowlist("ALLOWLIST", "");
        Assertions.assertFalse(scheduler.isCompactionAllowed(first));
        scheduler.updateCompactionAllowlist("ALLOWLIST", " 2; 5;2 ");
        Assertions.assertTrue(scheduler.isCompactionAllowed(first));
        Assertions.assertTrue(scheduler.isCompactionAllowed(sameTable));
        Assertions.assertTrue(scheduler.isCompactionAllowed(otherTable));
        // Physical partition IDs must not grant permission, including for manual compaction.
        scheduler.updateCompactionAllowlist("ALLOWLIST", "3;6");
        Assertions.assertFalse(scheduler.isCompactionAllowed(first));
        Assertions.assertFalse(scheduler.isCompactionAllowed(sameTable));
        Assertions.assertFalse(scheduler.isCompactionAllowed(otherTable));

        scheduler.updateCompactionAllowlist("ALLOWLIST", "2");
        scheduler.disableTableOrPartitionId("2");
        Assertions.assertFalse(scheduler.isCompactionAllowed(first));
        scheduler.disableTableOrPartitionId("3");
        Assertions.assertFalse(scheduler.isCompactionAllowed(first));
        Assertions.assertTrue(scheduler.isCompactionAllowed(sameTable));
        scheduler.updateCompactionAllowlist("NORMAL", "");
        Assertions.assertFalse(scheduler.isCompactionAllowed(first));
        Assertions.assertTrue(scheduler.isCompactionAllowed(otherTable));

        scheduler.disableTableOrPartitionId("");
        for (String invalid : List.of("*", "2;x", "2;", "2;;3", "*;2", "-1", "0", "9223372036854775808")) {
            scheduler.updateCompactionAllowlist("NORMAL", invalid);
            Assertions.assertTrue(scheduler.isCompactionAllowed(first), invalid);
            scheduler.updateCompactionAllowlist("ALLOWLIST", invalid);
            Assertions.assertFalse(scheduler.isCompactionAllowed(first), invalid);
            scheduler.updateCompactionAllowlist("ALLOWLIST", invalid);
            Assertions.assertFalse(scheduler.isCompactionAllowed(first), invalid);
        }
        scheduler.updateCompactionAllowlist("", "2");
        Assertions.assertFalse(scheduler.isCompactionAllowed(first));
        scheduler.updateCompactionAllowlist("invalid-mode", "2");
        Assertions.assertFalse(scheduler.isCompactionAllowed(first));
        scheduler.updateCompactionAllowlist("ALLOWLIST", "2");
        Assertions.assertTrue(scheduler.isCompactionAllowed(first));
        scheduler.updateCompactionAllowlist("ALLOWLIST", "2");
        Assertions.assertTrue(scheduler.isCompactionAllowed(first));
        // A table entry covers newly created physical partitions as well.
        Assertions.assertTrue(scheduler.isCompactionAllowed(new PartitionIdentifier(1, 2, 100)));

        // A candidate selected before removal must be checked again at dispatch.
        scheduler.updateCompactionAllowlist("ALLOWLIST", "");
        PartitionStatistics statistics = new PartitionStatistics(first);
        statistics.setCompactionScore(new Quantiles(10, 10, 10));
        Assertions.assertNull(scheduler.startCompaction(statistics.getSnapshot(), null));
        scheduler.updateCompactionAllowlist("NORMAL", "");
        Assertions.assertTrue(scheduler.isCompactionAllowed(first));
    }

    @Test
    public void testCompactionAllowlistAtStartup() {
        String savedMode = Config.lake_compaction_admission_mode;
        String savedIds = Config.lake_compaction_allow_table_ids;
        try {
            Config.lake_compaction_allow_table_ids = "bad-id";
            Config.lake_compaction_admission_mode = "NORMAL";
            CompactionScheduler normal = new CompactionScheduler(new CompactionMgr(), systemInfoService,
                    globalTransactionMgr, globalStateMgr, "");
            Assertions.assertTrue(normal.isCompactionAllowed(new PartitionIdentifier(1, 2, 3)));
            Config.lake_compaction_admission_mode = "ALLOWLIST";
            CompactionScheduler invalid = new CompactionScheduler(new CompactionMgr(), systemInfoService,
                    globalTransactionMgr, globalStateMgr, "");
            Assertions.assertFalse(invalid.isCompactionAllowed(new PartitionIdentifier(1, 2, 3)));
            Config.lake_compaction_allow_table_ids = "2";
            CompactionScheduler allowlist = new CompactionScheduler(new CompactionMgr(), systemInfoService,
                    globalTransactionMgr, globalStateMgr, "");
            Assertions.assertTrue(allowlist.isCompactionAllowed(new PartitionIdentifier(1, 2, 3)));
            Assertions.assertFalse(allowlist.isCompactionAllowed(new PartitionIdentifier(1, 5, 6)));
        } finally {
            Config.lake_compaction_admission_mode = savedMode;
            Config.lake_compaction_allow_table_ids = savedIds;
        }
    }

    @Test
    public void testAllowlistDoesNotOverrideTaskLimit() {
        int saved = Config.lake_compaction_max_tasks;
        try {
            Config.lake_compaction_max_tasks = 0;
            CompactionScheduler scheduler = new CompactionScheduler(new CompactionMgr(), systemInfoService,
                    globalTransactionMgr, globalStateMgr, "");
            scheduler.updateCompactionAllowlist("ALLOWLIST", "2");
            Assertions.assertTrue(scheduler.isCompactionAllowed(new PartitionIdentifier(1, 2, 3)));
            Assertions.assertEquals(0, scheduler.compactionTaskLimit(WarehouseManager.DEFAULT_RESOURCE));
        } finally {
            Config.lake_compaction_max_tasks = saved;
        }
    }

    @Test
    public void testStartCompaction() {
        OlapTable table = new LakeTable();
        CompactionMgr compactionManager = new CompactionMgr();
        PartitionIdentifier partition = new PartitionIdentifier(1, 2, 3);
        PartitionStatistics statistics = new PartitionStatistics(partition);
        Quantiles q = new Quantiles(1.0, 2.0, 3.0);
        statistics.setCompactionScore(q);
        PartitionStatisticsSnapshot snapshot = new PartitionStatisticsSnapshot(statistics);
        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");
        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long dbId) {
                return new Database(100, "aaa");
            }
            @Mock
            public Table getTable(Long dbId, Long tableId) {
                return table;
            }
        };
        new MockUp<OlapTable>() {
            @Mock
            public PhysicalPartition getPhysicalPartition(long physicalPartitionId) {
                return new PhysicalPartition(123, 123, new MaterializedIndex());
            }
        };
        CompactionWarehouseInfo info = new CompactionWarehouseInfo("aaa", WarehouseManager.DEFAULT_RESOURCE, 0, 0);
        table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
        Assertions.assertNull(compactionScheduler.startCompaction(snapshot, info));
        table.setState(OlapTable.OlapTableState.NORMAL);
        Assertions.assertNull(compactionScheduler.startCompaction(snapshot, info));
    }

    @Test
    public void testStartCompactionSuppressesRollup() {
        final boolean[] rangeDistributed = {true};
        final boolean[] partitionAccessed = {false};
        OlapTable table = new LakeTable();
        CompactionMgr compactionManager = new CompactionMgr();
        PartitionIdentifier partition = new PartitionIdentifier(1, 2, 3);
        PartitionStatistics statistics = new PartitionStatistics(partition);
        statistics.setCompactionScore(new Quantiles(1.0, 2.0, 3.0));
        PartitionStatisticsSnapshot snapshot = new PartitionStatisticsSnapshot(statistics);
        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");
        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long dbId) {
                return new Database(100, "aaa");
            }
            @Mock
            public Table getTable(Long dbId, Long tableId) {
                return table;
            }
        };
        new MockUp<OlapTable>() {
            @Mock
            public boolean isRangeDistribution() {
                return rangeDistributed[0];
            }
            @Mock
            public PhysicalPartition getPhysicalPartition(long physicalPartitionId) {
                partitionAccessed[0] = true;
                return null;
            }
        };
        CompactionWarehouseInfo info = new CompactionWarehouseInfo("aaa", WarehouseManager.DEFAULT_RESOURCE, 0, 0);
        table.setState(OlapTable.OlapTableState.ROLLUP);

        // A range-distribution rollup takes the online-rewrite path, whose flip replays a contiguous shadow vlog
        // sequence; compaction must be suppressed at the guard, before the partition lookup is ever reached.
        partitionAccessed[0] = false;
        Assertions.assertNull(compactionScheduler.startCompaction(snapshot, info));
        Assertions.assertFalse(partitionAccessed[0], "range-distribution rollup compaction must be suppressed");

        // A hash-distribution rollup (LakeRollupJob, also used by sync MVs) publishes by replaying the same per-version
        // vlogs, so a compaction version inside its range would wedge the publish too (RB-320); it must be suppressed.
        rangeDistributed[0] = false;
        partitionAccessed[0] = false;
        Assertions.assertNull(compactionScheduler.startCompaction(snapshot, info));
        Assertions.assertFalse(partitionAccessed[0], "hash-distribution rollup compaction must be suppressed");

        // Once the rollup is done the table returns to NORMAL, and execution proceeds past the guard to the
        // partition lookup.
        table.setState(OlapTable.OlapTableState.NORMAL);
        partitionAccessed[0] = false;
        Assertions.assertNull(compactionScheduler.startCompaction(snapshot, info));
        Assertions.assertTrue(partitionAccessed[0], "a NORMAL table must not be suppressed by this guard");
    }

    @Test
    public void testStartCompactionLogsSkipForAlter() {
        OlapTable table = new LakeTable();
        table.setName("t_alter");
        CompactionMgr compactionManager = new CompactionMgr();
        PartitionIdentifier partition = new PartitionIdentifier(1, 2, 3);
        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");
        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long dbId) {
                return new Database(100, "db_alter");
            }
            @Mock
            public Table getTable(Long dbId, Long tableId) {
                return table;
            }
        };
        CompactionWarehouseInfo info = new CompactionWarehouseInfo("aaa", WarehouseManager.DEFAULT_RESOURCE, 0, 0);
        boolean oldSlowdown = Config.lake_enable_ingest_slowdown;
        long oldThreshold = Config.lake_ingest_slowdown_threshold;
        double oldMinScore = Config.lake_compaction_score_selector_min_score;
        double oldRatio = Config.lake_ingest_slowdown_ratio;
        Config.lake_enable_ingest_slowdown = true;
        Config.lake_ingest_slowdown_threshold = 100;
        Config.lake_compaction_score_selector_min_score = 10;
        Config.lake_ingest_slowdown_ratio = 0.1;
        double threshold = 100;
        long retryAfterMs = Config.lake_compaction_interval_ms_on_failure;

        List<String> logs = new ArrayList<>();
        AbstractAppender appender = new AbstractAppender("compaction-skip-log-capture", null, null) {
            @Override
            public void append(LogEvent event) {
                logs.add(event.getLevel() + " " + event.getMessage().getFormattedMessage());
            }
        };
        org.apache.logging.log4j.core.Logger logger =
                (org.apache.logging.log4j.core.Logger) LogManager.getLogger(CompactionScheduler.class);
        Level oldLevel = logger.getLevel();
        appender.start();
        logger.addAppender(appender);
        Configurator.setLevel(CompactionScheduler.class.getName(), Level.DEBUG);
        try {
            // Up to the ingestion slowdown threshold commits are not delayed yet, so the skip is only a DEBUG line.
            table.setState(OlapTable.OlapTableState.ROLLUP);
            Assertions.assertNull(compactionScheduler.startCompaction(snapshotWithMaxScore(partition, threshold), info));
            // Above it, commits into the partition are delayed, so the skip is an INFO line naming the alter state.
            Assertions.assertNull(compactionScheduler.startCompaction(snapshotWithMaxScore(partition, threshold + 1), info));
            table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
            Assertions.assertNull(compactionScheduler.startCompaction(snapshotWithMaxScore(partition, threshold + 1), info));
            // With ingestion slowdown disabled no commit is delayed or rejected, so the skip stays at DEBUG.
            Config.lake_enable_ingest_slowdown = false;
            Assertions.assertNull(compactionScheduler.startCompaction(snapshotWithMaxScore(partition, threshold + 1), info));
        } finally {
            Config.lake_enable_ingest_slowdown = oldSlowdown;
            Config.lake_ingest_slowdown_threshold = oldThreshold;
            Config.lake_compaction_score_selector_min_score = oldMinScore;
            Config.lake_ingest_slowdown_ratio = oldRatio;
            Configurator.setLevel(CompactionScheduler.class.getName(), oldLevel);
            logger.removeAppender(appender);
            appender.stop();
        }

        String expected = "Skip compaction of partition 3 of table db_alter.t_alter while the table is in %s state, "
                + "compaction score: %s. Compaction resumes after the alter job finishes; next check in %dms";
        Assertions.assertEquals(List.of(
                "DEBUG " + String.format(expected, "ROLLUP", threshold, retryAfterMs),
                "INFO " + String.format(expected, "ROLLUP", threshold + 1, retryAfterMs),
                "INFO " + String.format(expected, "SCHEMA_CHANGE", threshold + 1, retryAfterMs),
                "DEBUG " + String.format(expected, "SCHEMA_CHANGE", threshold + 1, retryAfterMs)), logs);
    }

    @Test
    public void testDeferredPriorityCompactionWaitsForRetryDeadline() {
        OlapTable table = new LakeTable();
        table.setId(2);
        table.addPartition(new Partition(10, 3, "p", new MaterializedIndex(), null));
        table.setState(OlapTable.OlapTableState.ROLLUP);
        String oldSelector = Config.lake_compaction_selector;
        Config.lake_compaction_selector = "ScoreSelector";
        CompactionMgr compactionManager;
        try {
            compactionManager = new CompactionMgr();
        } finally {
            Config.lake_compaction_selector = oldSelector;
        }
        PartitionIdentifier partition = new PartitionIdentifier(1, 2, 3);
        compactionManager.handleLoadingFinished(partition, 1, System.currentTimeMillis(), new Quantiles(1.0, 1.0, 500.0));
        compactionManager.triggerManualCompaction(partition);
        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");
        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long dbId) {
                return new Database(100, "aaa");
            }
            @Mock
            public Table getTable(Long dbId, Long tableId) {
                return table;
            }
        };
        CompactionWarehouseInfo info = new CompactionWarehouseInfo("aaa", WarehouseManager.DEFAULT_RESOURCE, 0, 0);

        List<PartitionStatisticsSnapshot> selected = compactionManager.choosePartitionsToCompact(Set.of());
        Assertions.assertEquals(1, selected.size());
        // The table is under a rollup, so the manual request is deferred ...
        Assertions.assertNull(compactionScheduler.startCompaction(selected.get(0), info));
        // ... but kept, and not reselected before its retry deadline instead of on every one-second cycle.
        Assertions.assertEquals(PartitionStatistics.CompactionPriority.MANUAL_COMPACT,
                compactionManager.getStatistics(partition).getPriority());
        Assertions.assertTrue(compactionManager.choosePartitionsToCompact(Set.of()).isEmpty());

        // Past the deadline the retained request is selected again.
        compactionManager.getStatistics(partition).setAlterCompactionRetryTime(System.currentTimeMillis() - 1);
        selected = compactionManager.choosePartitionsToCompact(Set.of());
        Assertions.assertEquals(1, selected.size());
        Assertions.assertEquals(PartitionStatistics.CompactionPriority.MANUAL_COMPACT, selected.get(0).getPriority());

        // A retry can be skipped just before the rollup ends. Clear that pause after the state change.
        Assertions.assertNull(compactionScheduler.startCompaction(selected.get(0), info));
        Assertions.assertTrue(compactionManager.choosePartitionsToCompact(Set.of()).isEmpty());
        table.setState(OlapTable.OlapTableState.NORMAL);
        compactionManager.resumeCompactionAfterAlter(1, table);
        selected = compactionManager.choosePartitionsToCompact(Set.of());
        Assertions.assertEquals(1, selected.size());
        Assertions.assertEquals(PartitionStatistics.CompactionPriority.MANUAL_COMPACT, selected.get(0).getPriority());
    }

    private static PartitionStatisticsSnapshot snapshotWithMaxScore(PartitionIdentifier partition, double maxScore) {
        PartitionStatistics statistics = new PartitionStatistics(partition);
        statistics.setCompactionScore(new Quantiles(1.0, 1.0, maxScore));
        return new PartitionStatisticsSnapshot(statistics);
    }

    @Test
    public void testStartCompactionWithFileBundling() throws RpcException {
        LakeTable table = new LakeTable();
        table.setFileBundling(true);
        CompactionMgr compactionManager = new CompactionMgr();
        PartitionIdentifier partition = new PartitionIdentifier(1, 2, 3);
        PartitionStatistics statistics = new PartitionStatistics(partition);
        statistics.setCompactionScore(new Quantiles(1.0, 2.0, 3.0));
        PartitionStatisticsSnapshot snapshot = new PartitionStatisticsSnapshot(statistics);
        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long dbId) {
                return new Database(100, "aaa");
            }

            @Mock
            public Table getTable(Long dbId, Long tableId) {
                return table;
            }
        };
        new MockUp<OlapTable>() {
            @Mock
            public PhysicalPartition getPhysicalPartition(long physicalPartitionId) {
                return new PhysicalPartition(123, 123, new MaterializedIndex());
            }
        };

        new MockUp<CompactionScheduler>() {
            @Mock
            protected long beginTransaction(PartitionIdentifier partition, PhysicalPartition physicalPartition,
                    ComputeResource computeResource) {
                return 100L;
            }

            @Mock
            protected Map<Long, List<Long>> collectPartitionTablets(PhysicalPartition partition,
                                                        ComputeResource computeResource) {
                Map<Long, List<Long>> map = new HashMap<>();
                map.put(1L, Lists.newArrayList(10L));
                return map;
            }
        };

        ComputeNode node = new ComputeNode(1L, "127.0.0.1", 9050);
        node.setBrpcPort(9050);
        ComputeNode aggregatorNode = new ComputeNode(2L, "127.0.0.2", 9050);
        aggregatorNode.setBrpcPort(9050);
        
        new Expectations() {
            {
                systemInfoService.getBackendOrComputeNode(1L);
                result = node;
            }
        };

        final ComputeNode theAggregatorNode = aggregatorNode;
        new MockUp<LakeAggregator>() {
            @Mock
            public ComputeNode chooseAggregatorNode(ComputeResource computeResource,
                                                    java.util.Collection<ComputeNode> candidateNodes) {
                return theAggregatorNode;
            }
        };

        new Expectations() {
            {
                BrpcProxy.getLakeService("127.0.0.1", 9050);
                result = lakeService;
                
                // 添加为 aggregator node 的 LakeService
                BrpcProxy.getLakeService("127.0.0.2", 9050);
                result = lakeService;
            }
        };

        new MockUp<CompactionTask>() {
            @Mock
            public void sendRequest() {
            }
        };

        new MockUp<AggregateCompactionTask>() {
            @Mock
            public void sendRequest() {
            }
        };

        CompactionWarehouseInfo info = new CompactionWarehouseInfo("aaa", WarehouseManager.DEFAULT_RESOURCE, 0, 0);
        table.setState(OlapTable.OlapTableState.NORMAL);
        compactionScheduler.startCompaction(snapshot, info);
    }

    @Test
    public void testGetHistory() {
        CompactionMgr compactionManager = new CompactionMgr();
        CompactionScheduler compactionScheduler =
                new CompactionScheduler(compactionManager, GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo(),
                        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr(), GlobalStateMgr.getCurrentState(), "");
        new MockUp<CompactionScheduler>() {
            @Mock
            public ConcurrentHashMap<PartitionIdentifier, CompactionJob> getRunningCompactions() {
                ConcurrentHashMap<PartitionIdentifier, CompactionJob> r = new ConcurrentHashMap<>();
                Database db = new Database();
                Table table = new LakeTable();
                PartitionIdentifier partitionIdentifier1 = new PartitionIdentifier(1, 2, 3);
                PartitionIdentifier partitionIdentifier2 = new PartitionIdentifier(1, 2, 4);
                PhysicalPartition partition1 = new PhysicalPartition(123, 123, new MaterializedIndex());
                PhysicalPartition partition2 = new PhysicalPartition(124, 124, new MaterializedIndex());
                CompactionJob job1 = new CompactionJob(db, table, partition1, 100, false, null, "", null);
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                }
                CompactionJob job2 = new CompactionJob(db, table, partition2, 101, false, null, "", null);
                r.put(partitionIdentifier1, job1);
                r.put(partitionIdentifier2, job2);
                return r;
            }
        };

        List<CompactionRecord> list = compactionScheduler.getHistory();
        Assertions.assertEquals(2, list.size());
        Assertions.assertTrue(list.get(0).getStartTs() <= list.get(1).getStartTs());
    }

    @Test
    public void testSetScoreAfter() {
        CompactionMgr compactionManager = new CompactionMgr();
        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");

        Database db = new Database();
        Table table = new LakeTable();
        PhysicalPartition partition = new PhysicalPartition(3, 3, new MaterializedIndex());
        PartitionIdentifier partitionId = new PartitionIdentifier(1, 2, 3);
        CompactionJob job = new CompactionJob(db, table, partition, 100, false, WarehouseManager.DEFAULT_RESOURCE, "wh", null);
        compactionScheduler.getRunningCompactions().put(partitionId, job);

        Assertions.assertNull(job.getScoreAfter());

        // set scoreAfter for an existing partition
        Quantiles scoreAfter = new Quantiles(1.0, 1.0, 2.0);
        compactionScheduler.setScoreAfter(partitionId, scoreAfter);
        Assertions.assertEquals(scoreAfter, job.getScoreAfter());

        // set scoreAfter for a non-existing partition should not throw
        PartitionIdentifier nonExistent = new PartitionIdentifier(1, 2, 999);
        compactionScheduler.setScoreAfter(nonExistent, scoreAfter);
    }

    @Test
    public void testCompactionTaskLimit() {
        CompactionScheduler compactionScheduler = new CompactionScheduler(new CompactionMgr(), null, null, null, "");

        int defaultValue = Config.lake_compaction_max_tasks;
        // explicitly set config to a value bigger than default -1
        Config.lake_compaction_max_tasks = 10;
        Assertions.assertEquals(10, compactionScheduler.compactionTaskLimit(WarehouseManager.DEFAULT_RESOURCE));

        // reset config to default value
        Config.lake_compaction_max_tasks = defaultValue;

        Backend b1 = new Backend(10001L, "192.168.0.1", 9050);
        ComputeNode c1 = new ComputeNode(10001L, "192.168.0.2", 9050);
        ComputeNode c2 = new ComputeNode(10001L, "192.168.0.3", 9050);

        MockedWarehouseManager mockedWarehouseManager = new MockedWarehouseManager();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return mockedWarehouseManager;
            }
        };
        mockedWarehouseManager.setComputeNodesAssignedToTablet(Sets.newHashSet(b1, c1, c2));
        Assertions.assertEquals(3 * 16, compactionScheduler.compactionTaskLimit(WarehouseManager.DEFAULT_RESOURCE));
    }

    @Test
    public void testAbortStaleCompaction() {
        CompactionMgr compactionManager = new CompactionMgr();

        PartitionIdentifier partition1 = new PartitionIdentifier(1, 2, 3);
        PartitionIdentifier partition2 = new PartitionIdentifier(1, 2, 4);

        compactionManager.handleLoadingFinished(partition1, 10, System.currentTimeMillis(),
                                                Quantiles.compute(Lists.newArrayList(10d)));
        compactionManager.handleLoadingFinished(partition2, 10, System.currentTimeMillis(),
                                                Quantiles.compute(Lists.newArrayList(10d)));

        ComputeNode c1 = new ComputeNode(10001L, "192.168.0.2", 9050);
        ComputeNode c2 = new ComputeNode(10002L, "192.168.0.3", 9050);

        MockedWarehouseManager mockedWarehouseManager = new MockedWarehouseManager();
        mockedWarehouseManager.initDefaultWarehouse();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return mockedWarehouseManager;
            }
            @Mock
            public boolean isLeader() {
                return true;
            }
            @Mock
            public boolean isReady() {
                return true;
            }
        };
        mockedWarehouseManager.setComputeNodesAssignedToTablet(Sets.newHashSet(c1, c2));

        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");

        new MockUp<CompactionScheduler>() {
            @Mock
            protected CompactionJob startCompaction(PartitionStatisticsSnapshot partitionStatisticsSnapshot,
                    CompactionWarehouseInfo info) {
                Database db = new Database();
                Table table = new LakeTable();
                long partitionId = partitionStatisticsSnapshot.getPartition().getPartitionId();
                PhysicalPartition partition = new PhysicalPartition(partitionId, partitionId, new MaterializedIndex());
                return new CompactionJob(db, table, partition, 100, false, info.computeResource, info.warehouseName, null);
            }
        };
        new MockUp<WarehouseManager>() {
            @Mock
            public ComputeResource getCompactionComputeResource(long tableId) {
                throw ErrorReportException.report(ErrorCode.ERR_WAREHOUSE_UNAVAILABLE, "");
            }
        };
        compactionScheduler.runOneCycle();
        Assertions.assertEquals(0, compactionScheduler.getRunningCompactions().size());

        new MockUp<WarehouseManager>() {
            @Mock
            public ComputeResource getCompactionComputeResource(long tableId) {
                return WarehouseManager.DEFAULT_RESOURCE;
            }
        };
        // Admission must filter selected candidates before starting jobs.
        compactionScheduler.updateCompactionAllowlist("ALLOWLIST", "");
        compactionScheduler.runOneCycle();
        Assertions.assertEquals(0, compactionScheduler.getRunningCompactions().size());
        // Both physical partitions of an admitted table are scheduled again.
        compactionScheduler.updateCompactionAllowlist("ALLOWLIST", "2");
        compactionScheduler.runOneCycle();
        Assertions.assertEquals(2, compactionScheduler.getRunningCompactions().size());

        long old = CompactionScheduler.PARTITION_CLEAN_INTERVAL_SECOND;
        CompactionScheduler.PARTITION_CLEAN_INTERVAL_SECOND = 0;
        new MockUp<MetaUtils>() {
            @Mock
            public static boolean isPhysicalPartitionExist(GlobalStateMgr stateMgr, long dbId, long tableId, long partitionId) {
                return false;
            }
        };
        new MockUp<CompactionJob>() {
            @Mock
            public CompactionTask.TaskResult getResult() {
                return CompactionTask.TaskResult.NONE_SUCCESS;
            }
            @Mock
            public String getFailMessage() {
                return "abort in test";
            }
        };
        compactionScheduler.runOneCycle();
        Assertions.assertEquals(0, compactionScheduler.getRunningCompactions().size());
        CompactionScheduler.PARTITION_CLEAN_INTERVAL_SECOND = old;
    }

    @Test
    public void testCreateAggregateCompactionTask() throws Exception {
        long currentVersion = 1000L;
        long txnId = 2000L;
        Map<Long, List<Long>> beToTablets = new HashMap<>();
        beToTablets.put(1001L, Lists.newArrayList(101L, 102L));
        beToTablets.put(1002L, Lists.newArrayList(201L, 202L));
        PartitionStatistics.CompactionPriority priority = PartitionStatistics.CompactionPriority.DEFAULT;

        CompactionMgr compactionManager = new CompactionMgr();

        ComputeNode node1 = new ComputeNode(1001L, "192.168.0.1", 9040);
        node1.setBrpcPort(9050);
        ComputeNode node2 = new ComputeNode(1002L, "192.168.0.2", 9040);
        node2.setBrpcPort(9050);
        ComputeNode aggregatorNode = new ComputeNode(1003L, "192.168.0.3", 9040);
        aggregatorNode.setBrpcPort(9050);

        new Expectations() {
            {
                systemInfoService.getBackendOrComputeNode(1001L);
                result = node1;
                systemInfoService.getBackendOrComputeNode(1002L);
                result = node2;
            }
        };

        final ComputeNode theAggregatorNode = aggregatorNode;
        new MockUp<LakeAggregator>() {
            @Mock
            public ComputeNode chooseAggregatorNode(ComputeResource computeResource,
                                                    java.util.Collection<ComputeNode> candidateNodes) {
                return theAggregatorNode;
            }
        };

        new Expectations() {
            {
                BrpcProxy.getLakeService("192.168.0.3", 9050);
                result = lakeService;
            }
        };

        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        // Create a mock table with parallel compaction disabled (default)
        TableProperty tableProperty = new TableProperty(new HashMap<>());
        OlapTable mockTable = Mockito.mock(OlapTable.class);
        Mockito.when(mockTable.getTableProperty()).thenReturn(tableProperty);

        Method method = CompactionScheduler.class.getDeclaredMethod("createAggregateCompactionTask",
                long.class, Map.class, long.class, PartitionStatistics.CompactionPriority.class, boolean.class,
                ComputeResource.class, long.class, OlapTable.class);
        method.setAccessible(true);
        CompactionTask task = (CompactionTask) method.invoke(scheduler, currentVersion, beToTablets, txnId, priority, false,
                WarehouseManager.DEFAULT_RESOURCE, 99L, mockTable);

        Assertions.assertNotNull(task);
        Assertions.assertTrue(task instanceof AggregateCompactionTask);

        Field serviceField = CompactionTask.class.getDeclaredField("rpcChannel");
        serviceField.setAccessible(true);

        Field requestField = AggregateCompactionTask.class.getDeclaredField("request");
        requestField.setAccessible(true);
        AggregateCompactRequest aggRequest = (AggregateCompactRequest) requestField.get(task);

        Assertions.assertEquals(2, aggRequest.requests.size());
        Assertions.assertEquals(2, aggRequest.computeNodes.size());

        boolean foundTablets1 = false;
        boolean foundTablets2 = false;

        for (CompactRequest req : aggRequest.requests) {
            Assertions.assertEquals(txnId, req.txnId.longValue());
            Assertions.assertEquals(currentVersion, req.version.longValue());
            Assertions.assertEquals(false, req.allowPartialSuccess);
            Assertions.assertEquals(false, req.forceBaseCompaction);

            if (req.tabletIds.equals(Lists.newArrayList(101L, 102L))) {
                foundTablets1 = true;
            } else if (req.tabletIds.equals(Lists.newArrayList(201L, 202L))) {
                foundTablets2 = true;
            }
        }

        Assertions.assertTrue(foundTablets1);
        Assertions.assertTrue(foundTablets2);

        boolean foundNode1 = false;
        boolean foundNode2 = false;

        for (ComputeNodePB nodePB : aggRequest.computeNodes) {
            if (nodePB.getId() == 1001L) {
                Assertions.assertEquals("192.168.0.1", nodePB.getHost());
                Assertions.assertEquals(9050, (int) nodePB.getBrpcPort());
                foundNode1 = true;
            } else if (nodePB.getId() == 1002L) {
                Assertions.assertEquals("192.168.0.2", nodePB.getHost());
                Assertions.assertEquals(9050, (int) nodePB.getBrpcPort());
                foundNode2 = true;
            }
        }

        Assertions.assertTrue(foundNode1);
        Assertions.assertTrue(foundNode2);
    }

    // The aggregator feeds every ComputeNodePB straight into LakeServiceBrpcStubCache::get_stub(),
    // which must resolve the host before it can look up its EndPoint-keyed cache -- so a hostname
    // there is one uncached getaddrinfo per sub-request per compaction on the CN. Pin that FE ships
    // the resolved IP. Note the aggregator's own address stays a hostname: that call goes through
    // BrpcProxy, which resolves on the FE side.
    @Test
    public void testCreateAggregateCompactionTaskResolvesHostnameToIp() throws Exception {
        Map<Long, List<Long>> beToTablets = new HashMap<>();
        beToTablets.put(1001L, Lists.newArrayList(101L));

        CompactionMgr compactionManager = new CompactionMgr();

        ComputeNode node1 = new ComputeNode(1001L, "cn-0.starrocks-cn.svc.cluster.local", 9040);
        node1.setBrpcPort(9050);
        ComputeNode aggregatorNode = new ComputeNode(1003L, "cn-2.starrocks-cn.svc.cluster.local", 9040);
        aggregatorNode.setBrpcPort(9050);

        new MockUp<DnsCache>() {
            @Mock
            public String tryLookup(String hostname) {
                return hostname.startsWith("cn-0.") ? "10.0.0.7" : hostname;
            }
        };

        new Expectations() {
            {
                systemInfoService.getBackendOrComputeNode(1001L);
                result = node1;
            }
        };

        new MockUp<LakeAggregator>() {
            @Mock
            public ComputeNode chooseAggregatorNode(ComputeResource computeResource,
                                                    java.util.Collection<ComputeNode> candidateNodes) {
                return aggregatorNode;
            }
        };

        new Expectations() {
            {
                BrpcProxy.getLakeService("cn-2.starrocks-cn.svc.cluster.local", 9050);
                result = lakeService;
            }
        };

        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        // A real LakeTable with an injected TableProperty rather than Mockito.mock(OlapTable.class):
        // createAggregateCompactionTask only reads getTableProperty(), and inline-mocking OlapTable
        // fails under JDK 21 ("Could not modify all classes") once JMockit has instrumented it.
        LakeTable table = new LakeTable();
        table.setTableProperty(new TableProperty(new HashMap<>()));

        Method method = CompactionScheduler.class.getDeclaredMethod("createAggregateCompactionTask",
                long.class, Map.class, long.class, PartitionStatistics.CompactionPriority.class, boolean.class,
                ComputeResource.class, long.class, OlapTable.class);
        method.setAccessible(true);
        CompactionTask task = (CompactionTask) method.invoke(scheduler, 1000L, beToTablets, 2000L,
                PartitionStatistics.CompactionPriority.DEFAULT, false, WarehouseManager.DEFAULT_RESOURCE, 99L, table);

        Field requestField = AggregateCompactionTask.class.getDeclaredField("request");
        requestField.setAccessible(true);
        AggregateCompactRequest aggRequest = (AggregateCompactRequest) requestField.get(task);

        Assertions.assertEquals(1, aggRequest.computeNodes.size());
        ComputeNodePB nodePB = aggRequest.computeNodes.get(0);
        Assertions.assertEquals("10.0.0.7", nodePB.getHost());
        Assertions.assertEquals(9050, (int) nodePB.getBrpcPort());
        Assertions.assertEquals(1001L, (long) nodePB.getId());
    }

    @Test
    public void testCompactionWarehouseLimit() {
        CompactionMgr compactionManager = new CompactionMgr();

        PartitionIdentifier partition1 = new PartitionIdentifier(1, 2, 3);
        PartitionIdentifier partition2 = new PartitionIdentifier(1, 2, 4);
        PartitionIdentifier partition3 = new PartitionIdentifier(1, 2, 5);

        compactionManager.handleLoadingFinished(partition1, 10, System.currentTimeMillis(),
                                                Quantiles.compute(Lists.newArrayList(10d)));
        compactionManager.handleLoadingFinished(partition2, 10, System.currentTimeMillis(),
                                                Quantiles.compute(Lists.newArrayList(10d)));
        compactionManager.handleLoadingFinished(partition3, 10, System.currentTimeMillis(),
                                                Quantiles.compute(Lists.newArrayList(10d)));

        ComputeNode c1 = new ComputeNode(10001L, "192.168.0.2", 9050);
        ComputeNode c2 = new ComputeNode(10002L, "192.168.0.3", 9050);

        int old = Config.lake_compaction_max_tasks;
        Config.lake_compaction_max_tasks = 2;

        MockedWarehouseManager mockedWarehouseManager = new MockedWarehouseManager();
        mockedWarehouseManager.initDefaultWarehouse();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return mockedWarehouseManager;
            }
            @Mock
            public boolean isLeader() {
                return true;
            }
            @Mock
            public boolean isReady() {
                return true;
            }
        };
        mockedWarehouseManager.setComputeNodesAssignedToTablet(Sets.newHashSet(c1, c2));

        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");

        new MockUp<CompactionScheduler>() {
            @Mock
            protected CompactionJob startCompaction(PartitionStatisticsSnapshot partitionStatisticsSnapshot,
                    CompactionWarehouseInfo info) {
                Database db = new Database();
                Table table = new LakeTable();
                long partitionId = partitionStatisticsSnapshot.getPartition().getPartitionId();
                PhysicalPartition partition = new PhysicalPartition(partitionId, partitionId, new MaterializedIndex());
                CompactionJob job = new CompactionJob(db, table, partition, 100, false,
                        info.computeResource, info.warehouseName, null);
                return job;
            }
        };
        new MockUp<CompactionJob>() {
            @Mock
            public int getNumTabletCompactionTasks() {
                return 1;
            }
        };
        compactionScheduler.runOneCycle();
        Assertions.assertEquals(2, compactionScheduler.getRunningCompactions().size());

        Config.lake_compaction_max_tasks = old;
    }

    @Test
    public void testCreateAggregateCompactionTaskWithNull() throws Exception {
        long currentVersion = 1000L;
        long txnId = 2000L;
        Map<Long, List<Long>> beToTablets = new HashMap<>();
        beToTablets.put(1001L, Lists.newArrayList(101L, 102L));
        beToTablets.put(1002L, Lists.newArrayList(201L, 202L));
        PartitionStatistics.CompactionPriority priority = PartitionStatistics.CompactionPriority.DEFAULT;

        CompactionMgr compactionManager = new CompactionMgr();

        ComputeNode node1 = new ComputeNode(1001L, "192.168.0.1", 9040);
        node1.setBrpcPort(9050);
        ComputeNode node2 = new ComputeNode(1002L, "192.168.0.2", 9040);
        node2.setBrpcPort(9050);

        new Expectations() {
            {
                systemInfoService.getBackendOrComputeNode(1001L);
                result = node1;
                systemInfoService.getBackendOrComputeNode(1002L);
                result = node2;
            }
        };

        new MockUp<LakeAggregator>() {
            @Mock
            public ComputeNode chooseAggregatorNode(ComputeResource computeResource,
                                                    java.util.Collection<ComputeNode> candidateNodes) {
                return null;
            }
        };

        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        // Create a mock table with parallel compaction disabled (default)
        TableProperty tableProperty = new TableProperty(new HashMap<>());
        OlapTable mockTable = Mockito.mock(OlapTable.class);
        Mockito.when(mockTable.getTableProperty()).thenReturn(tableProperty);

        Method method = CompactionScheduler.class.getDeclaredMethod("createAggregateCompactionTask",
                long.class, Map.class, long.class, PartitionStatistics.CompactionPriority.class, boolean.class,
                ComputeResource.class, long.class, OlapTable.class);
        method.setAccessible(true);
        ExceptionChecker.expectThrows(InvocationTargetException.class,
                () -> {
                    method.invoke(scheduler, currentVersion, beToTablets, txnId, priority, false,
                            WarehouseManager.DEFAULT_RESOURCE, 99L, mockTable);
                });
    }

    /**
     * Test createCompactionTasks with parallel compaction config enabled via table property
     */
    @Test
    public void testCreateCompactionTasksWithParallelConfig() throws Exception {
        long currentVersion = 1000L;
        long txnId = 3000L;
        Map<Long, List<Long>> beToTablets = new HashMap<>();
        beToTablets.put(1001L, Lists.newArrayList(101L, 102L));
        PartitionStatistics.CompactionPriority priority = PartitionStatistics.CompactionPriority.DEFAULT;

        CompactionMgr compactionManager = new CompactionMgr();

        ComputeNode node1 = new ComputeNode(1001L, "192.168.0.1", 9040);
        node1.setBrpcPort(9050);

        new Expectations() {
            {
                systemInfoService.getBackendOrComputeNode(1001L);
                result = node1;
            }
        };

        new Expectations() {
            {
                BrpcProxy.getLakeService("192.168.0.1", 9050);
                result = lakeService;
            }
        };

        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        // Create a mock table with parallel compaction enabled via table property
        Map<String, String> tableProperties = new HashMap<>();
        tableProperties.put("lake_compaction_max_parallel", "5");
        TableProperty tableProperty = new TableProperty(tableProperties);
        tableProperty.buildLakeCompactionMaxParallel();

        OlapTable mockTable = Mockito.mock(OlapTable.class);
        Mockito.when(mockTable.getTableProperty()).thenReturn(tableProperty);
        Mockito.when(mockTable.getBaseCompactionForbiddenTimeRanges()).thenReturn("* * * * *");

        Method method = CompactionScheduler.class.getDeclaredMethod("createCompactionTasks",
                long.class, Map.class, long.class, boolean.class, PartitionStatistics.CompactionPriority.class, boolean.class,
                OlapTable.class);
        method.setAccessible(true);
        List<CompactionTask> tasks = (List<CompactionTask>) method.invoke(scheduler, currentVersion, beToTablets, 
                txnId, false, priority, false, mockTable);

        Assertions.assertNotNull(tasks);
        Assertions.assertEquals(1, tasks.size());

        // Verify the parallel config was set in the request
        Field requestField = CompactionTask.class.getDeclaredField("request");
        requestField.setAccessible(true);
        CompactRequest request = (CompactRequest) requestField.get(tasks.get(0));

        Assertions.assertNotNull(request.parallelConfig);
        Assertions.assertTrue(request.parallelConfig.enableParallel);
        Assertions.assertEquals(5, (int) request.parallelConfig.maxParallelPerTablet);
        // maxBytesPerSubtask is 0 (let BE use its own config)
        Assertions.assertEquals(0L, (long) request.parallelConfig.maxBytesPerSubtask);
        Assertions.assertFalse(request.allowBaseCompaction);

        List<CompactionTask> manualTasks = (List<CompactionTask>) method.invoke(scheduler, currentVersion, beToTablets,
                txnId, false, PartitionStatistics.CompactionPriority.MANUAL_COMPACT, true, mockTable);
        CompactRequest manualRequest = (CompactRequest) requestField.get(manualTasks.get(0));
        Assertions.assertTrue(manualRequest.allowBaseCompaction);
    }

    /**
     * Test createAggregateCompactionTask with parallel compaction config enabled via table property
     */
    @Test
    public void testCreateAggregateCompactionTaskWithParallelConfig() throws Exception {
        long currentVersion = 1000L;
        long txnId = 4000L;
        Map<Long, List<Long>> beToTablets = new HashMap<>();
        beToTablets.put(1001L, Lists.newArrayList(101L, 102L));
        beToTablets.put(1002L, Lists.newArrayList(201L, 202L));
        PartitionStatistics.CompactionPriority priority = PartitionStatistics.CompactionPriority.DEFAULT;

        CompactionMgr compactionManager = new CompactionMgr();

        ComputeNode node1 = new ComputeNode(1001L, "192.168.0.1", 9040);
        node1.setBrpcPort(9050);
        ComputeNode node2 = new ComputeNode(1002L, "192.168.0.2", 9040);
        node2.setBrpcPort(9050);
        ComputeNode aggregatorNode = new ComputeNode(1003L, "192.168.0.3", 9040);
        aggregatorNode.setBrpcPort(9050);

        new Expectations() {
            {
                systemInfoService.getBackendOrComputeNode(1001L);
                result = node1;
                systemInfoService.getBackendOrComputeNode(1002L);
                result = node2;
            }
        };

        final ComputeNode theAggregatorNode = aggregatorNode;
        new MockUp<LakeAggregator>() {
            @Mock
            public ComputeNode chooseAggregatorNode(ComputeResource computeResource,
                                                    java.util.Collection<ComputeNode> candidateNodes) {
                return theAggregatorNode;
            }
        };

        new Expectations() {
            {
                BrpcProxy.getLakeService("192.168.0.3", 9050);
                result = lakeService;
                times = 3;
            }
        };

        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        // Create a mock table with parallel compaction enabled via table property
        Map<String, String> tableProperties = new HashMap<>();
        tableProperties.put("lake_compaction_max_parallel", "8");
        TableProperty tableProperty = new TableProperty(tableProperties);
        tableProperty.buildLakeCompactionMaxParallel();

        OlapTable mockTable = Mockito.mock(OlapTable.class);
        Mockito.when(mockTable.getTableProperty()).thenReturn(tableProperty);
        Mockito.when(mockTable.getBaseCompactionForbiddenTimeRanges()).thenReturn("* * * * *");

        Method method = CompactionScheduler.class.getDeclaredMethod("createAggregateCompactionTask",
                long.class, Map.class, long.class, PartitionStatistics.CompactionPriority.class, boolean.class, 
                ComputeResource.class, long.class, OlapTable.class);
        method.setAccessible(true);
        CompactionTask task = (CompactionTask) method.invoke(scheduler, currentVersion, beToTablets, txnId, 
                priority, false, WarehouseManager.DEFAULT_RESOURCE, 99L, mockTable);

        Assertions.assertNotNull(task);
        Assertions.assertTrue(task instanceof AggregateCompactionTask);

        Field requestField = AggregateCompactionTask.class.getDeclaredField("request");
        requestField.setAccessible(true);
        AggregateCompactRequest aggRequest = (AggregateCompactRequest) requestField.get(task);

        Assertions.assertEquals(2, aggRequest.requests.size());

        // Verify parallel config was set in each request
        for (CompactRequest req : aggRequest.requests) {
            Assertions.assertNotNull(req.parallelConfig, "parallelConfig should be set when enabled");
            Assertions.assertTrue(req.parallelConfig.enableParallel);
            Assertions.assertEquals(8, (int) req.parallelConfig.maxParallelPerTablet);
            Assertions.assertFalse(req.unshareSegments);
            Assertions.assertFalse(req.allowBaseCompaction);
            // maxBytesPerSubtask is 0 (let BE use its own config)
            Assertions.assertEquals(0L, (long) req.parallelConfig.maxBytesPerSubtask);
        }

        CompactionTask unshareTask = (CompactionTask) method.invoke(scheduler, currentVersion, beToTablets, txnId,
                PartitionStatistics.CompactionPriority.UNSHARE, false,
                WarehouseManager.DEFAULT_RESOURCE, 99L, mockTable);
        AggregateCompactRequest unshareRequest = (AggregateCompactRequest) requestField.get(unshareTask);
        for (CompactRequest req : unshareRequest.requests) {
            Assertions.assertTrue(req.unshareSegments);
            Assertions.assertNotNull(req.parallelConfig);
            Assertions.assertTrue(req.parallelConfig.enableParallel);
            Assertions.assertEquals(8, (int) req.parallelConfig.maxParallelPerTablet);
            Assertions.assertFalse(req.allowPartialSuccess);
            // A split's own UNSHARE does not force a base compaction on a tablet with nothing to unshare.
            Assertions.assertFalse(req.forceBaseCompaction);
            Assertions.assertFalse(req.allowBaseCompaction);
        }

        // The UNSHARE that ALTER TABLE COMPACT asks for is a manual compaction: a tablet with nothing to unshare runs
        // the forced base compaction instead, even inside a time range that forbids automatic base compaction.
        CompactionTask compactUnshareTask = (CompactionTask) method.invoke(scheduler, currentVersion, beToTablets, txnId,
                PartitionStatistics.CompactionPriority.UNSHARE, true,
                WarehouseManager.DEFAULT_RESOURCE, 99L, mockTable);
        AggregateCompactRequest compactUnshareRequest =
                (AggregateCompactRequest) requestField.get(compactUnshareTask);
        for (CompactRequest req : compactUnshareRequest.requests) {
            Assertions.assertTrue(req.unshareSegments);
            Assertions.assertTrue(req.forceBaseCompaction);
            Assertions.assertTrue(req.allowBaseCompaction);
        }
    }

    /**
     * The table's enable_tablet_write_log property travels on every CompactRequest, on the regular path and on each
     * sub-request of an aggregate compaction, so that the CN records the compaction whatever its own config says.
     */
    @Test
    public void testCompactRequestCarriesEnableTabletWriteLog() throws Exception {
        long currentVersion = 1000L;
        long txnId = 5000L;
        Map<Long, List<Long>> beToTablets = new HashMap<>();
        beToTablets.put(1001L, Lists.newArrayList(101L, 102L));
        beToTablets.put(1002L, Lists.newArrayList(201L, 202L));
        PartitionStatistics.CompactionPriority priority = PartitionStatistics.CompactionPriority.DEFAULT;

        ComputeNode node1 = new ComputeNode(1001L, "192.168.0.1", 9040);
        node1.setBrpcPort(9050);
        ComputeNode node2 = new ComputeNode(1002L, "192.168.0.2", 9040);
        node2.setBrpcPort(9050);
        new Expectations() {
            {
                systemInfoService.getBackendOrComputeNode(1001L);
                result = node1;
                minTimes = 0;
                systemInfoService.getBackendOrComputeNode(1002L);
                result = node2;
                minTimes = 0;
            }
        };
        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) {
                return lakeService;
            }
        };
        new MockUp<LakeAggregator>() {
            @Mock
            public ComputeNode chooseAggregatorNode(ComputeResource computeResource,
                                                    java.util.Collection<ComputeNode> candidateNodes) {
                return node1;
            }
        };

        CompactionScheduler scheduler = new CompactionScheduler(new CompactionMgr(), systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        OlapTable mockTable = Mockito.mock(OlapTable.class);
        Mockito.when(mockTable.getTableProperty()).thenReturn(new TableProperty(new HashMap<>()));
        Mockito.when(mockTable.getBaseCompactionForbiddenTimeRanges()).thenReturn("");
        Mockito.when(mockTable.enableTabletWriteLog()).thenReturn(true);

        Method createTasks = CompactionScheduler.class.getDeclaredMethod("createCompactionTasks",
                long.class, Map.class, long.class, boolean.class, PartitionStatistics.CompactionPriority.class, boolean.class,
                OlapTable.class);
        createTasks.setAccessible(true);
        List<CompactionTask> tasks = (List<CompactionTask>) createTasks.invoke(scheduler, currentVersion, beToTablets,
                txnId, false, priority, false, mockTable);
        Field requestField = CompactionTask.class.getDeclaredField("request");
        requestField.setAccessible(true);
        Assertions.assertEquals(2, tasks.size());
        for (CompactionTask task : tasks) {
            Assertions.assertTrue(((CompactRequest) requestField.get(task)).enableTabletWriteLog);
        }

        Method createAggregateTask = CompactionScheduler.class.getDeclaredMethod("createAggregateCompactionTask",
                long.class, Map.class, long.class, PartitionStatistics.CompactionPriority.class, boolean.class,
                ComputeResource.class, long.class, OlapTable.class);
        createAggregateTask.setAccessible(true);
        CompactionTask aggregateTask = (CompactionTask) createAggregateTask.invoke(scheduler, currentVersion,
                beToTablets, txnId, priority, false, WarehouseManager.DEFAULT_RESOURCE, 99L, mockTable);
        Field aggRequestField = AggregateCompactionTask.class.getDeclaredField("request");
        aggRequestField.setAccessible(true);
        AggregateCompactRequest aggRequest = (AggregateCompactRequest) aggRequestField.get(aggregateTask);
        Assertions.assertEquals(2, aggRequest.requests.size());
        for (CompactRequest req : aggRequest.requests) {
            Assertions.assertTrue(req.enableTabletWriteLog);
        }

        // A table that did not set the property leaves the CN to its own config.
        Mockito.when(mockTable.enableTabletWriteLog()).thenReturn(false);
        tasks = (List<CompactionTask>) createTasks.invoke(scheduler, currentVersion, beToTablets, txnId, false,
                priority, false, mockTable);
        for (CompactionTask task : tasks) {
            Assertions.assertFalse(((CompactRequest) requestField.get(task)).enableTabletWriteLog);
        }
    }

    @Test
    public void testBeginTransactionRegistersLoadedIndexes() throws Exception {
        long dbId = 100L;
        long tableId = 200L;
        long partitionId = 300L;
        long indexId = 400L;
        long txnId = 500L;

        // Create a PhysicalPartition with a visible index
        MaterializedIndex baseIndex = new MaterializedIndex(indexId);
        baseIndex.addTablet(new LakeTablet(1001L), null, false);
        PhysicalPartition physicalPartition = new PhysicalPartition(partitionId, partitionId, baseIndex);

        // Create a real TransactionState that will capture the loaded indexes
        TransactionState txnState = new TransactionState(dbId, Lists.newArrayList(tableId),
                txnId, "COMPACTION_test", null,
                TransactionState.LoadJobSourceType.LAKE_COMPACTION,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "127.0.0.1"),
                0, 60_000);

        new Expectations() {
            {
                globalTransactionMgr.beginTransaction(dbId, (List<Long>) any, anyString,
                        (TransactionState.TxnCoordinator) any,
                        (TransactionState.LoadJobSourceType) any,
                        anyLong, (ComputeResource) any);
                result = txnId;

                globalTransactionMgr.getTransactionState(dbId, txnId);
                result = txnState;
            }
        };

        CompactionScheduler scheduler = new CompactionScheduler(new CompactionMgr(), null,
                globalTransactionMgr, globalStateMgr, "");

        PartitionIdentifier partitionIdentifier = new PartitionIdentifier(dbId, tableId, partitionId);
        long resultTxnId = scheduler.beginTransaction(partitionIdentifier, physicalPartition,
                WarehouseManager.DEFAULT_RESOURCE);

        Assertions.assertEquals(txnId, resultTxnId);

        // Verify loaded indexes were registered
        List<MaterializedIndex> loadedIndexes = txnState.getPartitionLoadedIndexes(tableId, physicalPartition);
        Assertions.assertEquals(1, loadedIndexes.size());
        Assertions.assertEquals(indexId, loadedIndexes.get(0).getId());
    }

    /**
     * Test createPublishOnlyTasks builds CompactRequest with mode=COLLECT_AND_PUBLISH and
     * propagates visible_version / new_version / encryption_meta correctly.
     */
    @Test
    public void testCreatePublishOnlyTasks() throws Exception {
        long visibleVersion = 100L;
        long newVersion = 101L;
        long txnId = 5000L;
        Map<Long, List<Long>> beToTablets = new HashMap<>();
        beToTablets.put(2001L, Lists.newArrayList(301L, 302L));
        beToTablets.put(2002L, Lists.newArrayList(401L));

        ComputeNode node1 = new ComputeNode(2001L, "10.0.0.1", 9040);
        node1.setBrpcPort(9050);
        ComputeNode node2 = new ComputeNode(2002L, "10.0.0.2", 9040);
        node2.setBrpcPort(9050);

        new Expectations() {
            {
                systemInfoService.getBackendOrComputeNode(2001L);
                result = node1;
                systemInfoService.getBackendOrComputeNode(2002L);
                result = node2;
            }
        };
        new Expectations() {
            {
                BrpcProxy.getLakeService("10.0.0.1", 9050);
                result = lakeService;
                BrpcProxy.getLakeService("10.0.0.2", 9050);
                result = lakeService;
            }
        };

        CompactionScheduler scheduler = new CompactionScheduler(new CompactionMgr(), systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        Method method = CompactionScheduler.class.getDeclaredMethod("createPublishOnlyTasks",
                long.class, long.class, Map.class, long.class);
        method.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<CompactionTask> tasks = (List<CompactionTask>) method.invoke(scheduler,
                visibleVersion, newVersion, beToTablets, txnId);

        Assertions.assertNotNull(tasks);
        Assertions.assertEquals(2, tasks.size());

        Field requestField = CompactionTask.class.getDeclaredField("request");
        requestField.setAccessible(true);
        boolean foundNode1 = false;
        for (CompactionTask t : tasks) {
            CompactRequest req = (CompactRequest) requestField.get(t);
            Assertions.assertEquals(com.starrocks.proto.CompactionMode.COLLECT_AND_PUBLISH, req.mode);
            Assertions.assertEquals(visibleVersion, (long) req.visibleVersion);
            Assertions.assertEquals(newVersion, (long) req.newVersion);
            Assertions.assertEquals(visibleVersion, (long) req.version);
            Assertions.assertEquals(txnId, (long) req.txnId);
            Assertions.assertTrue(req.allowPartialSuccess);
            if (t.getNodeId() == 2001L) {
                foundNode1 = true;
                Assertions.assertEquals(2, req.tabletIds.size());
            } else if (t.getNodeId() == 2002L) {
                Assertions.assertEquals(1, req.tabletIds.size());
            }
        }
        Assertions.assertTrue(foundNode1);
    }

    /**
     * Test createPublishOnlyTasks fails fast when a BE node has been dropped.
     */
    @Test
    public void testCreatePublishOnlyTasksFailsWhenNodeDropped() throws Exception {
        Map<Long, List<Long>> beToTablets = new HashMap<>();
        beToTablets.put(9999L, Lists.newArrayList(101L));

        new Expectations() {
            {
                systemInfoService.getBackendOrComputeNode(9999L);
                result = null;
            }
        };

        CompactionScheduler scheduler = new CompactionScheduler(new CompactionMgr(), systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        Method method = CompactionScheduler.class.getDeclaredMethod("createPublishOnlyTasks",
                long.class, long.class, Map.class, long.class);
        method.setAccessible(true);
        ExceptionChecker.expectThrows(InvocationTargetException.class,
                () -> method.invoke(scheduler, 10L, 11L, beToTablets, 1L));
    }

    /**
     * Level 2: when the partition's table has file_bundling enabled,
     * startPublishOnly must build an AggregateCompactionTask (single
     * aggregate_compact RPC to one aggregator BE) instead of per-BE
     * CompactionTasks. This is what produces the CombinedTxnLogPB that the
     * aggregate_publish_version path on the BE reads at publish time.
     */
    @Test
    public void testStartPublishOnlyRoutesBundledTableToAggregator() throws Exception {
        long dbId = 100L;
        long tableId = 200L;
        long partitionId = 300L;
        long txnId = 5000L;
        long beId = 2001L;
        PartitionIdentifier pid = new PartitionIdentifier(dbId, tableId, partitionId);
        PartitionStatistics stats = new PartitionStatistics(pid);
        stats.setCurrentVersion(new com.starrocks.lake.compaction.PartitionVersion(10L, System.currentTimeMillis()));
        stats.setCompactionScore(new Quantiles(1.0, 2.0, 3.0));
        PartitionStatisticsSnapshot snapshot = new PartitionStatisticsSnapshot(stats);

        LakeTable bundled = new LakeTable();
        bundled.setFileBundling(true);
        PhysicalPartition pp = new PhysicalPartition(partitionId, partitionId, new MaterializedIndex());

        CompactionMgr compactionManager = new CompactionMgr();
        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        ComputeNode node = new ComputeNode(beId, "10.0.0.1", 9040);
        node.setBrpcPort(9050);

        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return warehouseManager;
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long id) {
                return new Database(dbId, "db");
            }
            @Mock
            public Table getTable(Long dbIdParam, Long tableIdParam) {
                return bundled;
            }
        };
        new MockUp<OlapTable>() {
            @Mock
            public PhysicalPartition getPhysicalPartition(long ppId) {
                return pp;
            }
        };
        new MockUp<CompactionScheduler>() {
            @Mock
            protected Map<Long, List<Long>> collectPartitionTablets(PhysicalPartition partition,
                                                                     ComputeResource computeResource) {
                Map<Long, List<Long>> m = new HashMap<>();
                m.put(beId, Lists.newArrayList(11L, 12L));
                return m;
            }
            @Mock
            protected long beginTransaction(PartitionIdentifier partition, PhysicalPartition physicalPartition,
                                            ComputeResource computeResource) {
                return txnId;
            }
        };
        new MockUp<CompactionTask>() {
            @Mock
            public void sendRequest() {
                // no-op
            }
        };
        new MockUp<AggregateCompactionTask>() {
            @Mock
            public void sendRequest() {
                // no-op
            }
        };

        new Expectations() {
            {
                warehouseManager.getCompactionComputeResource(tableId);
                result = WarehouseManager.DEFAULT_RESOURCE;
                warehouseManager.getWarehouse(anyLong);
                result = warehouse;
                warehouse.getName();
                result = "wh";
                systemInfoService.getBackendOrComputeNode(beId);
                result = node;
            }
        };
        new Expectations() {
            {
                BrpcProxy.getLakeService("10.0.0.1", 9050);
                result = lakeService;
            }
        };

        Method m = CompactionScheduler.class.getDeclaredMethod("startPublishOnly",
                PartitionIdentifier.class, String.class);
        m.setAccessible(true);
        Object result = m.invoke(scheduler, snapshot.getPartition(), "test");
        Assertions.assertNotNull(result);
        Assertions.assertTrue(result instanceof CompactionJob);
        CompactionJob job = (CompactionJob) result;
        Assertions.assertEquals(CompactionJob.JobType.PUBLISH_ONLY, job.getJobType());

        // The single task on the job must be the aggregator variant.
        Field tasksField = CompactionJob.class.getDeclaredField("tasks");
        tasksField.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<CompactionTask> tasks = (List<CompactionTask>) tasksField.get(job);
        Assertions.assertEquals(1, tasks.size());
        Assertions.assertTrue(tasks.get(0) instanceof AggregateCompactionTask,
                "bundled table must route to AggregateCompactionTask");
    }

    /**
     * Test schedulePartitionPublish iteration: empty getAllPartitions() must early-return cleanly.
     */
    @Test
    public void testSchedulePartitionPublishWithNoPartitions() throws Exception {
        CompactionMgr compactionManager = new CompactionMgr();
        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        Method method = CompactionScheduler.class.getDeclaredMethod("schedulePartitionPublish");
        method.setAccessible(true);
        // No partitions registered; should be a no-op.
        Assertions.assertDoesNotThrow(() -> method.invoke(scheduler));
    }

    /**
     * Test schedulePartitionPublish skips partitions in runningCompactions and disabledIds.
     */
    @Test
    public void testSchedulePartitionPublishSkipsBusyAndDisabled() throws Exception {
        long dbId = 100L;
        long tableId = 200L;
        long partitionId = 300L;
        PartitionIdentifier partition = new PartitionIdentifier(dbId, tableId, partitionId);

        CompactionMgr compactionManager = new CompactionMgr();
        // Trigger lazy stats creation by routing a fake "loading finished" through it.
        compactionManager.handleLoadingFinished(partition, 1L, System.currentTimeMillis(), null);
        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        // Mark partition busy via reflection on runningCompactions.
        Field rcField = CompactionScheduler.class.getDeclaredField("runningCompactions");
        rcField.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<PartitionIdentifier, CompactionJob> rc =
                (Map<PartitionIdentifier, CompactionJob>) rcField.get(scheduler);
        Database db = new Database();
        Table table = new Table(Table.TableType.CLOUD_NATIVE);
        PhysicalPartition pp = new PhysicalPartition(0, 1, new MaterializedIndex());
        rc.put(partition, new CompactionJob(db, table, pp, 1L, true, null, "", null));

        Method method = CompactionScheduler.class.getDeclaredMethod("schedulePartitionPublish");
        method.setAccessible(true);
        // Partition is busy → method should NOT register a new job for it; the existing
        // entry stays. Original CompactionJob is what we put in.
        Assertions.assertDoesNotThrow(() -> method.invoke(scheduler));
        Assertions.assertEquals(1, rc.size());
    }

    /**
     * schedulePartitionPublish drives a partition through the trigger and into
     * startPublishOnly when the partition is eligible. We force startPublishOnly to
     * fail at the "db == null" branch so the call returns null and no job is
     * registered, but every line up to and through startPublishOnly's first
     * branch is now exercised. This is the workhorse test that lifts coverage
     * for lines 176-189 + the early portion of startPublishOnly.
     */
    @Test
    public void testSchedulePartitionPublishDrivesThroughStartPublishOnly() throws Exception {
        // Set thresholds so the trigger fires.
        int savedDelta = Config.lake_compaction_version_delta_threshold;
        int savedMaxTasks = Config.lake_compaction_max_tasks;
        Config.lake_compaction_version_delta_threshold = 1;
        // Give the per-warehouse concurrency budget (B3 gate) a positive limit
        // independent of alive-node counts so schedulePartitionPublish proceeds to
        // startPublishOnly instead of being skipped as "warehouse saturated".
        Config.lake_compaction_max_tasks = 100;
        try {
            long dbId = 100L;
            long tableId = 200L;
            long partitionId = 300L;
            PartitionIdentifier partition = new PartitionIdentifier(dbId, tableId, partitionId);

            CompactionMgr compactionManager = new CompactionMgr();
            // version=10, lastPublishVisibleVersion=0 → versionDelta=10 ≥ threshold=1 → trigger fires.
            compactionManager.handleLoadingFinished(partition, 10L, System.currentTimeMillis(),
                    new Quantiles(1.0, 2.0, 3.0));

            // B3 budget gate resolves the partition's compute resource before
            // startPublishOnly; make it return the default resource so the gate passes.
            new Expectations() {
                {
                    warehouseManager.getCompactionComputeResource(anyLong);
                    result = WarehouseManager.DEFAULT_RESOURCE;
                    minTimes = 0;
                }
            };

            // Make startPublishOnly hit the db == null branch immediately.
            new MockUp<GlobalStateMgr>() {
                @Mock
                public LocalMetastore getLocalMetastore() {
                    return new LocalMetastore(globalStateMgr, null, null);
                }
            };
            new MockUp<LocalMetastore>() {
                @Mock
                public Database getDb(long id) {
                    return null;
                }
            };

            CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                    globalTransactionMgr, globalStateMgr, "");

            Method method = CompactionScheduler.class.getDeclaredMethod("schedulePartitionPublish");
            method.setAccessible(true);
            Assertions.assertDoesNotThrow(() -> method.invoke(scheduler));

            // db == null path calls compactionManager.removePartition; the partition
            // must no longer be tracked.
            Assertions.assertNull(compactionManager.getStatistics(partition));
        } finally {
            Config.lake_compaction_version_delta_threshold = savedDelta;
            Config.lake_compaction_max_tasks = savedMaxTasks;
        }
    }

    /**
     * startPublishOnly returns null and removes the partition when getDb returns null.
     */
    @Test
    public void testStartPublishOnlyDbNotFound() throws Exception {
        long dbId = 100L;
        long tableId = 200L;
        long partitionId = 300L;
        PartitionIdentifier partitionId2 = new PartitionIdentifier(dbId, tableId, partitionId);
        PartitionStatistics stats = new PartitionStatistics(partitionId2);
        stats.setCurrentVersion(new com.starrocks.lake.compaction.PartitionVersion(10L, System.currentTimeMillis()));
        stats.setCompactionScore(new Quantiles(1.0, 2.0, 3.0));
        PartitionStatisticsSnapshot snapshot = new PartitionStatisticsSnapshot(stats);

        CompactionMgr compactionManager = new CompactionMgr();
        compactionManager.handleLoadingFinished(partitionId2, 10L, System.currentTimeMillis(),
                new Quantiles(1.0, 2.0, 3.0));
        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long id) {
                return null;
            }
        };

        Method m = CompactionScheduler.class.getDeclaredMethod("startPublishOnly",
                PartitionIdentifier.class, String.class);
        m.setAccessible(true);
        Object result = m.invoke(scheduler, snapshot.getPartition(), "test");
        Assertions.assertNull(result);
        // db == null path also removes the partition.
        Assertions.assertNull(compactionManager.getStatistics(partitionId2));
    }

    /**
     * startPublishOnly aborts when getCompactionComputeResource throws ErrorReportException
     * (warehouse not available / suspended).
     */
    @Test
    public void testStartPublishOnlyWarehouseResolutionFails() throws Exception {
        long dbId = 100L;
        long tableId = 200L;
        long partitionId = 300L;
        PartitionIdentifier pid = new PartitionIdentifier(dbId, tableId, partitionId);
        PartitionStatistics stats = new PartitionStatistics(pid);
        stats.setCurrentVersion(new com.starrocks.lake.compaction.PartitionVersion(10L, System.currentTimeMillis()));
        stats.setCompactionScore(new Quantiles(1.0, 2.0, 3.0));
        PartitionStatisticsSnapshot snapshot = new PartitionStatisticsSnapshot(stats);

        CompactionMgr compactionManager = new CompactionMgr();
        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return warehouseManager;
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long id) {
                return new Database(dbId, "db");
            }
        };
        new Expectations() {
            {
                warehouseManager.getCompactionComputeResource(tableId);
                result = ErrorReportException.report(ErrorCode.ERR_WAREHOUSE_UNAVAILABLE, "test_wh");
            }
        };

        Method m = CompactionScheduler.class.getDeclaredMethod("startPublishOnly",
                PartitionIdentifier.class, String.class);
        m.setAccessible(true);
        Object result = m.invoke(scheduler, snapshot.getPartition(), "test");
        Assertions.assertNull(result);
    }

    /**
     * startPublishOnly returns null when the table is in SCHEMA_CHANGE state. Cross-version
     * apply with alter_metadata is unsupported; the autonomous path must defer.
     */
    @Test
    public void testStartPublishOnlySkipsSchemaChange() throws Exception {
        long dbId = 100L;
        long tableId = 200L;
        long partitionId = 300L;
        PartitionIdentifier pid = new PartitionIdentifier(dbId, tableId, partitionId);
        PartitionStatistics stats = new PartitionStatistics(pid);
        stats.setCurrentVersion(new com.starrocks.lake.compaction.PartitionVersion(10L, System.currentTimeMillis()));
        stats.setCompactionScore(new Quantiles(1.0, 2.0, 3.0));
        PartitionStatisticsSnapshot snapshot = new PartitionStatisticsSnapshot(stats);

        LakeTable table = new LakeTable();
        table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);

        CompactionMgr compactionManager = new CompactionMgr();
        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return warehouseManager;
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long id) {
                return new Database(dbId, "db");
            }
            @Mock
            public Table getTable(Long dbIdParam, Long tableIdParam) {
                return table;
            }
        };
        new Expectations() {
            {
                warehouseManager.getCompactionComputeResource(tableId);
                result = WarehouseManager.DEFAULT_RESOURCE;
                warehouseManager.getWarehouse(anyLong);
                result = warehouse;
            }
        };

        Method m = CompactionScheduler.class.getDeclaredMethod("startPublishOnly",
                PartitionIdentifier.class, String.class);
        m.setAccessible(true);
        Object result = m.invoke(scheduler, snapshot.getPartition(), "test");
        Assertions.assertNull(result);
    }

    /**
     * startPublishOnly returns null and removes the partition when the physical partition
     * is no longer attached to the table (e.g. dropped concurrently).
     */
    @Test
    public void testStartPublishOnlyPartitionGone() throws Exception {
        long dbId = 100L;
        long tableId = 200L;
        long partitionId = 300L;
        PartitionIdentifier pid = new PartitionIdentifier(dbId, tableId, partitionId);
        PartitionStatistics stats = new PartitionStatistics(pid);
        stats.setCurrentVersion(new com.starrocks.lake.compaction.PartitionVersion(10L, System.currentTimeMillis()));
        stats.setCompactionScore(new Quantiles(1.0, 2.0, 3.0));
        PartitionStatisticsSnapshot snapshot = new PartitionStatisticsSnapshot(stats);

        LakeTable table = new LakeTable();
        // table.getPhysicalPartition(...) defaults to null when none is registered.

        CompactionMgr compactionManager = new CompactionMgr();
        compactionManager.handleLoadingFinished(pid, 10L, System.currentTimeMillis(),
                new Quantiles(1.0, 2.0, 3.0));
        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return warehouseManager;
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long id) {
                return new Database(dbId, "db");
            }
            @Mock
            public Table getTable(Long dbIdParam, Long tableIdParam) {
                return table;
            }
        };
        new MockUp<OlapTable>() {
            @Mock
            public PhysicalPartition getPhysicalPartition(long ppId) {
                return null;
            }
        };
        new Expectations() {
            {
                warehouseManager.getCompactionComputeResource(tableId);
                result = WarehouseManager.DEFAULT_RESOURCE;
                warehouseManager.getWarehouse(anyLong);
                result = warehouse;
            }
        };

        Method m = CompactionScheduler.class.getDeclaredMethod("startPublishOnly",
                PartitionIdentifier.class, String.class);
        m.setAccessible(true);
        Object result = m.invoke(scheduler, snapshot.getPartition(), "test");
        Assertions.assertNull(result);
        // partition gone path also removes it from the manager.
        Assertions.assertNull(compactionManager.getStatistics(pid));
    }

    /**
     * startPublishOnly returns null when no BE owns any tablet of the partition
     * (collectPartitionTablets returns empty). This is the case where the partition's
     * shards have not yet been assigned (rare but possible on cluster start).
     */
    @Test
    public void testStartPublishOnlyEmptyBeToTablets() throws Exception {
        long dbId = 100L;
        long tableId = 200L;
        long partitionId = 300L;
        PartitionIdentifier pid = new PartitionIdentifier(dbId, tableId, partitionId);
        PartitionStatistics stats = new PartitionStatistics(pid);
        stats.setCurrentVersion(new com.starrocks.lake.compaction.PartitionVersion(10L, System.currentTimeMillis()));
        stats.setCompactionScore(new Quantiles(1.0, 2.0, 3.0));
        PartitionStatisticsSnapshot snapshot = new PartitionStatisticsSnapshot(stats);

        LakeTable table = new LakeTable();
        PhysicalPartition pp = new PhysicalPartition(partitionId, partitionId, new MaterializedIndex());

        CompactionMgr compactionManager = new CompactionMgr();
        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return warehouseManager;
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long id) {
                return new Database(dbId, "db");
            }
            @Mock
            public Table getTable(Long dbIdParam, Long tableIdParam) {
                return table;
            }
        };
        new MockUp<OlapTable>() {
            @Mock
            public PhysicalPartition getPhysicalPartition(long ppId) {
                return pp;
            }
        };
        new MockUp<CompactionScheduler>() {
            @Mock
            protected Map<Long, List<Long>> collectPartitionTablets(PhysicalPartition partition,
                                                                     ComputeResource computeResource) {
                return new HashMap<>();
            }
        };
        new Expectations() {
            {
                warehouseManager.getCompactionComputeResource(tableId);
                result = WarehouseManager.DEFAULT_RESOURCE;
                warehouseManager.getWarehouse(anyLong);
                result = warehouse;
            }
        };

        Method m = CompactionScheduler.class.getDeclaredMethod("startPublishOnly",
                PartitionIdentifier.class, String.class);
        m.setAccessible(true);
        Object result = m.invoke(scheduler, snapshot.getPartition(), "test");
        Assertions.assertNull(result);
    }

    /**
     * Full success path: startPublishOnly builds and registers a PUBLISH_ONLY job.
     * This is the largest single-test coverage gain — exercises the entire happy
     * path through createPublishOnlyTasks and sendRequest.
     */
    @Test
    public void testStartPublishOnlySuccess() throws Exception {
        long dbId = 100L;
        long tableId = 200L;
        long partitionId = 300L;
        long txnId = 5000L;
        long beId = 2001L;
        PartitionIdentifier pid = new PartitionIdentifier(dbId, tableId, partitionId);
        PartitionStatistics stats = new PartitionStatistics(pid);
        stats.setCurrentVersion(new com.starrocks.lake.compaction.PartitionVersion(10L, System.currentTimeMillis()));
        stats.setCompactionScore(new Quantiles(1.0, 2.0, 3.0));
        PartitionStatisticsSnapshot snapshot = new PartitionStatisticsSnapshot(stats);

        LakeTable table = new LakeTable();
        PhysicalPartition pp = new PhysicalPartition(partitionId, partitionId, new MaterializedIndex());

        CompactionMgr compactionManager = new CompactionMgr();
        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        ComputeNode node = new ComputeNode(beId, "10.0.0.1", 9040);
        node.setBrpcPort(9050);

        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return warehouseManager;
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long id) {
                return new Database(dbId, "db");
            }
            @Mock
            public Table getTable(Long dbIdParam, Long tableIdParam) {
                return table;
            }
        };
        new MockUp<OlapTable>() {
            @Mock
            public PhysicalPartition getPhysicalPartition(long ppId) {
                return pp;
            }
        };
        new MockUp<CompactionScheduler>() {
            @Mock
            protected Map<Long, List<Long>> collectPartitionTablets(PhysicalPartition partition,
                                                                     ComputeResource computeResource) {
                Map<Long, List<Long>> m = new HashMap<>();
                m.put(beId, Lists.newArrayList(11L, 12L));
                return m;
            }
            @Mock
            protected long beginTransaction(PartitionIdentifier partition, PhysicalPartition physicalPartition,
                                            ComputeResource computeResource) {
                return txnId;
            }
        };
        new MockUp<CompactionTask>() {
            @Mock
            public void sendRequest() {
                // no-op: avoid triggering real BRpc
            }
        };

        new Expectations() {
            {
                warehouseManager.getCompactionComputeResource(tableId);
                result = WarehouseManager.DEFAULT_RESOURCE;
                warehouseManager.getWarehouse(anyLong);
                result = warehouse;
                warehouse.getName();
                result = "wh";
                systemInfoService.getBackendOrComputeNode(beId);
                result = node;
            }
        };
        new Expectations() {
            {
                BrpcProxy.getLakeService("10.0.0.1", 9050);
                result = lakeService;
            }
        };

        Method m = CompactionScheduler.class.getDeclaredMethod("startPublishOnly",
                PartitionIdentifier.class, String.class);
        m.setAccessible(true);
        Object result = m.invoke(scheduler, snapshot.getPartition(), "test");
        Assertions.assertNotNull(result);
        Assertions.assertTrue(result instanceof CompactionJob);
        Assertions.assertEquals(CompactionJob.JobType.PUBLISH_ONLY, ((CompactionJob) result).getJobType());
        Assertions.assertEquals(txnId, ((CompactionJob) result).getTxnId());
    }

    /**
     * schedulePartitionPublish: a partition whose tableId is in disabledIds must
     * be skipped via the disabledIds.contains() branch (line 177). Use the
     * scheduler's own disable string at construction time so the runtime
     * Set<Long> matches what's checked at iteration time.
     */
    @Test
    public void testSchedulePartitionPublishSkipsDisabledTable() throws Exception {
        long dbId = 100L;
        long tableId = 7777L;
        long partitionId = 300L;
        PartitionIdentifier partition = new PartitionIdentifier(dbId, tableId, partitionId);

        CompactionMgr compactionManager = new CompactionMgr();
        compactionManager.handleLoadingFinished(partition, 10L, System.currentTimeMillis(),
                new Quantiles(1.0, 2.0, 3.0));
        // Construct the scheduler with disableIdsStr so disabledIds includes this tableId.
        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, String.valueOf(tableId));

        Method method = CompactionScheduler.class.getDeclaredMethod("schedulePartitionPublish");
        method.setAccessible(true);
        Assertions.assertDoesNotThrow(() -> method.invoke(scheduler));

        // The partition is still tracked because schedulePartitionPublish only
        // skipped it; nothing called removePartition.
        Assertions.assertNotNull(compactionManager.getStatistics(partition));
    }

    /**
     * schedulePartitionPublish: when evaluatePublishTrigger returns null (none of
     * the trigger strategies match), the partition must be skipped via the
     * "if (reason == null) continue;" branch (line 189). Drives version_delta=0.
     */
    @Test
    public void testSchedulePartitionPublishSkipsWhenNoTrigger() throws Exception {
        int savedDelta = Config.lake_compaction_version_delta_threshold;
        long savedInterval = Config.lake_compaction_max_interval_ms;
        Config.lake_compaction_version_delta_threshold = 1000;
        Config.lake_compaction_max_interval_ms = Long.MAX_VALUE / 2;
        try {
            long dbId = 100L;
            long tableId = 200L;
            long partitionId = 300L;
            PartitionIdentifier partition = new PartitionIdentifier(dbId, tableId, partitionId);

            CompactionMgr compactionManager = new CompactionMgr();
            // versionDelta = currentVersion - lastPublishVisibleVersion = 1 - 0 = 1
            // 1 < threshold=1000; high-score not triggered (score=3.0 < default 50);
            // max-interval not reached (its clock starts now). reason == null.
            compactionManager.handleLoadingFinished(partition, 1L, System.currentTimeMillis(),
                    new Quantiles(1.0, 2.0, 3.0));
            CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                    globalTransactionMgr, globalStateMgr, "");

            Method method = CompactionScheduler.class.getDeclaredMethod("schedulePartitionPublish");
            method.setAccessible(true);
            Assertions.assertDoesNotThrow(() -> method.invoke(scheduler));

            // Partition still tracked — no startPublishOnly was attempted.
            Assertions.assertNotNull(compactionManager.getStatistics(partition));
        } finally {
            Config.lake_compaction_version_delta_threshold = savedDelta;
            Config.lake_compaction_max_interval_ms = savedInterval;
        }
    }

    /**
     * A compaction version during ROLLUP has no rollup txn vlog and fails the rollup publish on every retry
     * (RB-320), so startPublishOnly defers the partition like startCompaction does.
     */
    @Test
    public void testStartPublishOnlyDefersRollup() throws Exception {
        long dbId = 100L;
        long tableId = 200L;
        long partitionId = 300L;
        PartitionIdentifier pid = new PartitionIdentifier(dbId, tableId, partitionId);

        LakeTable table = new LakeTable();
        table.setState(OlapTable.OlapTableState.ROLLUP);

        CompactionMgr compactionManager = new CompactionMgr();
        compactionManager.handleLoadingFinished(pid, 10L, System.currentTimeMillis(), new Quantiles(1.0, 2.0, 3.0));
        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                globalTransactionMgr, globalStateMgr, "");

        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return warehouseManager;
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long id) {
                return new Database(dbId, "db");
            }
            @Mock
            public Table getTable(Long dbIdParam, Long tableIdParam) {
                return table;
            }
        };
        new Expectations() {
            {
                warehouseManager.getCompactionComputeResource(tableId);
                result = WarehouseManager.DEFAULT_RESOURCE;
                warehouseManager.getWarehouse(anyLong);
                result = warehouse;
            }
        };

        long before = System.currentTimeMillis();
        Method m = CompactionScheduler.class.getDeclaredMethod("startPublishOnly",
                PartitionIdentifier.class, String.class);
        m.setAccessible(true);
        Assertions.assertNull(m.invoke(scheduler, pid, "test"));
        Assertions.assertTrue(compactionManager.getStatistics(pid).getNextCompactionTime() > before);
    }

    /**
     * schedulePartitionPublish must not reach startPublishOnly (which would drop the partition here, as there is
     * no database) for a partition that is backing off, whose table holds a compaction txn of the previous leader,
     * or that is off the compaction allowlist; and it must not fail on statistics without a score.
     */
    @Test
    public void testSchedulePartitionPublishSkipsIneligiblePartitions() throws Exception {
        int savedDelta = Config.lake_compaction_version_delta_threshold;
        int savedMaxTasks = Config.lake_compaction_max_tasks;
        Config.lake_compaction_version_delta_threshold = 1;
        Config.lake_compaction_max_tasks = 100;
        try {
            long now = System.currentTimeMillis();
            CompactionMgr compactionManager = new CompactionMgr();
            // ALTER TABLE COMPACT on a partition that was never loaded leaves statistics with no score.
            PartitionIdentifier noScore = new PartitionIdentifier(100L, 200L, 300L);
            compactionManager.triggerManualCompaction(noScore);
            // Backing off after a failed or empty collect.
            PartitionIdentifier backingOff = new PartitionIdentifier(100L, 201L, 301L);
            compactionManager.handleLoadingFinished(backingOff, 10L, now, new Quantiles(1.0, 2.0, 3.0));
            compactionManager.enableCompactionAfter(backingOff, 3600_000L);
            // Its table still has a compaction txn that the previous leader began.
            PartitionIdentifier startupTxn = new PartitionIdentifier(100L, 202L, 302L);
            compactionManager.handleLoadingFinished(startupTxn, 10L, now, new Quantiles(1.0, 2.0, 3.0));
            compactionManager.getRemainedActiveCompactionTxnWhenStart().put(9999L, 202L);
            // Off the compaction allowlist.
            PartitionIdentifier notAllowed = new PartitionIdentifier(100L, 203L, 303L);
            compactionManager.handleLoadingFinished(notAllowed, 10L, now, new Quantiles(1.0, 2.0, 3.0));

            new Expectations() {
                {
                    warehouseManager.getCompactionComputeResource(anyLong);
                    result = WarehouseManager.DEFAULT_RESOURCE;
                    minTimes = 0;
                }
            };
            new MockUp<GlobalStateMgr>() {
                @Mock
                public LocalMetastore getLocalMetastore() {
                    return new LocalMetastore(globalStateMgr, null, null);
                }
            };
            new MockUp<LocalMetastore>() {
                @Mock
                public Database getDb(long id) {
                    return null;
                }
            };

            CompactionScheduler scheduler = new CompactionScheduler(compactionManager, systemInfoService,
                    globalTransactionMgr, globalStateMgr, "");
            scheduler.updateCompactionAllowlist("ALLOWLIST", "200;201;202");
            Method method = CompactionScheduler.class.getDeclaredMethod("schedulePartitionPublish");
            method.setAccessible(true);
            Assertions.assertDoesNotThrow(() -> method.invoke(scheduler));

            for (PartitionIdentifier p : Lists.newArrayList(noScore, backingOff, startupTxn, notAllowed)) {
                Assertions.assertNotNull(compactionManager.getStatistics(p), p.toString());
            }
            // The max-interval clock starts once the partition is evaluated, not before.
            Assertions.assertTrue(compactionManager.getStatistics(noScore).getLastPublishTimeMs() > 0);
            Assertions.assertEquals(0L, compactionManager.getStatistics(backingOff).getLastPublishTimeMs());
        } finally {
            Config.lake_compaction_version_delta_threshold = savedDelta;
            Config.lake_compaction_max_tasks = savedMaxTasks;
        }
    }

    /**
     * A PUBLISH_ONLY job whose CNs merged no local result is aborted instead of committing a version bump of
     * every tablet; the next trigger counts versions from the version the CNs checked, after a back-off.
     */
    @Test
    public void testEmptyPublishOnlyIsAbortedAndBacksOff() throws Exception {
        CompactionMgr compactionManager = new CompactionMgr();
        PartitionIdentifier partitionId = new PartitionIdentifier(1, 2, 3);
        compactionManager.handleLoadingFinished(partitionId, 20L, System.currentTimeMillis(),
                new Quantiles(1.0, 2.0, 3.0));

        MockedWarehouseManager mockedWarehouseManager = new MockedWarehouseManager();
        mockedWarehouseManager.initDefaultWarehouse();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return mockedWarehouseManager;
            }
            @Mock
            public boolean isLeader() {
                return true;
            }
            @Mock
            public boolean isReady() {
                return true;
            }
        };

        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");
        PhysicalPartition partition = new PhysicalPartition(3, 3, new MaterializedIndex());
        CompactionJob job = new CompactionJob(new Database(), new LakeTable(), partition, 100, true,
                WarehouseManager.DEFAULT_RESOURCE, "wh", null);
        job.setJobType(CompactionJob.JobType.PUBLISH_ONLY);
        job.setPublishBaseVersion(18L);
        new MockUp<CompactionJob>() {
            @Mock
            public CompactionTask.TaskResult getResult() {
                return CompactionTask.TaskResult.ALL_SUCCESS;
            }
            @Mock
            public boolean hasCollectedResults() {
                return false;
            }
        };
        compactionScheduler.getRunningCompactions().put(partitionId, job);

        long before = System.currentTimeMillis();
        compactionScheduler.runOneCycle();

        Assertions.assertFalse(compactionScheduler.getRunningCompactions().containsKey(partitionId));
        PartitionStatistics statistics = compactionManager.getStatistics(partitionId);
        Assertions.assertEquals(18L, statistics.getLastPublishVisibleVersion());
        Assertions.assertTrue(statistics.getLastPublishTimeMs() >= before);
        Assertions.assertTrue(statistics.getNextCompactionTime() > before);
        new Verifications() {
            {
                globalTransactionMgr.abortTransaction(anyLong, 100L, anyString, (List) any, (List) any, null);
                times = 1;
            }
        };
    }

    /**
     * With autonomous compaction on, score-driven legacy jobs stop, but an explicit request still runs:
     * ALTER TABLE COMPACT, and the UNSHARE compaction that a tablet split waits for in CLEANING. So does a
     * partition whose score reaches the ingestion slowdown threshold (100 by default).
     */
    @Test
    public void testPriorityCompactionStillRunsWithAutonomousCompaction() throws Exception {
        CompactionMgr compactionManager = new CompactionMgr();
        PartitionIdentifier byScore = new PartitionIdentifier(1, 2, 3);
        PartitionIdentifier manual = new PartitionIdentifier(1, 2, 4);
        PartitionIdentifier unshare = new PartitionIdentifier(1, 2, 5);
        PartitionIdentifier slowingDown = new PartitionIdentifier(1, 2, 6);
        for (PartitionIdentifier p : Lists.newArrayList(byScore, manual, unshare)) {
            compactionManager.handleLoadingFinished(p, 10, System.currentTimeMillis(),
                    Quantiles.compute(Lists.newArrayList(50d)));
        }
        compactionManager.handleLoadingFinished(slowingDown, 10, System.currentTimeMillis(),
                Quantiles.compute(Lists.newArrayList(150d)));
        compactionManager.triggerManualCompaction(manual);
        compactionManager.triggerUnshareCompaction(unshare);

        boolean savedAutonomous = Config.enable_lake_autonomous_compaction;
        int savedMaxTasks = Config.lake_compaction_max_tasks;
        long savedSlowdown = Config.lake_ingest_slowdown_threshold;
        Config.enable_lake_autonomous_compaction = true;
        Config.lake_compaction_max_tasks = 100;
        Config.lake_ingest_slowdown_threshold = 100;
        try {
            MockedWarehouseManager mockedWarehouseManager = new MockedWarehouseManager();
            mockedWarehouseManager.initDefaultWarehouse();
            new MockUp<GlobalStateMgr>() {
                @Mock
                public WarehouseManager getWarehouseMgr() {
                    return mockedWarehouseManager;
                }
            };
            List<PartitionIdentifier> started = new ArrayList<>();
            new MockUp<CompactionScheduler>() {
                @Mock
                protected CompactionJob startCompaction(PartitionStatisticsSnapshot partitionStatisticsSnapshot,
                        CompactionWarehouseInfo info) {
                    started.add(partitionStatisticsSnapshot.getPartition());
                    return null;
                }
            };
            CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null,
                    globalTransactionMgr, globalStateMgr, "");
            Method method = CompactionScheduler.class.getDeclaredMethod("scheduleNewCompaction");
            method.setAccessible(true);
            method.invoke(compactionScheduler);

            Assertions.assertEquals(Sets.newHashSet(manual, unshare, slowingDown), Sets.newHashSet(started));
        } finally {
            Config.enable_lake_autonomous_compaction = savedAutonomous;
            Config.lake_compaction_max_tasks = savedMaxTasks;
            Config.lake_ingest_slowdown_threshold = savedSlowdown;
        }
    }

    /**
     * Drive runOneCycle through scheduleNewCompaction and assert that
     * GAUGE_LAKE_COMPACTION_SCORE_AT_TRIGGER is updated when a compaction job lands in
     * runningCompactions. The gauge holds the rounded score of the most recent trigger, so after
     * two partitions are scheduled it equals one of {42, 99} — whichever ran last. Uses
     * the same pattern as testCompactionWarehouseLimit but threads a real Quantiles through
     * to the CompactionJob so the score-before getter is non-null and the score update
     * path is exercised.
     */
    @Test
    public void testScoreGaugeUpdatedWhenJobStarts() {
        CompactionMgr compactionManager = new CompactionMgr();

        PartitionIdentifier partition1 = new PartitionIdentifier(1, 2, 3);
        PartitionIdentifier partition2 = new PartitionIdentifier(1, 2, 4);

        compactionManager.handleLoadingFinished(partition1, 10, System.currentTimeMillis(),
                                                Quantiles.compute(Lists.newArrayList(42d)));
        compactionManager.handleLoadingFinished(partition2, 10, System.currentTimeMillis(),
                                                Quantiles.compute(Lists.newArrayList(99d)));

        ComputeNode c1 = new ComputeNode(10001L, "192.168.0.2", 9050);
        ComputeNode c2 = new ComputeNode(10002L, "192.168.0.3", 9050);

        MockedWarehouseManager mockedWarehouseManager = new MockedWarehouseManager();
        mockedWarehouseManager.initDefaultWarehouse();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return mockedWarehouseManager;
            }
            @Mock
            public boolean isLeader() {
                return true;
            }
            @Mock
            public boolean isReady() {
                return true;
            }
        };
        mockedWarehouseManager.setComputeNodesAssignedToTablet(Sets.newHashSet(c1, c2));

        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");

        new MockUp<CompactionScheduler>() {
            @Mock
            protected CompactionJob startCompaction(PartitionStatisticsSnapshot partitionStatisticsSnapshot,
                    CompactionWarehouseInfo info) {
                Database db = new Database();
                Table table = new LakeTable();
                long partitionId = partitionStatisticsSnapshot.getPartition().getPartitionId();
                PhysicalPartition partition = new PhysicalPartition(partitionId, partitionId, new MaterializedIndex());
                // Thread the real Quantiles through so the histogram update site has a non-null
                // scoreBefore to read from.
                return new CompactionJob(db, table, partition, 100, false,
                        info.computeResource, info.warehouseName,
                        partitionStatisticsSnapshot.getCompactionScore());
            }
        };
        new MockUp<CompactionJob>() {
            @Mock
            public int getNumTabletCompactionTasks() {
                return 1;
            }
        };

        compactionScheduler.runOneCycle();
        Assertions.assertEquals(2, compactionScheduler.getRunningCompactions().size());
        // The two partitions feed Quantiles(42d) and Quantiles(99d); max() of a one-element
        // list is that element, so the rounded score must be 42 or 99 depending on which
        // partition the scheduler scheduled last in this cycle.
        long gaugeAfter = MetricRepo.GAUGE_LAKE_COMPACTION_SCORE_AT_TRIGGER.getValueLeader();
        Assertions.assertTrue(gaugeAfter == 42L || gaugeAfter == 99L,
                "Gauge should hold the rounded score of the most recent trigger; actual=" + gaugeAfter);
    }

    /**
     * Verify the two running gauges report DISTINCT quantities through CompactionMgr:
     * - GAUGE_LAKE_COMPACTION_RUNNING (`lake_compaction_running`, #71201) = job count
     *   (one per partition) via getRunningCompactionCount().
     * - GAUGE_LAKE_COMPACTION_RUNNING_TASKS (`lake_compaction_running_tasks`) = total running
     *   tablet-level tasks via getRunningCompactionTaskCount() (sum of
     *   CompactionJob.getNumTabletCompactionTasks() over running jobs).
     * Seed 3 jobs, each carrying one not-done task of 2 tablets, so the gauges read 3 and 6.
     */
    @Test
    public void testRunningCompactionGaugesReadFromCompactionMgr() {
        CompactionMgr compactionManager = new CompactionMgr();
        CompactionScheduler scheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");
        compactionManager.setCompactionScheduler(scheduler);

        // Pre-seed three running compactions, each with one not-done task covering 2 tablets, so
        // the job gauge reads 3 and the tablet-task gauge reads 6 (distinct values). CompactionTask
        // is mocked because its test-only constructor leaves request == null, which would NPE
        // inside getNumTabletCompactionTasks() -> tabletCount().
        new MockUp<CompactionScheduler>() {
            @Mock
            public ConcurrentHashMap<PartitionIdentifier, CompactionJob> getRunningCompactions() {
                ConcurrentHashMap<PartitionIdentifier, CompactionJob> r = new ConcurrentHashMap<>();
                Database db = new Database();
                Table table = new LakeTable();
                for (int i = 0; i < 3; i++) {
                    PartitionIdentifier id = new PartitionIdentifier(1, 2, 100 + i);
                    PhysicalPartition partition = new PhysicalPartition(100 + i, 100 + i, new MaterializedIndex());
                    CompactionJob job = new CompactionJob(db, table, partition, 100 + i, false, null, "", null);
                    // Use a real anonymous CompactionTask instead of Mockito.mock: the FOR-TEST
                    // 1-arg ctor leaves responseFuture null, so isDone() is already false; only
                    // tabletCount() must be overridden (its request is null and would NPE). This
                    // keeps the class on JMockit alone and avoids a JMockit+Mockito instrumentation
                    // clash that can error this test and drop the whole class's coverage.
                    CompactionTask task = new CompactionTask(100 + i) {
                        @Override
                        public int tabletCount() {
                            return 2;
                        }
                    };
                    job.setTasks(Lists.newArrayList(task));
                    r.put(id, job);
                }
                return r;
            }
        };

        final CompactionMgr finalMgr = compactionManager;
        new MockUp<GlobalStateMgr>() {
            @Mock
            public CompactionMgr getCompactionMgr() {
                return finalMgr;
            }
        };

        Assertions.assertEquals(3L, (long) MetricRepo.GAUGE_LAKE_COMPACTION_RUNNING.getValueLeader());
        Assertions.assertEquals(6L, (long) MetricRepo.GAUGE_LAKE_COMPACTION_RUNNING_TASKS.getValueLeader());
    }

    @Test
    public void testCancelPreviousCompactions() {
        CompactionMgr compactionManager = new CompactionMgr();
        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");

        long dbId = 100L;
        long tableId = 200L;
        long otherTableId = 999L;
        long endTransactionId = 2000L;
        // Partitions 1, 2, 5, 7 and 8 are being resharded; 3 and 4 are not.
        Set<Long> includePartitionIds = Sets.newHashSet(1L, 2L, 5L, 7L, 8L);

        // Included partition, uncommitted, <= watermark -> abort the task (the scheduler thread aborts the
        // transaction later).
        CompactionJob prepared = Mockito.mock(CompactionJob.class);
        Mockito.when(prepared.getTxnId()).thenReturn(101L);
        Mockito.when(prepared.transactionHasCommitted()).thenReturn(false);
        compactionScheduler.getRunningCompactions().put(new PartitionIdentifier(dbId, tableId, 1), prepared);

        // Included partition, committed -> keep (drained by the previous-transactions wait).
        CompactionJob committed = Mockito.mock(CompactionJob.class);
        Mockito.when(committed.getTxnId()).thenReturn(102L);
        Mockito.when(committed.transactionHasCommitted()).thenReturn(true);
        compactionScheduler.getRunningCompactions().put(new PartitionIdentifier(dbId, tableId, 2), committed);

        // Included partition, uncommitted, > watermark -> keep (not a previous transaction).
        CompactionJob late = Mockito.mock(CompactionJob.class);
        Mockito.when(late.getTxnId()).thenReturn(3000L);
        compactionScheduler.getRunningCompactions().put(new PartitionIdentifier(dbId, tableId, 5), late);

        // The current reshard's UNSHARE transaction can equal the watermark because the job records
        // peekNextTransactionId() before triggering UNSHARE. It must be allowed to finish and publish.
        // That UNSHARE runs on a partition the split left unsharing.
        PhysicalPartition unsharingPartition = Mockito.mock(PhysicalPartition.class);
        Mockito.when(unsharingPartition.isUnsharing()).thenReturn(true);
        CompactionJob unshareAtWatermark = Mockito.mock(CompactionJob.class);
        Mockito.when(unshareAtWatermark.getTxnId()).thenReturn(endTransactionId);
        Mockito.when(unshareAtWatermark.isUnshare()).thenReturn(true);
        Mockito.when(unshareAtWatermark.getPartition()).thenReturn(unsharingPartition);
        Mockito.when(unshareAtWatermark.transactionHasCommitted()).thenReturn(false);
        compactionScheduler.getRunningCompactions().put(
                new PartitionIdentifier(dbId, tableId, 7), unshareAtWatermark);

        // An UNSHARE that ALTER TABLE COMPACT started on a partition that is not unsharing is not the
        // reshard's own: its rewrite is dropped by the reshard anyway, so it is aborted like any other.
        PhysicalPartition notUnsharingPartition = Mockito.mock(PhysicalPartition.class);
        Mockito.when(notUnsharingPartition.isUnsharing()).thenReturn(false);
        CompactionJob compactUnshare = Mockito.mock(CompactionJob.class);
        Mockito.when(compactUnshare.getTxnId()).thenReturn(106L);
        Mockito.when(compactUnshare.isUnshare()).thenReturn(true);
        Mockito.when(compactUnshare.getPartition()).thenReturn(notUnsharingPartition);
        Mockito.when(compactUnshare.transactionHasCommitted()).thenReturn(false);
        compactionScheduler.getRunningCompactions().put(new PartitionIdentifier(dbId, tableId, 8), compactUnshare);

        // Not-included partition, uncommitted, <= watermark -> not cancelled, txn id returned.
        CompactionJob otherPartitionPrepared = Mockito.mock(CompactionJob.class);
        Mockito.when(otherPartitionPrepared.getTxnId()).thenReturn(103L);
        compactionScheduler.getRunningCompactions().put(new PartitionIdentifier(dbId, tableId, 3), otherPartitionPrepared);

        // Not-included partition, committed, <= watermark -> not cancelled, txn id returned.
        CompactionJob otherPartitionCommitted = Mockito.mock(CompactionJob.class);
        Mockito.when(otherPartitionCommitted.getTxnId()).thenReturn(104L);
        compactionScheduler.getRunningCompactions().put(new PartitionIdentifier(dbId, tableId, 4), otherPartitionCommitted);

        // Different table -> ignored entirely (neither cancelled nor returned).
        CompactionJob otherTable = Mockito.mock(CompactionJob.class);
        Mockito.when(otherTable.getTxnId()).thenReturn(105L);
        compactionScheduler.getRunningCompactions().put(new PartitionIdentifier(dbId, otherTableId, 6), otherTable);

        Set<Long> ignoredTxnIds = compactionScheduler.cancelPreviousCompactions(endTransactionId, dbId, tableId,
                includePartitionIds, includePartitionIds);

        // Only the uncommitted compactions on included, pre-watermark partitions are aborted, except the
        // reshard's own UNSHARE.
        Mockito.verify(prepared).abort();
        Mockito.verify(compactUnshare).abort();
        Mockito.verify(committed, Mockito.never()).abort();
        Mockito.verify(late, Mockito.never()).abort();
        Mockito.verify(unshareAtWatermark, Mockito.never()).abort();
        Mockito.verify(otherPartitionPrepared, Mockito.never()).abort();
        Mockito.verify(otherPartitionCommitted, Mockito.never()).abort();
        Mockito.verify(otherTable, Mockito.never()).abort();

        // Compactions on not-included partitions (of this table, <= watermark) are returned so the caller
        // can skip waiting for them; the different-table and > watermark ones are not.
        Assertions.assertEquals(Sets.newHashSet(103L, 104L), ignoredTxnIds);
    }

    @Test
    public void testCancelPreviousCompactionsKeepsIncludedPartitionsOutsideAbortSet() {
        CompactionMgr compactionManager = new CompactionMgr();
        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");

        long dbId = 100L;
        long tableId = 200L;
        long endTransactionId = 2000L;
        // Partitions 1 and 2 are being resharded, but only 1 may have its compactions aborted; 3 is not being
        // resharded. The committed and UNSHARE cases of an abortable partition are covered by the test above.
        Set<Long> includePartitionIds = Sets.newHashSet(1L, 2L);
        Set<Long> abortPartitionIds = Sets.newHashSet(1L);

        // Included and abortable, uncommitted, <= watermark -> abort.
        CompactionJob abortable = Mockito.mock(CompactionJob.class);
        Mockito.when(abortable.getTxnId()).thenReturn(101L);
        Mockito.when(abortable.transactionHasCommitted()).thenReturn(false);
        compactionScheduler.getRunningCompactions().put(new PartitionIdentifier(dbId, tableId, 1), abortable);

        // Included but not abortable, uncommitted, <= watermark -> keep and leave it to the previous-transactions
        // wait, so its txn id is not returned.
        CompactionJob kept = Mockito.mock(CompactionJob.class);
        Mockito.when(kept.getTxnId()).thenReturn(102L);
        Mockito.when(kept.transactionHasCommitted()).thenReturn(false);
        compactionScheduler.getRunningCompactions().put(new PartitionIdentifier(dbId, tableId, 2), kept);

        // Not-included partition, uncommitted, <= watermark -> not cancelled, txn id returned.
        CompactionJob otherPartition = Mockito.mock(CompactionJob.class);
        Mockito.when(otherPartition.getTxnId()).thenReturn(106L);
        compactionScheduler.getRunningCompactions().put(new PartitionIdentifier(dbId, tableId, 3), otherPartition);

        Set<Long> ignoredTxnIds = compactionScheduler.cancelPreviousCompactions(endTransactionId, dbId, tableId,
                includePartitionIds, abortPartitionIds);

        Mockito.verify(abortable).abort();
        Mockito.verify(kept, Mockito.never()).abort();
        Mockito.verify(otherPartition, Mockito.never()).abort();

        // Only the not-included partition's compaction is excluded from the wait; the kept ones are waited on.
        Assertions.assertEquals(Sets.newHashSet(106L), ignoredTxnIds);
    }

    @Test
    public void testScheduleNewCompactionAbortsCancelledRunningJob() throws Exception {
        // An empty CompactionMgr so scheduleNewCompaction starts no new compactions and only processes the
        // running one below.
        CompactionMgr compactionManager = new CompactionMgr();

        MockedWarehouseManager mockedWarehouseManager = new MockedWarehouseManager();
        mockedWarehouseManager.initDefaultWarehouse();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return mockedWarehouseManager;
            }
            @Mock
            public boolean isLeader() {
                return true;
            }
            @Mock
            public boolean isReady() {
                return true;
            }
        };

        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");

        Database db = new Database();
        Table table = new LakeTable();
        PhysicalPartition partition = new PhysicalPartition(3, 3, new MaterializedIndex());
        PartitionIdentifier partitionId = new PartitionIdentifier(1, 2, 3);
        CompactionJob job = new CompactionJob(db, table, partition, 100, false, WarehouseManager.DEFAULT_RESOURCE, "wh", null);
        // Mark the job aborted (as tablet-reshard cleaning does via job.abort()) while its task is still
        // NOT_FINISHED, so the scheduler proactively aborts the transaction instead of waiting.
        job.abort();
        new MockUp<CompactionJob>() {
            @Mock
            public CompactionTask.TaskResult getResult() {
                return CompactionTask.TaskResult.NOT_FINISHED;
            }
        };
        compactionScheduler.getRunningCompactions().put(partitionId, job);

        compactionScheduler.runOneCycle();

        // The cancelled but still-running compaction is removed and its transaction aborted on the
        // scheduler thread.
        Assertions.assertFalse(compactionScheduler.getRunningCompactions().containsKey(partitionId));
        new Verifications() {
            {
                globalTransactionMgr.abortTransaction(anyLong, 100L, anyString, (List) any, (List) any, null);
                times = 1;
            }
        };
    }

    /**
     * The reshard pause is only for the shape whose split drags a full UNSHARE rewrite. An ordinary
     * table resharding one tablet must keep compacting: the pause is table-wide, so without this scoping
     * a single tablet's split stops compaction on every partition of a wide table for the life of the
     * job -- collateral for every lake table, not just this feature's.
     */
    @Test
    public void testReshardPauseOnlyAppliesToTheUnshareShape() {
        final boolean[] dragsUnshareRewrite = {false};
        new MockUp<TabletReshardUtils>() {
            @Mock
            public boolean splitRewritesEveryShard(OlapTable table) {
                return dragsUnshareRewrite[0];
            }
        };
        // Reaching tablet collection is what says the pause did NOT fire: it is the first thing past
        // the guard. Asserting on nextCompactionTime instead would prove nothing, because the ordinary
        // path re-arms the partition on its own once it finds no tablets to compact.
        final boolean[] reachedTabletCollection = {false};
        new MockUp<CompactionScheduler>() {
            @Mock
            public Map<Long, List<Long>> collectPartitionTablets(PhysicalPartition partition,
                                                                 ComputeResource computeResource) {
                reachedTabletCollection[0] = true;
                return Map.of();
            }
        };

        OlapTable table = new LakeTable();
        CompactionMgr compactionManager = new CompactionMgr();
        PartitionIdentifier partition = new PartitionIdentifier(1, 2, 3);
        PartitionStatistics statistics = new PartitionStatistics(partition);
        statistics.setCompactionScore(new Quantiles(1.0, 2.0, 3.0));
        PartitionStatisticsSnapshot snapshot = new PartitionStatisticsSnapshot(statistics);
        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");
        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long dbId) {
                return new Database(100, "aaa");
            }
            @Mock
            public Table getTable(Long dbId, Long tableId) {
                return table;
            }
        };
        Map<Long, PhysicalPartition> physicalPartitions = Map.of(
                3L, new PhysicalPartition(3, 3, new MaterializedIndex(1, MaterializedIndex.IndexState.NORMAL)),
                4L, new PhysicalPartition(4, 4, new MaterializedIndex(1, MaterializedIndex.IndexState.NORMAL)));
        new MockUp<OlapTable>() {
            @Mock
            public PhysicalPartition getPhysicalPartition(long physicalPartitionId) {
                return physicalPartitions.get(physicalPartitionId);
            }
        };
        CompactionWarehouseInfo info = new CompactionWarehouseInfo("aaa", WarehouseManager.DEFAULT_RESOURCE, 0, 0);
        table.setState(OlapTable.OlapTableState.TABLET_RESHARD);
        TabletReshardJobMgr manager = new TabletReshardJobMgr();
        Map<Long, TabletReshardJob> jobs = manager.getTabletReshardJobs();
        jobs.put(1L, new SplitTabletJob(1L, 100L, table.getId(),
                Map.of(3L, new ReshardingPhysicalPartition(3L, Map.of()))));
        new Expectations() {{
                globalStateMgr.getTabletReshardJobMgr();
                result = manager;
            }};


        // The deferral is observable as a pushed-out nextCompactionTime, and enableCompactionAfter uses
        // computeIfPresent -- so the partition has to be registered with the manager for either outcome
        // to be visible at all.
        compactionManager.handleLoadingFinished(partition, 1, System.currentTimeMillis(), new Quantiles(1, 2, 3));

        // Ordinary reshard: the pause must not fire, so the scheduler goes on to look for tablets.
        compactionScheduler.startCompaction(snapshot, info);
        Assertions.assertTrue(reachedTabletCollection[0],
                "an ordinary reshard must not pause compaction on unrelated partitions");

        // The UNSHARE-dragging shape does get paused: it stops before tablet collection, drops the
        // request, and pushes the partition out by the failure interval rather than dropping it.
        reachedTabletCollection[0] = false;
        dragsUnshareRewrite[0] = true;
        long beforePause = compactionManager.getStatistics(partition).getNextCompactionTime();
        Assertions.assertNull(compactionScheduler.startCompaction(snapshot, info),
                "a split that drags an UNSHARE rewrite must pause ordinary compaction");
        Assertions.assertFalse(reachedTabletCollection[0], "the pause must stop before tablet collection");
        Assertions.assertTrue(compactionManager.getStatistics(partition).getNextCompactionTime() > beforePause,
                "the pause must re-arm the partition rather than drop it");

        reachedTabletCollection[0] = false;
        PartitionStatistics free = new PartitionStatistics(new PartitionIdentifier(1, 2, 4));
        free.setCompactionScore(new Quantiles(1, 2, 3));
        compactionScheduler.startCompaction(new PartitionStatisticsSnapshot(free), info);
        Assertions.assertTrue(reachedTabletCollection[0],
                "the UNSHARE shape must keep ordinary compaction on a free physical partition");

        // A stale pin does not make an unoccupied target a valid UNSHARE request.
        table.setTableProperty(new TableProperty(new HashMap<>()));
        table.setFileBundling(true);
        physicalPartitions.get(3L).pinQueryableIndex(1L, 1L);
        physicalPartitions.get(4L).pinQueryableIndex(1L, 1L);
        Assertions.assertTrue(table.isFileBundling());
        Assertions.assertTrue(physicalPartitions.get(3L).isUnsharing());
        reachedTabletCollection[0] = false;
        free.setPriority(PartitionStatistics.CompactionPriority.UNSHARE);
        compactionScheduler.startCompaction(new PartitionStatisticsSnapshot(free), info);
        Assertions.assertFalse(reachedTabletCollection[0], "UNSHARE requires an occupied physical target");
        statistics.setPriority(PartitionStatistics.CompactionPriority.UNSHARE);
        compactionScheduler.startCompaction(new PartitionStatisticsSnapshot(statistics), info);
        Assertions.assertTrue(reachedTabletCollection[0], "the occupied partition must retain its valid UNSHARE path");
    }

    /**
     * Drives startCompaction for an UNSHARE request on a table in {@code state} whose partition is not
     * unsharing, and returns whether the scheduler went on to collect tablets (served) rather than
     * dropping the request as stale. A served request keeps its UNSHARE priority, and a dropped one has
     * it reset.
     */
    private boolean startUnshare(OlapTable.OlapTableState state, boolean compactUnshares) {
        new MockUp<TabletReshardUtils>() {
            @Mock
            public boolean compactUnsharesSharedFiles(OlapTable table) {
                return compactUnshares;
            }
        };
        final boolean[] reachedTabletCollection = {false};
        new MockUp<CompactionScheduler>() {
            @Mock
            public Map<Long, List<Long>> collectPartitionTablets(PhysicalPartition partition,
                                                                 ComputeResource computeResource) {
                reachedTabletCollection[0] = true;
                return Map.of();
            }
        };

        OlapTable table = new LakeTable();
        CompactionMgr compactionManager = new CompactionMgr();
        PartitionIdentifier partition = new PartitionIdentifier(1, 2, 3);
        compactionManager.handleLoadingFinished(partition, 1, System.currentTimeMillis(), new Quantiles(1, 2, 3));
        compactionManager.triggerUnshareCompaction(partition);
        PartitionStatisticsSnapshot snapshot = new PartitionStatisticsSnapshot(compactionManager.getStatistics(partition));
        CompactionScheduler compactionScheduler = new CompactionScheduler(compactionManager, null, globalTransactionMgr,
                globalStateMgr, "");
        new MockUp<GlobalStateMgr>() {
            @Mock
            public LocalMetastore getLocalMetastore() {
                return new LocalMetastore(globalStateMgr, null, null);
            }
        };
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long dbId) {
                return new Database(100, "aaa");
            }
            @Mock
            public Table getTable(Long dbId, Long tableId) {
                return table;
            }
        };
        new MockUp<OlapTable>() {
            @Mock
            public PhysicalPartition getPhysicalPartition(long physicalPartitionId) {
                return new PhysicalPartition(123, 123, new MaterializedIndex());
            }
        };
        CompactionWarehouseInfo info = new CompactionWarehouseInfo("aaa", WarehouseManager.DEFAULT_RESOURCE, 0, 0);
        table.setState(state);

        Assertions.assertNull(compactionScheduler.startCompaction(snapshot, info));
        Assertions.assertEquals(reachedTabletCollection[0],
                compactionManager.getStatistics(partition).getPriority() == PartitionStatistics.CompactionPriority.UNSHARE,
                "a served UNSHARE keeps its priority, and dropping the request resets it");
        return reachedTabletCollection[0];
    }

    @Test
    public void testUnshareServedOnNormalRangePrimaryKeyTable() {
        Assertions.assertTrue(startUnshare(OlapTable.OlapTableState.NORMAL, true),
                "UNSHARE for a table whose COMPACT unshares must be served");
    }

    @Test
    public void testUnshareDroppedOnNormalSeparateSortKeyTable() {
        Assertions.assertFalse(startUnshare(OlapTable.OlapTableState.NORMAL, false),
                "a stale UNSHARE on a NORMAL table must be dropped");
    }

    /**
     * ALTER TABLE COMPACT on a table whose COMPACT unshares asks for UNSHARE, and the table stays
     * TABLET_RESHARD for the whole of a reshard, including the split's CLEANING phase. The request
     * runs through the reshard like any compaction rather than being dropped as stale.
     */
    @Test
    public void testUnshareServedOnReshardingRangePrimaryKeyTable() {
        Assertions.assertTrue(startUnshare(OlapTable.OlapTableState.TABLET_RESHARD, true),
                "UNSHARE for a table whose COMPACT unshares must be served while resharding");
    }

    /**
     * ALTER TABLE COMPACT asks for a manual compaction, whether as MANUAL_COMPACT or as the UNSHARE of a table whose
     * COMPACT unshares, so a tablet with nothing to unshare runs the forced base compaction. A split's own UNSHARE is
     * not a manual compaction.
     */
    @Test
    public void testOnlyTheUnshareOfCompactIsManual() {
        Assertions.assertTrue(CompactionScheduler.isManualCompaction(
                PartitionStatistics.CompactionPriority.MANUAL_COMPACT, false));
        Assertions.assertTrue(CompactionScheduler.isManualCompaction(
                PartitionStatistics.CompactionPriority.UNSHARE, false));
        Assertions.assertFalse(CompactionScheduler.isManualCompaction(
                PartitionStatistics.CompactionPriority.UNSHARE, true));
        Assertions.assertFalse(CompactionScheduler.isManualCompaction(
                PartitionStatistics.CompactionPriority.DEFAULT, false));
    }

    /**
     * ALTER TABLE COMPACT runs in every table state an ordinary compaction runs in, such as OPTIMIZE. On a
     * table whose COMPACT unshares it asks for UNSHARE, which must not be dropped there as stale.
     */
    @Test
    public void testUnshareServedOnOptimizingRangePrimaryKeyTable() {
        Assertions.assertTrue(startUnshare(OlapTable.OlapTableState.OPTIMIZE, true),
                "UNSHARE for a table whose COMPACT unshares must be served in any state compaction runs in");
    }
}
