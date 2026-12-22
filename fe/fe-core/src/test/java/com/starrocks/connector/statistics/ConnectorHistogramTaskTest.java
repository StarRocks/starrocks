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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.epack.connector.lakeformation.LakeFormationCatalogs;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.statistics.CachedStatisticStorage;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.statistic.AnalyzeStatus;
import com.starrocks.statistic.ColumnStatsMeta;
import com.starrocks.statistic.ExternalAnalyzeStatus;
import com.starrocks.statistic.ExternalBasicStatsMeta;
import com.starrocks.statistic.ExternalHistogramStatisticsCollectJob;
import com.starrocks.statistic.ExternalHistogramStatsMeta;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.statistic.columns.ColumnUsage;
import com.starrocks.statistic.columns.ExternalColumnUsage;
import com.starrocks.statistic.columns.PredicateColumnsMgr;
import com.starrocks.thrift.TTriggerExternalAnalyzeRequest;
import com.starrocks.thrift.TTriggerExternalAnalyzeResponse;
import com.starrocks.thrift.TTriggerExternalAnalyzeTable;
import com.starrocks.utframe.UtFrameUtils;
import io.trino.hive.$internal.org.apache.commons.lang3.tuple.Triple;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

public class ConnectorHistogramTaskTest {
    private static ConnectContext ctx;
    private static Table table;
    private static String tableUUID;
    private static Triple<String, Database, Table> tableTriple;

    private boolean savedEnable;
    private int savedMaxColumns;
    private double savedNdvRatio;
    private long savedInterval;
    private int savedMaxPending;
    private static boolean realTableSupport;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        ctx = UtFrameUtils.createDefaultCtx();
        ConnectorPlanTestBase.mockHiveCatalog(ctx);
        table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(ctx, "hive0", "partitioned_db", "orders");
        tableUUID = table.getUUID();
        tableTriple = StatisticsUtils.getTableTripleByUUID(ctx, tableUUID);
    }

    @BeforeEach
    public void setUp() {
        savedEnable = Config.enable_connector_query_trigger_histogram;
        savedMaxColumns = Config.connector_query_trigger_histogram_max_columns;
        savedNdvRatio = Config.connector_query_trigger_histogram_max_ndv_ratio;
        savedInterval = Config.connector_query_trigger_histogram_interval;
        savedMaxPending = Config.connector_query_trigger_histogram_max_pending_task_num;
        Config.enable_connector_query_trigger_histogram = true;
        // The fixture is a Hive table, which the feature leaves out (testHiveTableNotSupported); the rest of the
        // logic does not depend on the table type.
        realTableSupport = false;
        new MockUp<ConnectorHistogramTask>() {
            @Mock
            static boolean isSupportedTable(mockit.Invocation inv, Table t) {
                return !realTableSupport || (boolean) inv.proceed(t);
            }
        };
    }

    @Test
    public void testHiveTableNotSupported() {
        realTableSupport = true;
        Assertions.assertFalse(ConnectorHistogramTask.isSupportedTable(table));
        Assertions.assertTrue(ConnectorHistogramTask.dueColumns("hive0", tableTriple.getMiddle(), table,
                List.of("o_orderstatus")).isEmpty());
    }

    @AfterEach
    public void tearDown() {
        Config.enable_connector_query_trigger_histogram = savedEnable;
        Config.connector_query_trigger_histogram_max_columns = savedMaxColumns;
        Config.connector_query_trigger_histogram_max_ndv_ratio = savedNdvRatio;
        Config.connector_query_trigger_histogram_interval = savedInterval;
        Config.connector_query_trigger_histogram_max_pending_task_num = savedMaxPending;
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().getAnalyzeStatusMap().clear();
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().getExternalBasicStatsMetaMap().clear();
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().getExternalHistogramStatsMetaMap().clear();
    }

    private static ConnectorTableColumnStats stats(double ndv, long rows) {
        ColumnStatistic statistic = ColumnStatistic.builder().setDistinctValuesCount(ndv).setNullsFraction(0)
                .setMinValue(0).setMaxValue(100).setAverageRowSize(4).build();
        return new ConnectorTableColumnStats(statistic, rows, LocalDateTime.now().toString());
    }

    private static void putHistogramMeta(String column, LocalDateTime updateTime) {
        ExternalHistogramStatsMeta meta = new ExternalHistogramStatsMeta("hive0", tableTriple.getMiddle().getFullName(),
                "orders", column, StatsConstants.AnalyzeType.HISTOGRAM, updateTime, Maps.newHashMap());
        meta.setTableUUID(tableUUID);
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().replayAddExternalHistogramStatsMeta(meta);
    }

    // Column statistics metadata for the columns, as a FULL collection writes it: their statistics are whole-table.
    private static void putBasicMeta(String... columns) {
        putBasicMeta(Arrays.stream(columns).map(c -> new ColumnStatsMeta(c, StatsConstants.AnalyzeType.FULL,
                LocalDateTime.now())).toArray(ColumnStatsMeta[]::new));
    }

    private static void putBasicMeta(ColumnStatsMeta... columnMetas) {
        ExternalBasicStatsMeta meta = new ExternalBasicStatsMeta("hive0", tableTriple.getMiddle().getFullName(),
                "orders", null, StatsConstants.AnalyzeType.FULL, LocalDateTime.now(), Maps.newHashMap());
        for (ColumnStatsMeta columnMeta : columnMetas) {
            meta.addColumnStatsMeta(columnMeta);
        }
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().replayAddExternalBasicStatsMeta(meta);
    }

    private static void mockLeader(boolean leader) {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean isLeader() {
                return leader;
            }
        };
    }

    @Test
    public void testDueColumns() {
        List<String> candidates = List.of("o_custkey", "o_orderstatus", "o_orderdate", "no_such_column");
        // the partition column and a missing column are never due
        Assertions.assertEquals(Set.of("o_custkey", "o_orderstatus"),
                ConnectorHistogramTask.dueColumns("hive0", tableTriple.getMiddle(), table, candidates));

        // a fresh histogram is not due, an expired one is
        putHistogramMeta("o_custkey", LocalDateTime.now());
        putHistogramMeta("o_orderstatus",
                LocalDateTime.now().minusSeconds(Config.connector_query_trigger_histogram_interval + 60));
        Assertions.assertEquals(Set.of("o_orderstatus"),
                ConnectorHistogramTask.dueColumns("hive0", tableTriple.getMiddle(), table, candidates));

        // a transformed partition column (bucket(16, c), day(c)) still filters rows inside its partitions
        new MockUp<Table>() {
            @Mock
            public Set<String> getIdentityPartitionColumnNames() {
                return Set.of();
            }
        };
        Assertions.assertEquals(Set.of("o_orderstatus", "o_orderdate"),
                ConnectorHistogramTask.dueColumns("hive0", tableTriple.getMiddle(), table, candidates));

        // a Lake Formation catalog: the leader cannot resolve its tables in the background
        new MockUp<LakeFormationCatalogs>() {
            @Mock
            public boolean isLakeFormationCatalog(String catalogName) {
                return true;
            }
        };
        Assertions.assertTrue(
                ConnectorHistogramTask.dueColumns("hive0", tableTriple.getMiddle(), table, candidates).isEmpty());
    }

    @Test
    public void testDueColumnsOff() {
        Config.enable_connector_query_trigger_histogram = false;
        Assertions.assertTrue(ConnectorHistogramTask.dueColumns("hive0", tableTriple.getMiddle(), table,
                List.of("o_custkey", "o_orderstatus")).isEmpty());
    }

    @Test
    public void testEstimate() {
        // no analyze metadata, or none for the column: the rows cannot be sized
        Assertions.assertTrue(ConnectorHistogramTask.estimate(table, "o_orderstatus", stats(3, 1000), null).isUnknown());
        putBasicMeta("o_custkey");
        ExternalBasicStatsMeta meta = GlobalStateMgr.getCurrentState().getAnalyzeMgr()
                .getExternalTableBasicStatsMeta("hive0", tableTriple.getMiddle().getFullName(), "orders");
        Assertions.assertTrue(ConnectorHistogramTask.estimate(table, "o_orderstatus", stats(3, 1000), meta).isUnknown());

        // a SAMPLE of 1 of 100 partitions: 20 values over 100 sampled rows is 20 over 10000 rows of the table
        Config.connector_query_trigger_histogram_max_ndv_ratio = 0.1;
        putBasicMeta(new ColumnStatsMeta("o_orderstatus", StatsConstants.AnalyzeType.SAMPLE, LocalDateTime.now(),
                Sets.newHashSet(1L), 100));
        meta = GlobalStateMgr.getCurrentState().getAnalyzeMgr()
                .getExternalTableBasicStatsMeta("hive0", tableTriple.getMiddle().getFullName(), "orders");
        Assertions.assertFalse(ConnectorHistogramTask.isLowNdv(stats(20, 100)));
        Assertions.assertTrue(ConnectorHistogramTask.isLowNdv(
                ConnectorHistogramTask.estimate(table, "o_orderstatus", stats(20, 100), meta)));
    }

    @Test
    public void testIsLowNdv() {
        Config.connector_query_trigger_histogram_max_ndv_ratio = 0.1;
        Assertions.assertTrue(ConnectorHistogramTask.isLowNdv(stats(10, 1000)));
        Assertions.assertTrue(ConnectorHistogramTask.isLowNdv(stats(100, 1000)));
        Assertions.assertFalse(ConnectorHistogramTask.isLowNdv(stats(101, 1000)));
        Assertions.assertFalse(ConnectorHistogramTask.isLowNdv(stats(10, 0)));
        Assertions.assertFalse(ConnectorHistogramTask.isLowNdv(
                new ConnectorTableColumnStats(ColumnStatistic.unknown(), 1000, null)));
        Assertions.assertFalse(ConnectorHistogramTask.isLowNdv(null));
    }

    @Test
    public void testLeaderQueuesHistogramFromQuery() {
        mockLeader(true);
        putBasicMeta("o_orderstatus", "o_orderkey");
        ConnectorTableTriggerAnalyzeMgr mgr = new ConnectorTableTriggerAnalyzeMgr();
        Map<ConnectorTableColumnKey, Optional<ConnectorTableColumnStats>> columnStats = new HashMap<>();
        columnStats.put(new ConnectorTableColumnKey(tableUUID, "o_orderstatus"), Optional.of(stats(3, 1000)));
        // nearly unique: no histogram
        columnStats.put(new ConnectorTableColumnKey(tableUUID, "o_orderkey"), Optional.of(stats(1000, 1000)));
        // no statistics yet: left to a later query
        columnStats.put(new ConnectorTableColumnKey(tableUUID, "o_custkey"), Optional.empty());
        // statistics rows without their analyze metadata cannot be sized: no histogram
        columnStats.put(new ConnectorTableColumnKey(tableUUID, "o_clerk"), Optional.of(stats(3, 1000)));
        mgr.checkAndUpdateTableStats(columnStats);

        ConnectorHistogramTask task = mgr.getHistogramTaskQueue().getPendingTask(tableUUID);
        Assertions.assertNotNull(task);
        Assertions.assertEquals(Set.of("o_orderstatus"), task.getColumns());

        // off: the column statistics trigger is unchanged and no histogram is queued
        Config.enable_connector_query_trigger_histogram = false;
        mgr = new ConnectorTableTriggerAnalyzeMgr();
        mgr.checkAndUpdateTableStats(columnStats);
        Assertions.assertEquals(0, mgr.getHistogramTaskQueue().getPendingTaskSize());
        Assertions.assertEquals(1, mgr.getConnectorAnalyzeTaskQueue().getPendingTaskSize());
    }

    @Test
    public void testFollowerForwardsHistogramColumns() {
        mockLeader(false);
        putBasicMeta("o_orderstatus");
        AtomicReference<TTriggerExternalAnalyzeRequest> sent = new AtomicReference<>();
        ConnectorTableTriggerAnalyzeMgr mgr = new ConnectorTableTriggerAnalyzeMgr() {
            @Override
            TTriggerExternalAnalyzeResponse sendToLeader(TTriggerExternalAnalyzeRequest request) {
                sent.set(request);
                return new TTriggerExternalAnalyzeResponse();
            }
        };
        mgr.checkAndUpdateTableStats(Map.of(new ConnectorTableColumnKey(tableUUID, "o_orderstatus"),
                Optional.of(stats(3, 1000))));
        Assertions.assertEquals(0, mgr.getHistogramTaskQueue().getPendingTaskSize());
        Assertions.assertEquals(1, mgr.getTriggeredHistogramColumnsSize());
        Assertions.assertEquals(0, mgr.getTriggeredColumnsSize());

        mgr.forwardTriggeredColumnsToLeader();
        Assertions.assertEquals(0, mgr.getTriggeredHistogramColumnsSize());
        TTriggerExternalAnalyzeTable forwarded = sent.get().getTables().get(0);
        Assertions.assertEquals(tableUUID, forwarded.getTable_uuid());
        Assertions.assertFalse(forwarded.isSetColumns());
        Assertions.assertEquals(List.of("o_orderstatus"), forwarded.getHistogram_columns());
    }

    @Test
    public void testLeaderQueuesForwardedHistogramColumns() {
        ConnectorTableTriggerAnalyzeMgr mgr = new ConnectorTableTriggerAnalyzeMgr();
        mgr.addTriggeredColumns(tableUUID, null);
        mgr.addTriggeredHistogramColumns(tableUUID, List.of("o_orderstatus", "o_orderdate"));
        mgr.addTriggeredHistogramColumns("hive0.partitioned_db.no_such_table.1", List.of("c1"));
        mgr.queueTriggeredColumns();

        Assertions.assertEquals(0, mgr.getTriggeredHistogramColumnsSize());
        Assertions.assertEquals(0, mgr.getConnectorAnalyzeTaskQueue().getPendingTaskSize());
        // decided again on the leader: the partition column is dropped, the unknown table skipped
        Assertions.assertEquals(1, mgr.getHistogramTaskQueue().getPendingTaskSize());
        Assertions.assertEquals(Set.of("o_orderstatus"), mgr.getHistogramTaskQueue().getPendingTask(tableUUID).getColumns());
    }

    @Test
    public void testChooseColumns() {
        new MockUp<CachedStatisticStorage>() {
            @Mock
            public List<ConnectorTableColumnStats> getConnectorTableStatisticsSync(Table t, List<String> columns) {
                Map<String, ConnectorTableColumnStats> all = Map.of(
                        "o_orderstatus", stats(3, 1000),
                        "o_orderpriority", stats(5, 1000),
                        "o_shippriority", stats(1, 1000),
                        "o_custkey", stats(900, 1000));
                return columns.stream().map(all::get).toList();
            }
        };
        putBasicMeta("o_orderstatus", "o_orderpriority", "o_shippriority", "o_custkey");
        ConnectorHistogramTask task = new ConnectorHistogramTask(tableTriple, List.of());
        Set<String> due = Set.of("o_orderstatus", "o_orderpriority", "o_shippriority", "o_custkey", "o_clerk");
        Set<String> predicate = Set.of("o_orderstatus", "o_orderpriority", "o_shippriority", "o_custkey");

        Config.connector_query_trigger_histogram_max_columns = 2;
        // o_clerk is not a predicate column, o_custkey is nearly unique; lowest NDV/rows first, at most 2
        Assertions.assertEquals(List.of("o_shippriority", "o_orderstatus"), task.chooseColumns(due, predicate));
        Assertions.assertTrue(task.chooseColumns(due, Set.of("o_clerk")).isEmpty());
    }

    @Test
    public void testPredicateColumnsOnlyFilterAndJoin() {
        new MockUp<PredicateColumnsMgr>() {
            @Mock
            public List<ExternalColumnUsage> queryExternalPredicateColumns(Table t) {
                return List.of(
                        new ExternalColumnUsage("h", "hive0", "partitioned_db", "orders", "o_orderstatus",
                                ColumnUsage.UseCase.PREDICATE),
                        new ExternalColumnUsage("h", "hive0", "partitioned_db", "orders", "o_custkey",
                                ColumnUsage.UseCase.JOIN),
                        new ExternalColumnUsage("h", "hive0", "partitioned_db", "orders", "o_clerk",
                                EnumSet.of(ColumnUsage.UseCase.GROUP_BY, ColumnUsage.UseCase.DISTINCT)));
            }
        };
        ConnectorHistogramTask task = new ConnectorHistogramTask(tableTriple, List.of());
        Assertions.assertEquals(Set.of("o_orderstatus", "o_custkey"), task.predicateColumns());
    }

    @Test
    public void testHistogramProperties() {
        ConnectorHistogramTask task = new ConnectorHistogramTask(tableTriple, List.of());
        Map<String, String> properties = task.histogramProperties(ctx);
        Assertions.assertEquals(String.valueOf(Config.histogram_buckets_size),
                properties.get(StatsConstants.HISTOGRAM_BUCKET_NUM));
        Assertions.assertEquals(String.valueOf(Config.histogram_mcv_size),
                properties.get(StatsConstants.HISTOGRAM_MCV_SIZE));
        Assertions.assertDoesNotThrow(() -> Double.parseDouble(properties.get(StatsConstants.HISTOGRAM_SAMPLE_RATIO)));
        Assertions.assertNotNull(properties.get(StatsConstants.HISTOGRAM_COLLECT_BUCKET_NDV_MODE));
    }

    @Test
    public void testRun() {
        mockLeader(true);
        putBasicMeta("o_orderstatus");
        new MockUp<PredicateColumnsMgr>() {
            @Mock
            public List<ExternalColumnUsage> queryExternalPredicateColumns(Table t) {
                return List.of(new ExternalColumnUsage("h", "hive0", "partitioned_db", "orders", "o_orderstatus",
                        ColumnUsage.UseCase.PREDICATE));
            }
        };
        new MockUp<CachedStatisticStorage>() {
            @Mock
            public List<ConnectorTableColumnStats> getConnectorTableStatisticsSync(Table t, List<String> columns) {
                return columns.stream().map(c -> stats(3, 1000)).toList();
            }
        };
        List<String> collected = Lists.newArrayList();
        new MockUp<ExternalHistogramStatisticsCollectJob>() {
            @Mock
            public void collect(mockit.Invocation inv, ConnectContext context, AnalyzeStatus analyzeStatus) {
                collected.addAll(((ExternalHistogramStatisticsCollectJob) inv.getInvokedInstance()).getColumnNames());
            }
        };

        // another collection of the table is running: stand aside
        ExternalAnalyzeStatus running = new ExternalAnalyzeStatus(1, "hive0", "partitioned_db", "orders", tableUUID,
                List.of("o_custkey"), StatsConstants.AnalyzeType.FULL, StatsConstants.ScheduleType.ONCE,
                Maps.newHashMap(), LocalDateTime.now());
        running.setStatus(StatsConstants.ScheduleStatus.RUNNING);
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().addAnalyzeStatus(running);
        ConnectorHistogramTask task = new ConnectorHistogramTask(tableTriple, List.of("o_orderstatus", "o_clerk"));
        Assertions.assertTrue(task.run().isEmpty());
        Assertions.assertTrue(collected.isEmpty());

        // a RUNNING status replayed from an earlier leader has nobody running it: it does not hold the table back
        running.setStatus(StatsConstants.ScheduleStatus.FINISH);
        ExternalAnalyzeStatus orphan = new ExternalAnalyzeStatus(2, "hive0", "partitioned_db", "orders", tableUUID,
                List.of("o_custkey"), StatsConstants.AnalyzeType.HISTOGRAM, StatsConstants.ScheduleType.ONCE,
                Maps.newHashMap(), LocalDateTime.now().minusDays(1));
        orphan.setStatus(StatsConstants.ScheduleStatus.RUNNING);
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().addAnalyzeStatus(orphan);
        new MockUp<GlobalStateMgr>() {
            @Mock
            public long getDominationStartTimeMs() {
                return System.currentTimeMillis() - 3600_000L;
            }
        };

        // collected, only the predicate column
        task = new ConnectorHistogramTask(tableTriple, List.of("o_orderstatus", "o_clerk"));
        Optional<AnalyzeStatus> result = task.run();
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(StatsConstants.ScheduleStatus.FINISH, result.get().getStatus());
        Assertions.assertEquals(StatsConstants.AnalyzeType.HISTOGRAM, result.get().getType());
        Assertions.assertEquals(List.of("o_orderstatus"), collected);

        // the histogram is fresh: nothing to collect; once it expires it is collected again
        task = new ConnectorHistogramTask(tableTriple, List.of("o_orderstatus"));
        Assertions.assertTrue(task.run().isEmpty());
        Config.connector_query_trigger_histogram_interval = 0;
        Assertions.assertTrue(task.run().isPresent());
        Assertions.assertEquals(2, collected.size());
    }

    @Test
    public void testQueue() {
        ConnectorHistogramTaskQueue queue = new ConnectorHistogramTaskQueue(Runnable::run);
        Assertions.assertFalse(queue.addPendingTask(tableUUID, new ConnectorHistogramTask(tableTriple, List.of())));
        Assertions.assertTrue(queue.addPendingTask(tableUUID,
                new ConnectorHistogramTask(tableTriple, List.of("o_orderstatus"))));
        Assertions.assertTrue(queue.addPendingTask(tableUUID,
                new ConnectorHistogramTask(tableTriple, List.of("o_custkey"))));
        Assertions.assertEquals(1, queue.getPendingTaskSize());
        Assertions.assertEquals(Set.of("o_orderstatus", "o_custkey"), queue.getPendingTask(tableUUID).getColumns());

        // the pending limit counts tables
        Config.connector_query_trigger_histogram_max_pending_task_num = 1;
        Assertions.assertFalse(queue.addPendingTask("other", new ConnectorHistogramTask(tableTriple, List.of("c1"))));

        // a failure backs the table off; a success clears it
        ConnectorHistogramTaskQueue failing = new ConnectorHistogramTaskQueue(Runnable::run);
        failing.recordOutcome(tableUUID, Optional.empty(), new RuntimeException("boom"));
        Assertions.assertFalse(failing.addPendingTask(tableUUID,
                new ConnectorHistogramTask(tableTriple, List.of("o_orderstatus"))));
        failing.recordOutcome(tableUUID, Optional.empty(), null);
        Assertions.assertTrue(failing.addPendingTask(tableUUID,
                new ConnectorHistogramTask(tableTriple, List.of("o_orderstatus"))));

        // a run that found nothing does not hold the table off: another column may be due on the next query
        ConnectorHistogramTaskQueue idle = new ConnectorHistogramTaskQueue(Runnable::run);
        idle.recordOutcome(tableUUID, Optional.empty(), null);
        Assertions.assertTrue(idle.addPendingTask(tableUUID,
                new ConnectorHistogramTask(tableTriple, List.of("o_clerk"))));

    }

    @Test
    public void testScheduleRunsPendingTasks() {
        mockLeader(true);
        new MockUp<ConnectorHistogramTask>() {
            @Mock
            public Optional<AnalyzeStatus> run() {
                return Optional.empty();
            }
        };
        ConnectorHistogramTaskQueue queue = new ConnectorHistogramTaskQueue(Runnable::run);
        queue.addPendingTask(tableUUID, new ConnectorHistogramTask(tableTriple, List.of("o_orderstatus")));
        queue.schedulePendingTask();
        Assertions.assertEquals(0, queue.getPendingTaskSize());
        Assertions.assertEquals(0, queue.getRunningTaskSize());

        // a task queued before its table failed waits out the backoff; other tables still run
        queue.addPendingTask(tableUUID, new ConnectorHistogramTask(tableTriple, List.of("o_orderstatus")));
        queue.addPendingTask("other", new ConnectorHistogramTask(tableTriple, List.of("o_orderstatus")));
        queue.recordOutcome(tableUUID, Optional.empty(), new RuntimeException("boom"));
        queue.schedulePendingTask();
        Assertions.assertEquals(1, queue.getPendingTaskSize());
        Assertions.assertNotNull(queue.getPendingTask(tableUUID));
    }
}
