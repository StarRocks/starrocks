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

package com.starrocks.load.routineload;

import com.google.common.collect.Collections2;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.InternalErrorCode;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Status;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.KafkaUtil;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.lake.CommitRateLimiter;
import com.starrocks.lake.compaction.CompactionMgr;
import com.starrocks.lake.compaction.PartitionIdentifier;
import com.starrocks.lake.compaction.PartitionStatistics;
import com.starrocks.lake.compaction.Quantiles;
import com.starrocks.load.loadv2.LoadJob;
import com.starrocks.load.streamload.AbstractStreamLoadTask;
import com.starrocks.load.streamload.StreamLoadInfo;
import com.starrocks.load.streamload.StreamLoadMgr;
import com.starrocks.load.streamload.StreamLoadTask;
import com.starrocks.metric.MetricRepo;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.StreamLoadScanNode;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.qe.scheduler.dag.JobSpec;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.LoadPlanner;
import com.starrocks.sql.ast.CreateRoutineLoadStmt;
import com.starrocks.system.BackendHbResponse;
import com.starrocks.system.ComputeNode;
import com.starrocks.task.LoadEtlTask;
import com.starrocks.thrift.TKafkaRLTaskProgress;
import com.starrocks.thrift.TKafkaScanRange;
import com.starrocks.thrift.TKafkaScanRangeReport;
import com.starrocks.thrift.TLoadInfo;
import com.starrocks.thrift.TLoadSourceType;
import com.starrocks.thrift.TQueryOptions;
import com.starrocks.thrift.TRLTaskTxnCommitAttachment;
import com.starrocks.thrift.TRoutineLoadTask;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TTabletCommitInfo;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.CommitRateExceededException;
import com.starrocks.transaction.DatabaseTransactionMgr;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.PartitionCommitInfo;
import com.starrocks.transaction.TableCommitInfo;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.transaction.TransactionException;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.transaction.TxnCommitAttachment;
import com.starrocks.transaction.VisibleStateWaiter;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.ref.WeakReference;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.when;

public class CoordinatedRoundExecutorTest {
    private static final String DB = "rl_coordinated_db";

    private static ConnectContext connectContext;

    private final List<RoutineLoadTaskInfo> renewedTasks = new ArrayList<>();
    private final AtomicReference<LoadPlanner> planner = new AtomicReference<>();
    private final List<Map<Integer, Long>> committedConsumerOffsets = new ArrayList<>();
    // the brokers, the properties and the node of each consumer group offset commit
    private final List<String> committedConsumerBrokers = new ArrayList<>();
    private final List<ImmutableMap<String, String>> committedConsumerProperties = new ArrayList<>();
    private final List<Long> committedConsumerNodes = new ArrayList<>();
    private Coordinator coordinator;
    private RoutineLoadMgr routineLoadMgr;
    private int savedMaxConcurrentNum;
    // what the heartbeats of the pseudo backends report about Kafka scan ranges, see setUp
    private volatile boolean heartbeatsReportKafkaScanRanges = true;
    // whether the scheduler's pool runs nothing, as after a demotion
    private volatile boolean schedulerStopped;
    // the tasks that the scheduler's pool, which the test runs in the caller, is running
    private final AtomicInteger runningOnPool = new AtomicInteger();

    @BeforeAll
    public static void beforeClass() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext).withDatabase(DB).useDatabase(DB)
                .withTable("CREATE TABLE t1 (k1 INT, v1 INT) DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                        + "PROPERTIES('replication_num' = '1')")
                // a primary key table with a column that a merge condition compares
                .withTable("CREATE TABLE t_pk (k1 INT, v1 INT, ver INT) PRIMARY KEY(k1) DISTRIBUTED BY HASH(k1) "
                        + "BUCKETS 1 PROPERTIES('replication_num' = '1')")
                // a table whose loads create the partitions they write, with one partition already
                .withTable("CREATE TABLE t_auto (k1 INT, k2 INT, v1 INT) DUPLICATE KEY(k1) PARTITION BY (k1, k2) "
                        + "DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES('replication_num' = '1')");
        starRocksAssert.ddl("ALTER TABLE t_auto ADD PARTITION p1_1 VALUES IN (('1', '1'))");
    }

    @BeforeEach
    public void setUp() throws Exception {
        connectContext.setThreadLocalInfo();
        schedulerStopped = false;
        savedMaxConcurrentNum = Config.max_routine_load_task_concurrent_num;
        for (ComputeNode node : GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackends()) {
            node.setKafkaScanRangeSupported(true);
        }
        // The pseudo backends report no Kafka scan range support in their heartbeats, so a heartbeat during a test would
        // turn the support set above off again.
        heartbeatsReportKafkaScanRanges = true;
        new MockUp<BackendHbResponse>() {
            @Mock
            public boolean isKafkaScanRangeSupported() {
                return heartbeatsReportKafkaScanRanges;
            }
        };
        routineLoadMgr = new RoutineLoadMgr();
        routineLoadMgr.updateBeTaskSlot();

        new MockUp<RoutineLoadTaskScheduler>() {
            @Mock
            public void addTaskInQueue(RoutineLoadTaskInfo routineLoadTaskInfo) {
                renewedTasks.add(routineLoadTaskInfo);
            }

            // the consumer group offsets of a round are committed before the round returns; a stopped scheduler, as
            // after a demotion, runs nothing
            @Mock
            public boolean tryExecute(Runnable task) {
                if (schedulerStopped) {
                    return false;
                }
                runningOnPool.incrementAndGet();
                try {
                    task.run();
                } finally {
                    runningOnPool.decrementAndGet();
                }
                return true;
            }
        };
        new MockUp<KafkaUtil>() {
            @Mock
            public void commitOffsets(String brokerList, String topic, ImmutableMap<String, String> properties,
                                      Map<Integer, Long> offsets, long nodeId, ComputeResource computeResource) {
                committedConsumerOffsets.add(offsets);
                committedConsumerBrokers.add(brokerList);
                committedConsumerProperties.add(properties);
                committedConsumerNodes.add(nodeId);
            }

            // the source holds no message beyond the cached latest offsets of createRunningJob
            @Mock
            public Map<Integer, Long> getLatestOffsets(String brokerList, String topic,
                                                       ImmutableMap<String, String> properties,
                                                       List<Integer> partitions, ComputeResource computeResource) {
                return new HashMap<>(Map.of(0, 10L, 1, 10L, 2, 0L));
            }
        };

        coordinator = Mockito.mock(Coordinator.class);
        when(coordinator.join(anyInt())).thenReturn(true);
        when(coordinator.getExecStatus()).thenReturn(Status.OK);
        when(coordinator.getCommitInfos()).thenReturn(Lists.newArrayList());
        when(coordinator.getFailInfos()).thenReturn(Lists.newArrayList());
        when(coordinator.getTrackingUrl()).thenReturn("");
        Coordinator.Factory factory = Mockito.mock(Coordinator.Factory.class);
        when(factory.createStreamLoadScheduler(any(LoadPlanner.class))).thenAnswer(invocation -> {
            planner.set(invocation.getArgument(0));
            return coordinator;
        });
        new MockUp<RoutineLoadJob>() {
            @Mock
            Coordinator.Factory getCoordinatorFactory() {
                return factory;
            }
        };
    }

    @AfterEach
    public void tearDown() {
        Config.max_routine_load_task_concurrent_num = savedMaxConcurrentNum;
    }

    // A running coordinated job over partitions 0, 1 and 2 from offset 0, whose cached latest offsets say that
    // partitions 0 and 1 have 10 messages and partition 2 none, with its round task.
    private KafkaTaskInfo createRunningJob(String name, String extraProperties) throws Exception {
        return createRunningJob(name, "t1", "", extraProperties);
    }

    // the same into the given table, with the given load clauses such as COLUMNS or PARTITION
    private KafkaTaskInfo createRunningJob(String name, String table, String loadClauses, String extraProperties)
            throws Exception {
        String sql = "CREATE ROUTINE LOAD " + DB + "." + name + " ON " + table + loadClauses
                + " PROPERTIES (\"execution_mode\"=\"coordinated\""
                + extraProperties + ") FROM KAFKA (\"kafka_broker_list\"=\"127.0.0.1:9092\", "
                + "\"kafka_topic\"=\"topic1\", \"kafka_partitions\"=\"0,1,2\", \"kafka_offsets\"=\"0,0,0\")";
        CreateRoutineLoadStmt stmt = (CreateRoutineLoadStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        KafkaRoutineLoadJob job = KafkaRoutineLoadJob.fromCreateStmt(stmt);
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().addCallback(job);
        Deencapsulation.setField(job, "currentKafkaPartitions", Lists.newArrayList(0, 1, 2));
        Deencapsulation.setField(job, "state", RoutineLoadJob.JobState.RUNNING);
        job.setPartitionOffset(0, 10);
        job.setPartitionOffset(1, 10);
        job.setPartitionOffset(2, 0);

        Map<Integer, Long> offsets = new HashMap<>(Map.of(0, 0L, 1, 0L, 2, 0L));
        KafkaTaskInfo task = new KafkaTaskInfo(UUIDUtil.genUUID(), job, job.getLoadIntervalMs(),
                System.currentTimeMillis(), offsets, job.getTaskTimeoutSecond() * 1000);
        List<RoutineLoadTaskInfo> tasks = Deencapsulation.getField(job, "routineLoadTaskInfoList");
        tasks.add(task);
        return task;
    }

    // runs the round of the task the way the scheduler does
    private CoordinatedRoundExecutor runRound(KafkaTaskInfo task) throws Exception {
        CoordinatedRoundExecutor round = new CoordinatedRoundExecutor(task, routineLoadMgr);
        Assertions.assertTrue(round.canRunCoordinated());
        Assertions.assertTrue(round.allocateInstances());
        task.beginTxn();
        Assertions.assertTrue(round.plan());
        task.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        round.execute();
        return round;
    }

    private void report(Map<Integer, Long> consumedOffsets, long loadedRows, long filteredRows) {
        report(consumedOffsets, loadedRows, filteredRows, null);
    }

    // reachedEnd null leaves the field unset
    private void report(Map<Integer, Long> consumedOffsets, long loadedRows, long filteredRows, Boolean reachedEnd) {
        TKafkaScanRangeReport report = new TKafkaScanRangeReport();
        report.setPartition_cmt_offset(consumedOffsets);
        report.setPartition_cmt_offset_timestamp(new HashMap<>());
        report.setReceived_bytes(100);
        report.setReceived_rows(loadedRows + filteredRows);
        if (reachedEnd != null) {
            report.setReached_end(reachedEnd);
        }
        when(coordinator.getKafkaScanRangeReport()).thenReturn(report);
        when(coordinator.getLoadCounters()).thenReturn(Map.of(
                LoadEtlTask.DPP_NORMAL_ALL, String.valueOf(loadedRows),
                LoadEtlTask.DPP_ABNORMAL_ALL, String.valueOf(filteredRows),
                LoadJob.UNSELECTED_ROWS, "0",
                LoadJob.LOADED_BYTES, "0"));
    }

    private TransactionState txnState(KafkaTaskInfo task) {
        return GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getTransactionState(task.getJob().getDbId(), task.getTxnId());
    }

    private int usedSlots() {
        return routineLoadMgr.getNodeTasksNum().values().stream().mapToInt(Integer::intValue).sum();
    }

    @Test
    public void testTheRoundPlansOneKafkaScanRangePerInstance() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_plan", "");
        Deencapsulation.setField(task.getJob(), "coordinatedInitialParallelism", 2);
        // partition 2 has no new data, so it is not in the round
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);
        runRound(task);

        StreamLoadScanNode scanNode = (StreamLoadScanNode) planner.get().getScanNodes().get(0);
        List<TScanRangeLocations> locations = scanNode.getScanRangeLocations(0);
        Assertions.assertEquals(2, locations.size());
        Set<Integer> partitions = new HashSet<>();
        Set<String> loadIds = new HashSet<>();
        for (TScanRangeLocations location : locations) {
            TKafkaScanRange range = location.getScan_range().getBroker_scan_range().getKafka_scan_range();
            Assertions.assertEquals(1, range.getPartition_begin_offset().size());
            partitions.addAll(range.getPartition_begin_offset().keySet());
            Assertions.assertEquals("topic1", range.getTopic());
            Assertions.assertTrue(range.getMax_consume_ms() > 0);
            // the default load interval of a coordinated job is 1s
            Assertions.assertEquals(CoordinatedRoundExecutor.MAX_IDLE_END_MS, range.getIdle_end_ms());
            Assertions.assertFalse(location.getScan_range().getBroker_scan_range().isSetChannel_id());
            loadIds.add(location.getScan_range().getBroker_scan_range().getRanges().get(0).getLoad_id().toString());
            Assertions.assertEquals(1, location.getLocations().size());
        }
        Assertions.assertEquals(Set.of(0, 1), partitions);
        // every range reads its own pipe
        Assertions.assertEquals(2, loadIds.size());
        Assertions.assertEquals(List.of(locations.get(0).getLocations().get(0).getBackend_id(),
                locations.get(1).getLocations().get(0).getBackend_id()), task.getInstanceNodeIds());
    }

    // A round after one that stopped with data left plans every partition, also one that the cached latest offsets show
    // without new data: under a continuous stream it would otherwise wait a whole round more.
    @Test
    public void testARoundWhileBehindPlansEveryPartition() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_behind_plan", "");
        task.setBehindSource(true);
        report(new HashMap<>(Map.of(0, 9L, 1, 4L, 2, -1L)), 0, 0);
        runRound(task);

        StreamLoadScanNode scanNode = (StreamLoadScanNode) planner.get().getScanNodes().get(0);
        Set<Integer> partitions = new HashSet<>();
        for (TScanRangeLocations location : scanNode.getScanRangeLocations(0)) {
            partitions.addAll(location.getScan_range().getBroker_scan_range().getKafka_scan_range()
                    .getPartition_begin_offset().keySet());
        }
        Assertions.assertEquals(Set.of(0, 1, 2), partitions);
    }

    // While the rounds keep committing with data left, every second round doubles the instances, up to one per
    // partition, and the max_concurrency the job sets counts even beyond the per-job limit
    // max_routine_load_task_concurrent_num.
    @Test
    public void testTheInstancesDoubleWhileTheJobStaysBehind() throws Exception {
        Config.max_routine_load_task_concurrent_num = 1;
        KafkaTaskInfo task = createRunningJob("job_grow", ", \"max_concurrency\"=\"8\"");
        Deencapsulation.setField(task.getJob(), "coordinatedInitialParallelism", 1);
        task.setBehindSource(true);
        // three partitions, so at most three instances
        Assertions.assertEquals(List.of(1, 1, 2, 2, 3), allocateRounds(task, false, 5));
        Assertions.assertEquals(0, usedSlots());
    }

    // A job that stays caught up keeps its instances: only rounds that commit with data left make it grow.
    @Test
    public void testTheInstancesStayWhileTheJobIsCaughtUp() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_no_grow", ", \"max_concurrency\"=\"8\"");
        Deencapsulation.setField(task.getJob(), "coordinatedInitialParallelism", 1);
        Assertions.assertEquals(List.of(1, 1, 1, 1, 1), allocateRounds(task, true, 5));
    }

    // A round that finds no free slot is scheduled again; the tries do not count as more rounds behind.
    @Test
    public void testARoundTriedAgainForASlotCountsOnce() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_slot_retry", ", \"max_concurrency\"=\"8\"");
        Deencapsulation.setField(task.getJob(), "coordinatedInitialParallelism", 1);
        task.setBehindSource(true);
        task.getJob().getCoordinatedRoundState().onRoundCommitted(1, false);

        Map<Long, Integer> nodeTasks = routineLoadMgr.getNodeTasksNum();
        Map<Long, Integer> freeNodeTasks = new HashMap<>(nodeTasks);
        for (long nodeId : new ArrayList<>(nodeTasks.keySet())) {
            nodeTasks.put(nodeId, Config.max_routine_load_task_num_per_be);
        }
        for (int i = 0; i < 3; i++) {
            Assertions.assertFalse(new CoordinatedRoundExecutor(task, routineLoadMgr).allocateInstances());
        }
        nodeTasks.putAll(freeNodeTasks);
        CoordinatedRoundExecutor round = new CoordinatedRoundExecutor(task, routineLoadMgr);
        Assertions.assertTrue(round.allocateInstances());
        Assertions.assertEquals(1, round.getInstanceNum());
        round.releaseInstances();
    }

    // allocates the instances of rounds one after another, which all commit caught up or all with data left
    private List<Integer> allocateRounds(KafkaTaskInfo task, boolean caughtUp, int rounds) {
        CoordinatedRoundState state = task.getJob().getCoordinatedRoundState();
        List<Integer> instanceNums = new ArrayList<>();
        for (int i = 0; i < rounds; i++) {
            CoordinatedRoundExecutor round = new CoordinatedRoundExecutor(task, routineLoadMgr);
            Assertions.assertTrue(round.allocateInstances());
            instanceNums.add(round.getInstanceNum());
            round.releaseInstances();
            state.onRoundCommitted(i, caughtUp);
            state.onTxnVisible(i);
        }
        return instanceNums;
    }

    // With a load interval under a second, the scan ranges stop that long after their partitions all reached the end.
    @Test
    public void testTheScanRangesStopTheLoadIntervalAfterReachingTheEnd() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_idle_end", ", \"load_interval\"=\"200ms\"");
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);
        runRound(task);

        StreamLoadScanNode scanNode = (StreamLoadScanNode) planner.get().getScanNodes().get(0);
        for (TScanRangeLocations location : scanNode.getScanRangeLocations(0)) {
            Assertions.assertEquals(200,
                    location.getScan_range().getBroker_scan_range().getKafka_scan_range().getIdle_end_ms());
        }
    }

    @Test
    public void testACommittedRoundAdvancesTheProgressAndCreatesTheNextRound() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_commit", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        // an empty load that moved the offsets still commits
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);
        runRound(task);

        Assertions.assertEquals(TransactionStatus.COMMITTED, txnState(task).getTransactionStatus());
        KafkaProgress progress = (KafkaProgress) job.getProgress();
        Assertions.assertEquals(10L, progress.getOffsetByPartition(0));
        Assertions.assertEquals(5L, progress.getOffsetByPartition(1));
        Assertions.assertEquals(0L, progress.getOffsetByPartition(2));
        Assertions.assertEquals(0, usedSlots());
        Assertions.assertEquals(0, job.getCoordinatedRoundState().getConsecutiveFailures());

        // partition 1 is still behind, so the next round starts at once
        Assertions.assertEquals(1, renewedTasks.size());
        Assertions.assertTrue(renewedTasks.get(0).getTimeToExecuteMs() <= System.currentTimeMillis());
        Assertions.assertTrue(renewedTasks.get(0).isCoordinated());
        Assertions.assertEquals(List.of(Map.of(0, 9L, 1, 4L)), committedConsumerOffsets);
    }

    // information_schema.loads lists the rows of a committed round, where its rejected rows are logged and when it started
    // loading, as it does for a task that a BE commits
    @Test
    public void testTheLoadTaskOfACommittedRoundListsWhatTheRoundLoaded() throws Exception {
        // the filtered rows neither fail the round nor pause the job
        KafkaTaskInfo task = createRunningJob("job_load_task_committed",
                ", \"max_filter_ratio\"=\"1\", \"max_error_number\"=\"10\"");
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);
        // every row is filtered or unselected, so the round commits without tablets
        when(coordinator.getLoadCounters()).thenReturn(Map.of(
                LoadEtlTask.DPP_NORMAL_ALL, "0",
                LoadEtlTask.DPP_ABNORMAL_ALL, "3",
                LoadJob.UNSELECTED_ROWS, "2",
                LoadJob.LOADED_BYTES, "0"));
        String trackingUrl = "http://127.0.0.1:8040/api/_load_error_log?file=committed_round";
        when(coordinator.getTrackingUrl()).thenReturn(trackingUrl);
        runRound(task);

        Assertions.assertEquals(TransactionStatus.COMMITTED, txnState(task).getTransactionStatus());
        TLoadInfo info = loadInfo(task);
        Assertions.assertEquals(0, info.getNum_sink_rows());
        Assertions.assertEquals(3, info.getNum_filtered_rows());
        Assertions.assertEquals(2, info.getNum_unselected_rows());
        // the bytes the round's instances received from Kafka, as for a task whose BE reports them (#70869)
        Assertions.assertEquals(100, info.getNum_scan_bytes());
        Assertions.assertEquals(trackingUrl, info.getUrl());
        Assertions.assertTrue(info.getLoad_start_time_ms() > 0);
    }

    // The load task of a round has its start time by the time StreamLoadMgr gets it, as that of a classic task has: from
    // then on a query lists it, and a timeout abort of its txn may finish it.
    @Test
    public void testTheLoadTaskOfARoundHasItsStartTimeWhenItIsRegistered() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_load_task_registered", "");
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);
        List<Long> startTimesWhenRegistered = new ArrayList<>();
        new MockUp<StreamLoadMgr>() {
            @Mock
            public void addLoadTask(Invocation invocation, AbstractStreamLoadTask loadTask) {
                startTimesWhenRegistered.add(((StreamLoadTask) loadTask).getLoadStartTimeMs());
                invocation.proceed(loadTask);
            }
        };
        runRound(task);

        Assertions.assertEquals(1, startTimesWhenRegistered.size());
        Assertions.assertTrue(startTimesWhenRegistered.get(0) > 0);
        Assertions.assertEquals(startTimesWhenRegistered.get(0).longValue(), loadInfo(task).getLoad_start_time_ms());
    }

    // the load task of a round in information_schema.loads
    private static TLoadInfo loadInfo(KafkaTaskInfo task) {
        StreamLoadTask loadTask = (StreamLoadTask) GlobalStateMgr.getCurrentState().getStreamLoadMgr()
                .getTaskByLabel(task.getLabel());
        Assertions.assertNotNull(loadTask);
        return loadTask.toThrift().get(0);
    }

    // The round consumed every partition up to the latest offsets cached when it was scheduled, but stopped at its
    // consume time limit with data that arrived meanwhile: the next round starts at once rather than after the load
    // interval, also when the source shows no new message at the instant it is scheduled, as between two batches of
    // a continuous stream.
    @Test
    public void testARoundThatStoppedWithDataLeftStartsTheNextAtOnce() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_data_left", "");
        // an empty load that moved the offsets commits without tablet commit infos
        report(new HashMap<>(Map.of(0, 9L, 1, 9L)), 0, 0, false);
        runRound(task);

        Assertions.assertEquals(TransactionStatus.COMMITTED, txnState(task).getTransactionStatus());
        Assertions.assertFalse(task.isRoundReachedEnd());
        Assertions.assertEquals(1, renewedTasks.size());
        RoutineLoadTaskInfo next = renewedTasks.get(0);
        Assertions.assertTrue(next.getTimeToExecuteMs() <= System.currentTimeMillis());
        Assertions.assertTrue(next.isBehindSource());
        Assertions.assertFalse(next.readyToExecute());
        Assertions.assertTrue(next.readyToSchedule());
    }

    // A round that caught up waits for the load interval before the next one checks for new data.
    @Test
    public void testACaughtUpRoundWaitsForTheLoadInterval() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_caught_up", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        long before = System.currentTimeMillis();
        report(new HashMap<>(Map.of(0, 9L, 1, 9L)), 0, 0, true);
        runRound(task);

        Assertions.assertEquals(TransactionStatus.COMMITTED, txnState(task).getTransactionStatus());
        Assertions.assertTrue(task.isRoundReachedEnd());
        Assertions.assertEquals(1, renewedTasks.size());
        RoutineLoadTaskInfo next = renewedTasks.get(0);
        Assertions.assertTrue(next.getTimeToExecuteMs() >= before + job.getLoadIntervalMs());
        // it then runs only once the source shows new data
        Assertions.assertFalse(next.isBehindSource());
        Assertions.assertFalse(next.readyToSchedule());
    }

    @Test
    public void testARoundThatConsumedNothingIsNoFailure() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_no_data", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        report(new HashMap<>(Map.of(0, -1L, 1, -1L)), 0, 0);
        runRound(task);

        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        Assertions.assertEquals(CoordinatedRoundExecutor.NO_DATA_CONSUMED, txnState(task).getReason());
        Assertions.assertEquals(0, job.getCoordinatedRoundState().getConsecutiveFailures());
        Assertions.assertEquals(RoutineLoadJob.JobState.RUNNING, job.getState());
        Assertions.assertEquals(1, renewedTasks.size());
        Assertions.assertEquals(0, usedSlots());
    }

    @Test
    public void testAFailedRoundIsRetriedAfterABackoff() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_failure", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 5, 0);
        when(coordinator.getExecStatus()).thenReturn(new Status(TStatusCode.INTERNAL_ERROR, "node 10001 is down"));
        long beforeMs = System.currentTimeMillis();
        runRound(task);

        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        Assertions.assertFalse(task.isRoundTimedOut());
        Assertions.assertEquals(1, job.getCoordinatedRoundState().getConsecutiveFailures());
        Assertions.assertEquals(RoutineLoadJob.JobState.RUNNING, job.getState());
        Assertions.assertEquals(1, renewedTasks.size());
        Assertions.assertTrue(renewedTasks.get(0).getTimeToExecuteMs() >= beforeMs + 1000);
        // the offsets stay where they were
        Assertions.assertEquals(0L, ((KafkaProgress) job.getProgress()).getOffsetByPartition(0));
    }

    // A round that ran out of time, as while the object storage is slow, is followed by rounds that consume half as
    // long until a round commits; such a round is no short round of a caught-up job.
    @Test
    public void testARoundThatRanOutOfTimeIsFollowedByAShorterOne() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_ran_out_of_time", ", \"max_consume_duration\"=\"4s\"");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        CoordinatedRoundState state = job.getCoordinatedRoundState();
        when(coordinator.join(anyInt())).thenReturn(false);
        runRound(task);

        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        Assertions.assertTrue(task.isRoundTimedOut());
        Assertions.assertEquals(4000, task.getRoundConsumeMs());
        Assertions.assertEquals(1, state.getConsecutiveFailures());
        Assertions.assertEquals(1, renewedTasks.size());

        // the round after it consumes 2s of its window of 4s
        when(coordinator.join(anyInt())).thenReturn(true);
        report(new HashMap<>(Map.of(0, 9L, 1, 9L)), 0, 0, true);
        KafkaTaskInfo next = (KafkaTaskInfo) renewedTasks.get(0);
        runRound(next);
        Assertions.assertEquals(2000, next.getRoundConsumeMs());
        Assertions.assertFalse(next.isRoundDrainSized());
        Assertions.assertFalse(next.isRoundTimedOut());
        // it committed: no backoff, and the round after it may consume its whole window again
        Assertions.assertEquals(0, state.getConsecutiveFailures());
        Assertions.assertEquals(4000, state.consumeMsAfterTimeouts(4000, 4000));
    }

    // A round fails for running out of time also when a call between the nodes timed out: the load sink's brpc call to
    // a node that writes slowly reports "[E1008]Reached timeout=2500ms" as an internal error.
    @Test
    public void testACallThatTimedOutBetweenTheNodesIsARoundThatRanOutOfTime() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_rpc_timed_out", ", \"max_consume_duration\"=\"4s\"");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 5, 0);
        when(coordinator.getExecStatus()).thenReturn(
                new Status(TStatusCode.INTERNAL_ERROR, "[E1008]Reached timeout=2500ms @172.26.95.235:8060"));
        runRound(task);

        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        Assertions.assertTrue(task.isRoundTimedOut());
        Assertions.assertEquals(2000, job.getCoordinatedRoundState().consumeMsAfterTimeouts(4000, 4000));

        Assertions.assertTrue(CoordinatedRoundExecutor.isTimeoutError(new Status(TStatusCode.TIMEOUT, "")));
        Assertions.assertTrue(CoordinatedRoundExecutor.isTimeoutError(
                new Status(TStatusCode.INTERNAL_ERROR, "Query reached its timeout of 5 seconds")));
        Assertions.assertTrue(CoordinatedRoundExecutor.isTimeoutError(
                new Status(TStatusCode.INTERNAL_ERROR, "wait for the flush timed out")));
        Assertions.assertFalse(CoordinatedRoundExecutor.isTimeoutError(
                new Status(TStatusCode.INTERNAL_ERROR, "node 10001 is down")));
    }

    // While the failed rounds all ran out of time, by their own deadline or by that of their transaction, the job
    // retries within a window, so that it loads again soon after a slow spell ends; a failure of another kind backs off
    // up to routine_load_max_backoff_interval_second.
    @Test
    public void testRoundsThatRanOutOfTimeBackOffAtMostAWindow() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_out_of_time_backoff", ", \"max_consume_duration\"=\"3s\"");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        CoordinatedRoundState state = job.getCoordinatedRoundState();
        for (int i = 0; i < 7; i++) {
            state.onRoundFailed(true, 3000);
        }
        task.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        task.beginTxn();
        long beforeMs = System.currentTimeMillis();
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(job.getDbId(), task.getTxnId(),
                DatabaseTransactionMgr.TXN_TIMEOUT_BY_MANAGER);

        Assertions.assertEquals(8, state.getConsecutiveFailures());
        Assertions.assertEquals(1, renewedTasks.size());
        long delayMs = renewedTasks.get(0).getTimeToExecuteMs() - beforeMs;
        Assertions.assertTrue(delayMs >= 3000 && delayMs < 4000, String.valueOf(delayMs));
        state.onRoundFailed(false, 3000);
        Assertions.assertEquals(Config.routine_load_max_backoff_interval_second * 1000,
                state.getEffectiveIntervalMs(job.getLoadIntervalMs(), job.getMaxConsumeDurationMs()));
    }

    @Test
    public void testAnOffsetOutOfRangePausesTheJob() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_offset", "");
        report(new HashMap<>(), 0, 0);
        when(coordinator.getExecStatus()).thenReturn(new Status(TStatusCode.INTERNAL_ERROR,
                "Offset out of range, partition 0, offset 0"));
        runRound(task);
        Assertions.assertEquals(RoutineLoadJob.JobState.PAUSED, task.getJob().getState());
    }

    @Test
    public void testANonRetryableErrorPausesTheJob() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_non_retryable", "");
        report(new HashMap<>(), 0, 0);
        when(coordinator.getExecStatus()).thenReturn(new Status(TStatusCode.INTERNAL_ERROR,
                "primary key size exceed the limit."));
        runRound(task);
        Assertions.assertEquals(RoutineLoadJob.JobState.PAUSED, task.getJob().getState());
    }

    @Test
    public void testTooManyFilteredRowsPauseTheJob() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_filtered", ", \"max_filter_ratio\"=\"0.1\"");
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 5, 5);
        String trackingUrl = "http://127.0.0.1:8040/api/_load_error_log?file=aborted_round";
        when(coordinator.getTrackingUrl()).thenReturn(trackingUrl);
        runRound(task);

        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        Assertions.assertEquals(RoutineLoadJob.JobState.PAUSED, task.getJob().getState());
        // information_schema.loads lists the rows of the aborted round, why it aborted and where its rejected rows are
        TLoadInfo info = loadInfo(task);
        Assertions.assertEquals(5, info.getNum_sink_rows());
        Assertions.assertEquals(5, info.getNum_filtered_rows());
        Assertions.assertEquals(trackingUrl, info.getUrl());
        Assertions.assertEquals(TxnStatusChangeReason.FILTERED_ROWS.toString(), info.getError_msg());
    }

    @Test
    public void testAMissingOffsetReportFailsTheRound() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_missing_report", "");
        // partition 1 reports nothing
        report(new HashMap<>(Map.of(0, 9L)), 0, 0);
        runRound(task);

        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        Assertions.assertTrue(txnState(task).getReason().contains("partition 1"), txnState(task).getReason());
        Assertions.assertEquals(1, ((KafkaRoutineLoadJob) task.getJob()).getCoordinatedRoundState()
                .getConsecutiveFailures());
    }

    @Test
    public void testARoundRunsClassicWhenANodeCannotConsumeKafkaScanRanges() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_capability", "");
        // nodes that do not report the support, which no heartbeat changes during the test
        new MockUp<ComputeNode>() {
            @Mock
            public boolean isKafkaScanRangeSupported() {
                return false;
            }
        };
        Assertions.assertFalse(new CoordinatedRoundExecutor(task, routineLoadMgr).canRunCoordinated());
    }

    @Test
    public void testNoFreeSlotDelaysTheRound() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_no_slot", "");
        Map<Long, Integer> nodeTasks = routineLoadMgr.getNodeTasksNum();
        for (long nodeId : new ArrayList<>(nodeTasks.keySet())) {
            nodeTasks.put(nodeId, Config.max_routine_load_task_num_per_be);
        }
        Assertions.assertFalse(new CoordinatedRoundExecutor(task, routineLoadMgr).allocateInstances());
    }

    // Under the ingestion slowdown a round consumes short enough to commit within its timeout, and never less than a
    // second unless the job's own consume time is shorter.
    @Test
    public void testARoundConsumesLessUnderTheIngestionSlowdown() {
        Assertions.assertEquals(15000, CoordinatedRoundExecutor.roundConsumeMs(15000, 60000, 0));
        // half of the 60s timeout over 1 + 5
        Assertions.assertEquals(5000, CoordinatedRoundExecutor.roundConsumeMs(15000, 60000, 5));
        Assertions.assertEquals(1875, CoordinatedRoundExecutor.roundConsumeMs(15000, 60000, 15));
        Assertions.assertEquals(15000, CoordinatedRoundExecutor.roundConsumeMs(15000, 60000, 0.5));
        Assertions.assertEquals(CoordinatedRoundExecutor.MIN_SLOWDOWN_CONSUME_MS,
                CoordinatedRoundExecutor.roundConsumeMs(15000, 60000, 100));
        Assertions.assertEquals(500, CoordinatedRoundExecutor.roundConsumeMs(500, 60000, 100));
    }

    // A round that ran to its consume time limit caught up when what is left would take its own rate a moment.
    @Test
    public void testWhetherARoundCaughtUp() {
        // 15M rows in 15s, 1.5M left: 1.5s at that rate
        Assertions.assertTrue(CoordinatedRoundExecutor.isCaughtUp(15_000_000, 1_500_000, 15000));
        // a job 10% short of its input leaves more every round: 2.85M left of 13.5M takes 3.2s, over a fifth of 15s
        Assertions.assertFalse(CoordinatedRoundExecutor.isCaughtUp(13_500_000, 2_850_000, 15000));
        Assertions.assertTrue(CoordinatedRoundExecutor.isCaughtUp(100, 0, 15000));
        Assertions.assertFalse(CoordinatedRoundExecutor.isCaughtUp(0, 1, 15000));
        // short rounds have a slack of CAUGHT_UP_SLACK_MS
        Assertions.assertTrue(CoordinatedRoundExecutor.isCaughtUp(1000, 1500, 1000));
        Assertions.assertFalse(CoordinatedRoundExecutor.isCaughtUp(1000, 2500, 1000));
    }

    // A round that stopped at its consume time limit while the source holds little more than it consumed counts as
    // caught up, so the instances do not grow; it still starts the next round at once.
    @Test
    public void testARoundThatStoppedOnTimeButCaughtUpDoesNotGrow() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_on_time", "");
        report(new HashMap<>(Map.of(0, 9L, 1, 9L)), 0, 0, false);
        runRound(task);

        Assertions.assertEquals(Boolean.TRUE, task.getCaughtUpAfterRound());
        Assertions.assertEquals(1, renewedTasks.size());
        Assertions.assertTrue(renewedTasks.get(0).isBehindSource());
    }

    // A round that leaves the source far ahead counts as behind.
    @Test
    public void testARoundThatLeftABacklogIsBehind() throws Exception {
        new MockUp<KafkaUtil>() {
            @Mock
            public Map<Integer, Long> getLatestOffsets(String brokerList, String topic,
                                                       ImmutableMap<String, String> properties,
                                                       List<Integer> partitions, ComputeResource computeResource) {
                return new HashMap<>(Map.of(0, 10_000_000L, 1, 10_000_000L, 2, 0L));
            }
        };
        KafkaTaskInfo task = createRunningJob("job_backlog", "");
        report(new HashMap<>(Map.of(0, 9L, 1, 9L)), 0, 0, false);
        runRound(task);

        Assertions.assertEquals(Boolean.FALSE, task.getCaughtUpAfterRound());
        Assertions.assertTrue(task.isFarBehindAfterRound());
        Assertions.assertTrue(task.getRoundRowsPerSecond() > 0);
        // the cached latest offsets are refreshed
        Assertions.assertEquals(10_000_000L, ((KafkaRoutineLoadJob) task.getJob()).getPartitionOffset(0));
    }

    // A caught-up job runs short rounds that consume about as long as a window's data takes, and starts each a window
    // after the one before it started, so that it commits as often as with whole windows.
    @Test
    public void testACaughtUpJobRunsShortRoundsAWindowApart() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_short_rounds", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        job.getCoordinatedRoundState().onRoundPace(true, 4000, 0, System.currentTimeMillis() - 15000);
        report(new HashMap<>(Map.of(0, 9L, 1, 9L)), 0, 0, false);
        long beforeMs = System.currentTimeMillis();
        runRound(task);

        long windowMs = job.getMaxConsumeDurationMs();
        Assertions.assertTrue(task.getRoundConsumeMs() < windowMs, String.valueOf(task.getRoundConsumeMs()));
        StreamLoadScanNode scanNode = (StreamLoadScanNode) planner.get().getScanNodes().get(0);
        for (TScanRangeLocations location : scanNode.getScanRangeLocations(0)) {
            Assertions.assertEquals(task.getRoundConsumeMs(),
                    location.getScan_range().getBroker_scan_range().getKafka_scan_range().getMax_consume_ms());
        }
        Assertions.assertEquals(Boolean.TRUE, task.getCaughtUpAfterRound());
        Assertions.assertEquals(1, renewedTasks.size());
        RoutineLoadTaskInfo next = renewedTasks.get(0);
        Assertions.assertTrue(next.getTimeToExecuteMs() >= beforeMs + windowMs - 1000, String.valueOf(
                next.getTimeToExecuteMs() - beforeMs));
        Assertions.assertTrue(next.isBehindSource());
    }

    // A source that sends most of its messages to one partition: a caught-up round lasts as long as the instance of
    // that partition takes to consume its share of a window's data, by the rows the partitions held in the last round,
    // which each round records.
    @Test
    public void testACaughtUpRoundLastsAsLongAsItsBusiestInstanceTakes() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_skewed", "");
        Deencapsulation.setField(task.getJob(), "coordinatedInitialParallelism", 2);
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        CoordinatedRoundState state = job.getCoordinatedRoundState();
        // the last round read 900 rows from partition 0 and 100 from partition 1, at 50000 rows a second
        state.onRoundPartitionRows(new HashMap<>(Map.of(0, 900L, 1, 100L)));
        state.onRoundPace(true, 50000, 0, System.currentTimeMillis() - 15000);
        long windowMs = job.getMaxConsumeDurationMs();
        long byPartitions = state.drainConsumeMs(windowMs, 1, 3);
        report(new HashMap<>(Map.of(0, 9L, 1, 9L)), 20, 0, true);
        runRound(task);

        // the instance of partition 0 consumes 90% of a window's data, not the third its partition is of the job's
        Assertions.assertEquals(drainMs(windowMs, 50000 * (900 / 1000.0)), task.getRoundConsumeMs());
        Assertions.assertTrue(task.getRoundConsumeMs() > byPartitions, task.getRoundConsumeMs() + " " + byPartitions);
        // the round recorded the 10 rows each of its partitions held
        state.onRoundPace(true, 50000, 0, System.currentTimeMillis());
        Assertions.assertEquals(drainMs(windowMs, 50000 * (10 / 20.0)),
                state.drainConsumeMs(windowMs, List.of(Set.of(0), Set.of(1)), 3));
    }

    // how long a caught-up round consumes when its busiest instance consumes rowsPerSecond
    private static long drainMs(long windowMs, double rowsPerSecond) {
        double load = rowsPerSecond / CoordinatedRoundState.DRAIN_ROWS_PER_INSTANCE;
        return Math.min(windowMs, Math.max(CoordinatedRoundState.MIN_DRAIN_CONSUME_MS,
                (long) (windowMs * Math.min(1, load)) + CoordinatedRoundState.DRAIN_MARGIN_MS));
    }

    // A short round is taken as caught up when its data is written, and the round after it is due a window after it
    // started; when the source turns out to hold more, that round is due at once, and consumes a whole window.
    @Test
    public void testAShortRoundThatEndedBehindMakesTheNextRoundDueNow() throws Exception {
        new MockUp<KafkaUtil>() {
            @Mock
            public Map<Integer, Long> getLatestOffsets(String brokerList, String topic,
                                                       ImmutableMap<String, String> properties,
                                                       List<Integer> partitions, ComputeResource computeResource) {
                return new HashMap<>(Map.of(0, 10_000_000L, 1, 10_000_000L, 2, 0L));
            }
        };
        KafkaTaskInfo task = createRunningJob("job_short_round_behind", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        job.getCoordinatedRoundState().onRoundPace(true, 4000, 0, System.currentTimeMillis() - 15000);
        report(new HashMap<>(Map.of(0, 9L, 1, 9L)), 0, 0, false);
        runRound(task);

        Assertions.assertTrue(task.isRoundDrainSized());
        Assertions.assertEquals(Boolean.FALSE, task.getCaughtUpAfterRound());
        Assertions.assertEquals(1, renewedTasks.size());
        Assertions.assertTrue(renewedTasks.get(0).getTimeToExecuteMs() <= System.currentTimeMillis());
        long windowMs = job.getMaxConsumeDurationMs();
        Assertions.assertEquals(windowMs, job.getCoordinatedRoundState().drainConsumeMs(windowMs, 1));
    }

    // The source is asked what it holds beyond the round while the round commits: the commit does not wait for it.
    @Test
    public void testTheCommitDoesNotWaitForTheSource() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_ask_while_committing", "");
        List<TransactionStatus> statusWhenAnswered = new CopyOnWriteArrayList<>();
        new MockUp<KafkaUtil>() {
            @Mock
            public Map<Integer, Long> getLatestOffsets(String brokerList, String topic,
                                                       ImmutableMap<String, String> properties,
                                                       List<Integer> partitions, ComputeResource computeResource) {
                long deadline = System.currentTimeMillis() + 10000;
                try {
                    while (txnState(task).getTransactionStatus() != TransactionStatus.COMMITTED
                            && System.currentTimeMillis() < deadline) {
                        Thread.sleep(10);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                statusWhenAnswered.add(txnState(task).getTransactionStatus());
                return new HashMap<>(Map.of(0, 10L, 1, 10L, 2, 0L));
            }
        };
        report(new HashMap<>(Map.of(0, 9L, 1, 9L)), 0, 0, false);
        runRound(task);

        Assertions.assertEquals(List.of(TransactionStatus.COMMITTED), statusWhenAnswered);
        Assertions.assertEquals(Boolean.TRUE, task.getCaughtUpAfterRound());
    }

    // A coordinated round that is not due yet is checked again soon, so that it starts soon when it becomes due earlier.
    @Test
    public void testARoundThatBecomesDueEarlierIsCheckedAgainSoon() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_due_earlier", "");
        KafkaTaskInfo later = new KafkaTaskInfo(UUIDUtil.genUUID(), task.getJob(), task.getJob().getLoadIntervalMs(),
                System.currentTimeMillis() + 60000, new HashMap<>(Map.of(0, 0L, 1, 0L, 2, 0L)), 60000);
        Assertions.assertTrue(later.isCoordinated());
        RoutineLoadTaskScheduler scheduler = new RoutineLoadTaskScheduler(routineLoadMgr);
        LinkedBlockingQueue<RoutineLoadTaskInfo> queue = Deencapsulation.getField(scheduler, "needScheduleTasksQueue");
        queue.put(later);
        scheduler.process();
        Assertions.assertTrue(queue.isEmpty());

        later.advanceTimeToExecute(System.currentTimeMillis());
        Assertions.assertSame(later, queue.poll(RoutineLoadTaskScheduler.COORDINATED_DUE_CHECK_MS * 4,
                TimeUnit.MILLISECONDS));
        Assertions.assertTrue(later.getTimeToExecuteMs() <= System.currentTimeMillis());
    }

    // Once the round's data is written, the next round starts from where it stopped, before this one commits; the
    // committed round stays in the job until it is visible, and no other round is created when it commits.
    @Test
    public void testTheNextRoundStartsOnceTheDataIsWritten() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_pipeline", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);
        runRound(task);

        Assertions.assertEquals(TransactionStatus.COMMITTED, txnState(task).getTransactionStatus());
        Assertions.assertEquals(1, renewedTasks.size());
        KafkaTaskInfo next = (KafkaTaskInfo) renewedTasks.get(0);
        Assertions.assertSame(next, task.getNextRound());
        Assertions.assertSame(task.getRoundCommitted(), next.getPreviousRoundCommitted());
        Assertions.assertEquals(Map.of(0, 10L, 1, 5L, 2, 0L), next.getPartitionIdToOffset());
        Assertions.assertTrue(task.getRoundCommitted().getNow(false));
        List<RoutineLoadTaskInfo> tasks = Deencapsulation.getField(job, "routineLoadTaskInfoList");
        Assertions.assertEquals(List.of(task, next), tasks);
        // the write time the ingestion slowdown counts is that of the instances
        Assertions.assertTrue(txnState(task).getWriteDurationMs() >= 0);
        Assertions.assertTrue(txnState(task).getWriteEndTimeMs() > 0);
    }

    // A round commits only after the round it started from did, and it holds no thread meanwhile: it returns once it
    // is written, and its commit runs on the scheduler's pool, which the test runs in the caller, once that round
    // committed.
    @Test
    public void testARoundCommitsAfterTheRoundBeforeIt() throws Exception {
        KafkaTaskInfo previous = createRunningJob("job_in_order", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) previous.getJob();
        previous.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        KafkaTaskInfo task = startNextRound(job, previous, Map.of(0, 0L, 1, 0L, 2, 0L));
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);

        runRound(task);
        Assertions.assertEquals(TransactionStatus.PREPARE, txnState(task).getTransactionStatus());
        previous.getRoundCommitted().complete(true);
        Assertions.assertEquals(TransactionStatus.COMMITTED, txnState(task).getTransactionStatus());
    }

    // A round whose transaction has no time left before the round it started from committed aborts as one that ran out
    // of time, which backs off less.
    @Test
    public void testARoundWaitingForTheRoundBeforeItAbortsWhenItsTimeRunsOut() throws Exception {
        KafkaTaskInfo previous = createRunningJob("job_wait_timeout", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) previous.getJob();
        previous.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        KafkaTaskInfo task = startNextRound(job, previous, Map.of(0, 0L, 1, 0L, 2, 0L));
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);

        // as runRound, with the round's own time cut once its transaction began with the usual timeout
        CoordinatedRoundExecutor round = new CoordinatedRoundExecutor(task, routineLoadMgr);
        Assertions.assertTrue(round.canRunCoordinated());
        Assertions.assertTrue(round.allocateInstances());
        task.beginTxn();
        Assertions.assertTrue(round.plan());
        task.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        Deencapsulation.setField(task, "timeoutMs", 3000L);
        Deencapsulation.setField(round, "txnBeginMs", System.currentTimeMillis());
        round.execute();
        Assertions.assertEquals(TransactionStatus.PREPARE, txnState(task).getTransactionStatus());
        long deadline = System.currentTimeMillis() + 30000;
        while (txnState(task).getTransactionStatus() != TransactionStatus.ABORTED
                && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        Assertions.assertEquals(CoordinatedRoundExecutor.PREVIOUS_ROUND_NOT_COMMITTED_IN_TIME,
                txnState(task).getReason());
        Assertions.assertTrue(task.isRoundTimedOut());
        // The abort runs on the timer's thread, where the transaction shows ABORTED before the callbacks of the job
        // queue the next round and before the round unregisters its query: wait until the round's finish has returned
        // there, so that nothing of this round runs into another test.
        deadline = System.currentTimeMillis() + 30000;
        while (runningOnPool.get() > 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        Assertions.assertEquals(0, runningOnPool.get());
        TUniqueId loadId = Deencapsulation.getField(round, "loadId");
        Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(loadId));
    }

    // When the scheduler has stopped, as on a demotion, a round still waiting for the round before it is left to time
    // out. The thread that ends the round before it may hold the job's lock, as clearTasks does on a demotion, so the
    // round's query, which may give its query queue slot back by an RPC to the leader, is unregistered on another
    // thread.
    @Test
    public void testARoundLeftToTimeOutIsUnregisteredOffTheThreadThatEndedTheRoundBeforeIt() throws Exception {
        KafkaTaskInfo previous = createRunningJob("job_left_to_time_out", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) previous.getJob();
        previous.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        KafkaTaskInfo task = startNextRound(job, previous, Map.of(0, 0L, 1, 0L, 2, 0L));
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);
        CoordinatedRoundExecutor round = runRound(task);
        Assertions.assertEquals(TransactionStatus.PREPARE, txnState(task).getTransactionStatus());
        TUniqueId loadId = Deencapsulation.getField(round, "loadId");
        Assertions.assertNotNull(QeProcessorImpl.INSTANCE.getCoordinator(loadId));

        List<Thread> unregisteringThreads = new CopyOnWriteArrayList<>();
        new MockUp<QeProcessorImpl>() {
            @Mock
            public void unregisterQuery(Invocation invocation, TUniqueId queryId) {
                unregisteringThreads.add(Thread.currentThread());
                invocation.proceed();
            }
        };
        schedulerStopped = true;
        try {
            previous.getRoundCommitted().complete(false);

            long deadline = System.currentTimeMillis() + 30000;
            while (QeProcessorImpl.INSTANCE.getCoordinator(loadId) != null && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }
            Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(loadId));
            Assertions.assertFalse(unregisteringThreads.isEmpty());
            Assertions.assertFalse(unregisteringThreads.contains(Thread.currentThread()),
                    unregisteringThreads.toString());
            // the stopped scheduler can no longer commit or abort the round: its transaction is left to time out
            Assertions.assertEquals(TransactionStatus.PREPARE, txnState(task).getTransactionStatus());
        } finally {
            // abort it here, while the stubs of this test take what its job does then, rather than leave its timeout to
            // another test
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(job.getDbId(), task.getTxnId(),
                    "the test ended");
        }
    }

    // A round gives its query queue slot back as soon as its instances finish, before its commit: the commit
    // unregisters the round's query under the table's lock, where giving the slot back is an RPC to the leader.
    @Test
    public void testARoundGivesItsQueryQueueSlotBackBeforeItCommits() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_query_queue_slot", "");
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);
        List<TransactionStatus> statusesAtRelease = new CopyOnWriteArrayList<>();
        doAnswer(invocation -> {
            statusesAtRelease.add(txnState(task).getTransactionStatus());
            return null;
        }).when(coordinator).onReleaseSlots();
        runRound(task);

        Assertions.assertEquals(TransactionStatus.COMMITTED, txnState(task).getTransactionStatus());
        Assertions.assertEquals(List.of(TransactionStatus.PREPARE), statusesAtRelease);
    }

    // A round whose previous round aborted aborts too, without counting as another failure, and the job starts over
    // from the committed progress.
    @Test
    public void testARoundAbortsWithTheRoundBeforeIt() throws Exception {
        KafkaTaskInfo previous = createRunningJob("job_abort_chain", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) previous.getJob();
        previous.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        KafkaTaskInfo task = startNextRound(job, previous, Map.of(0, 10L, 1, 10L, 2, 0L));
        previous.getRoundCommitted().complete(false);
        report(new HashMap<>(Map.of(0, 19L, 1, 14L)), 0, 0);
        runRound(task);

        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        Assertions.assertEquals(CoordinatedRoundExecutor.PREVIOUS_ROUND_ABORTED, txnState(task).getReason());
        Assertions.assertEquals(0, job.getCoordinatedRoundState().getConsecutiveFailures());
        Assertions.assertEquals(1, renewedTasks.size());
        KafkaTaskInfo restart = (KafkaTaskInfo) renewedTasks.get(0);
        Assertions.assertEquals(Map.of(0, 0L, 1, 0L, 2, 0L), restart.getPartitionIdToOffset());
        Assertions.assertNull(restart.getPreviousRoundCommitted());
    }

    // The instances of a round on a node share its query's memory there, so the query gets exec_mem_limit for each
    // instance on the busiest node, as the queries of that many classic tasks would.
    @Test
    public void testRoundQueryMemLimitCoversEveryInstanceOfTheBusiestNode() {
        long gb = 1L << 30;
        List<Pair<Long, Map<Integer, Long>>> instances = List.of(Pair.create(10001L, Map.of(0, 0L)),
                Pair.create(10001L, Map.of(1, 0L)), Pair.create(10002L, Map.of(2, 0L)), Pair.create(10001L, Map.of(3, 0L)));
        Assertions.assertEquals(3 * 2 * gb, CoordinatedRoundExecutor.roundQueryMemLimit(2 * gb, instances));
        Assertions.assertEquals(2 * gb, CoordinatedRoundExecutor.roundQueryMemLimit(2 * gb, List.of()));
        Assertions.assertEquals(Long.MAX_VALUE, CoordinatedRoundExecutor.roundQueryMemLimit(Long.MAX_VALUE / 2, instances));
    }

    // Before, a round's query kept the exec_mem_limit of one classic task for all its instances on a node, and every
    // round of a job of 10 KB messages ran out of memory.
    @Test
    public void testPlannedRoundQueryGetsTheMemoryOfItsInstances() throws Exception {
        TQueryOptions queryOptions = new TQueryOptions();
        JobSpec jobSpec = Mockito.mock(JobSpec.class);
        when(jobSpec.getQueryOptions()).thenReturn(queryOptions);
        DefaultCoordinator defaultCoordinator = Mockito.mock(DefaultCoordinator.class);
        when(defaultCoordinator.getJobSpec()).thenReturn(jobSpec);
        coordinator = defaultCoordinator;
        KafkaTaskInfo task = createRunningJob("job_query_mem_limit", "");
        CoordinatedRoundExecutor round = new CoordinatedRoundExecutor(task, routineLoadMgr);
        Assertions.assertTrue(round.canRunCoordinated());
        Assertions.assertTrue(round.allocateInstances());
        task.beginTxn();
        Assertions.assertTrue(round.plan());

        List<Pair<Long, Map<Integer, Long>>> instances = Deencapsulation.getField(round, "instances");
        Map<Long, Integer> instancesOfNode = new HashMap<>();
        for (Pair<Long, Map<Integer, Long>> instance : instances) {
            instancesOfNode.merge(instance.first, 1, Integer::sum);
        }
        long execMemLimit = StreamLoadInfo.fromRoutineLoadJob(task.getJob()).getExecMemLimit();
        Assertions.assertTrue(execMemLimit > 0);
        Assertions.assertTrue(queryOptions.isSetQuery_mem_limit());
        Assertions.assertEquals(execMemLimit * instancesOfNode.values().stream().max(Integer::compare).orElse(1),
                queryOptions.getQuery_mem_limit());
    }

    // A healthy job links its rounds for as long as it runs, so a round must not keep the rounds before it reachable:
    // once they committed and left the job they are garbage, or the FE heap grows with every round until the job is
    // scheduled again.
    @Test
    public void testCommittedRoundsAreNotRetainedByTheLiveRound() throws Exception {
        KafkaTaskInfo live = createRunningJob("job_round_retention", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) live.getJob();
        List<RoutineLoadTaskInfo> tasks = Deencapsulation.getField(job, "routineLoadTaskInfoList");
        List<WeakReference<KafkaTaskInfo>> committedRounds = new ArrayList<>();
        for (long offset = 1; offset <= 100; offset++) {
            KafkaTaskInfo next = startNextRound(job, live, Map.of(0, offset, 1, offset, 2, 0L));
            // the round commits and becomes visible, and the job drops it as afterVisible does once its next round started
            live.getRoundCommitted().complete(true);
            tasks.remove(live);
            committedRounds.add(new WeakReference<>(live));
            live = next;
        }

        Assertions.assertEquals(List.of(live), tasks);
        // the live round still knows that the round before it committed
        Assertions.assertTrue(live.getPreviousRoundCommitted().getNow(false));
        Assertions.assertFalse(live.isRoundDoomed());
        for (WeakReference<KafkaTaskInfo> round : committedRounds) {
            Assertions.assertTrue(isCollected(round), "a committed round stays reachable from the live round");
        }
    }

    // When a round whose next round started aborts, that next round cannot commit: one that has not begun is dropped,
    // while one that began aborts when it finishes. The current callback starts the job over only once.
    @Test
    public void testAnAbortedRoundAbortsTheRoundAfterIt() throws Exception {
        new MockUp<com.starrocks.transaction.GlobalTransactionMgr>() {
            @Mock
            public com.starrocks.transaction.VisibleStateWaiter retryCommitOnRateLimitExceededInterruptibly(
                    com.starrocks.catalog.Database db, long transactionId,
                    List<com.starrocks.transaction.TabletCommitInfo> tabletCommitInfos,
                    List<com.starrocks.transaction.TabletFailInfo> tabletFailInfos,
                    com.starrocks.transaction.TxnCommitAttachment txnCommitAttachment, long timeoutMs)
                    throws com.starrocks.common.StarRocksException {
                throw new com.starrocks.common.StarRocksException("injected commit failure");
            }
        };
        KafkaTaskInfo task = createRunningJob("job_cascade", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);
        runRound(task);

        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        // the round started when the data was written, then the restart from the committed progress
        Assertions.assertEquals(2, renewedTasks.size());
        RoutineLoadTaskInfo dropped = renewedTasks.get(0);
        Assertions.assertTrue(dropped.isRoundDoomed());
        KafkaTaskInfo restart = (KafkaTaskInfo) renewedTasks.get(1);
        Assertions.assertEquals(Map.of(0, 0L, 1, 0L, 2, 0L), restart.getPartitionIdToOffset());
        List<RoutineLoadTaskInfo> tasks = Deencapsulation.getField(job, "routineLoadTaskInfoList");
        Assertions.assertEquals(List.of(restart), tasks);
        Assertions.assertEquals(1, job.getCoordinatedRoundState().getConsecutiveFailures());
    }

    // A demotion stops the scheduler's pool with shutdownNow() and waits for it to terminate: a commit that waits for
    // the ingestion slowdown of the target table ends its wait on the interrupt, and the round aborts.
    @Test
    public void testAnInterruptEndsTheCommitWaitForTheIngestionSlowdown() throws Exception {
        CountDownLatch commitDelayed = new CountDownLatch(1);
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public VisibleStateWaiter commitTransaction(long dbId, long transactionId,
                                                        List<TabletCommitInfo> tabletCommitInfos,
                                                        List<TabletFailInfo> tabletFailInfos,
                                                        TxnCommitAttachment txnCommitAttachment)
                    throws StarRocksException {
                commitDelayed.countDown();
                // the slowdown allows the commit well within the timeout of the round
                throw new CommitRateExceededException(transactionId, System.currentTimeMillis() + 30_000);
            }
        };
        // this FE stays the leader, so only the interrupt can end the wait
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean shouldStopPublishWaitAfterCommit() {
                return false;
            }
        };
        // a timeout long enough for the commit to wait for the slowdown rather than fail at once
        KafkaTaskInfo task = createRunningJob("job_commit_wait_interrupted", ", \"task_timeout_second\"=\"120\"");
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread worker = new Thread(() -> {
            connectContext.setThreadLocalInfo();
            try {
                runRound(task);
            } catch (Throwable e) {
                failure.set(e);
            }
        }, "coordinated-round-commit-wait");
        worker.start();
        Assertions.assertTrue(commitDelayed.await(60, TimeUnit.SECONDS));
        worker.interrupt();
        worker.join(10_000);

        Assertions.assertFalse(worker.isAlive(), "the commit kept waiting for the ingestion slowdown");
        Assertions.assertNull(failure.get());
        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        Assertions.assertEquals(CoordinatedRoundExecutor.COMMIT_WAIT_INTERRUPTED, txnState(task).getReason());
    }

    @Test
    public void testANextRoundThatBeganAbortsWithTheRoundBeforeIt() throws Exception {
        KafkaTaskInfo previous = createRunningJob("job_cascade_begun", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) previous.getJob();
        previous.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        previous.beginTxn();
        KafkaTaskInfo task = startNextRound(job, previous, Map.of(0, 10L, 1, 10L, 2, 0L));
        task.beginTxn();
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(job.getDbId(),
                previous.getTxnId(), "injected abort");

        // The next round began, so it aborts by itself but leaves recovery to the previous callback.
        Assertions.assertTrue(task.isRoundDoomed());
        Assertions.assertTrue(task.isRoundSuperseded());
        Assertions.assertEquals(1, renewedTasks.size());
        KafkaTaskInfo restart = (KafkaTaskInfo) renewedTasks.get(0);
        Assertions.assertEquals(Map.of(0, 0L, 1, 0L, 2, 0L), restart.getPartitionIdToOffset());
        List<RoutineLoadTaskInfo> tasks = Deencapsulation.getField(job, "routineLoadTaskInfoList");
        Assertions.assertEquals(List.of(task, restart), tasks);
    }

    // A doomed round completes its commit future before its own abort callback runs. With three rounds in flight,
    // the last one's callback can therefore run before the middle one's: the cascade must still restart only once.
    @Test
    public void testThreeAbortedRoundsRestartOnlyOnceInEveryCallbackOrder() throws Exception {
        assertOneRestartForEveryAbortOrder(List.of(0, 1, 2));
    }

    @Test
    public void testFourAbortedRoundsRestartOnlyOnceInEveryCallbackOrder() throws Exception {
        assertOneRestartForEveryAbortOrder(List.of(0, 1, 2, 3));
    }

    private void assertOneRestartForEveryAbortOrder(List<Integer> roundIndices) throws Exception {
        int caseId = 0;
        for (List<Integer> order : Collections2.permutations(roundIndices)) {
            KafkaTaskInfo first = createRunningJob("job_abort_order_" + roundIndices.size() + "_" + caseId++, "");
            KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) first.getJob();
            first.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
            first.beginTxn();
            List<KafkaTaskInfo> rounds = new ArrayList<>(List.of(first));
            for (int i = 1; i < roundIndices.size(); i++) {
                KafkaTaskInfo next = startNextRound(job, rounds.get(i - 1), Map.of(0, i * 10L, 1, i * 10L, 2, 0L));
                next.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
                next.beginTxn();
                rounds.add(next);
            }

            for (int index : order) {
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(job.getDbId(),
                        rounds.get(index).getTxnId(), "injected abort");
            }

            List<RoutineLoadTaskInfo> tasks = Deencapsulation.getField(job, "routineLoadTaskInfoList");
            Assertions.assertEquals(1, tasks.size(), "abort callback order " + order);
            KafkaTaskInfo restart = (KafkaTaskInfo) tasks.get(0);
            Assertions.assertEquals(Map.of(0, 0L, 1, 0L, 2, 0L), restart.getPartitionIdToOffset());
            Assertions.assertNull(restart.getPreviousRoundCommitted());
        }
    }

    // Retrying a round behind a pending predecessor replaces its entire dependent suffix. A distant descendant may
    // abort before its immediate predecessor's callback, so supersession must already cover every dependent round.
    @Test
    public void testARetrySupersedesEveryDependentRoundBeforeTheirAbortCallbacks() throws Exception {
        KafkaTaskInfo first = createRunningJob("job_retry_abort_order", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) first.getJob();
        first.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        first.beginTxn();
        KafkaTaskInfo second = startNextRound(job, first, Map.of(0, 10L, 1, 10L, 2, 0L));
        second.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        second.beginTxn();
        KafkaTaskInfo third = startNextRound(job, second, Map.of(0, 20L, 1, 20L, 2, 0L));
        third.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        third.beginTxn();
        KafkaTaskInfo fourth = startNextRound(job, third, Map.of(0, 30L, 1, 30L, 2, 0L));
        fourth.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        fourth.beginTxn();

        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(job.getDbId(),
                second.getTxnId(), "injected abort");
        Assertions.assertEquals(1, renewedTasks.size());
        KafkaTaskInfo retry = (KafkaTaskInfo) renewedTasks.get(0);
        Assertions.assertEquals(Map.of(0, 10L, 1, 10L, 2, 0L), retry.getPartitionIdToOffset());
        for (KafkaTaskInfo round : List.of(fourth, third)) {
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(job.getDbId(),
                    round.getTxnId(), CoordinatedRoundExecutor.PREVIOUS_ROUND_ABORTED);
        }

        List<RoutineLoadTaskInfo> tasks = Deencapsulation.getField(job, "routineLoadTaskInfoList");
        Assertions.assertEquals(List.of(first, retry), tasks);
        Assertions.assertEquals(1, renewedTasks.size());
        Assertions.assertSame(first.getRoundCommitted(), retry.getPreviousRoundCommitted());
        Assertions.assertFalse(retry.isRoundDoomed());
    }

    // A round whose next round could not start because too many rounds waited to commit starts it as soon as one of
    // those rounds commits, rather than when it commits itself, after all of them.
    @Test
    public void testAWaitingRoundStartsItsNextRoundOnceAnEarlierRoundCommits() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_waiting_round", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        CoordinatedRoundState state = job.getCoordinatedRoundState();
        for (long i = 1; i <= CoordinatedRoundState.MAX_UNCOMMITTED_ROUNDS; i++) {
            state.onRoundWritten(-i);
        }
        task.beginTxn();
        job.onCoordinatedRoundWritten(task, new HashMap<>(Map.of(0, 10L, 1, 5L)));
        Assertions.assertEquals(0, renewedTasks.size());
        Assertions.assertNull(task.getNextRound());

        state.onRoundCommitted(-1);
        job.writeLock();
        try {
            job.resumeCoordinatedRounds();
        } finally {
            job.writeUnlock();
        }
        Assertions.assertEquals(1, renewedTasks.size());
        KafkaTaskInfo next = (KafkaTaskInfo) renewedTasks.get(0);
        Assertions.assertSame(next, task.getNextRound());
        Assertions.assertEquals(Map.of(0, 10L, 1, 5L, 2, 0L), next.getPartitionIdToOffset());
        // and only once
        job.writeLock();
        try {
            job.resumeCoordinatedRounds();
        } finally {
            job.writeUnlock();
        }
        Assertions.assertEquals(1, renewedTasks.size());
    }

    // creates the round that starts from where {@code previous} stopped, the way a written round does
    private KafkaTaskInfo startNextRound(KafkaRoutineLoadJob job, KafkaTaskInfo previous,
                                         Map<Integer, Long> nextOffsets) {
        job.writeLock();
        try {
            return (KafkaTaskInfo) job.unprotectStartNextRound(System.currentTimeMillis(), previous,
                    new HashMap<>(nextOffsets));
        } finally {
            job.writeUnlock();
        }
    }

    // whether what the reference points to is garbage: a few full collections then clear the reference
    private static boolean isCollected(WeakReference<?> reference) throws InterruptedException {
        for (int i = 0; i < 50 && reference.get() != null; i++) {
            System.gc();
            Thread.sleep(20);
        }
        return reference.get() == null;
    }

    // A coordinated round that gives back its slots wakes the scheduler that waits for one.
    @Test
    public void testFreedSlotsWakeTheScheduler() throws Exception {
        RoutineLoadTaskScheduler scheduler = new RoutineLoadTaskScheduler(routineLoadMgr);
        Map<Long, Integer> nodeTasks = routineLoadMgr.getNodeTasksNum();
        for (long nodeId : new ArrayList<>(nodeTasks.keySet())) {
            nodeTasks.put(nodeId, Config.max_routine_load_task_num_per_be);
        }
        Thread waiting = new Thread(() -> {
            try {
                scheduler.process();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        long startMs = System.currentTimeMillis();
        waiting.start();
        Thread.sleep(300);
        Assertions.assertTrue(waiting.isAlive());
        scheduler.onSlotsFreed();
        waiting.join(5000);
        Assertions.assertFalse(waiting.isAlive());
        Assertions.assertTrue(System.currentTimeMillis() - startMs < 5000);
    }

    @Test
    public void testTakeNodeSlotsPrefersThePreviousNodes() {
        RoutineLoadMgr mgr = new RoutineLoadMgr();
        Map<Long, Integer> nodeTasks = mgr.getNodeTasksNum();
        nodeTasks.put(1L, 0);
        nodeTasks.put(2L, 3);
        nodeTasks.put(3L, Config.max_routine_load_task_num_per_be);
        Set<Long> eligible = Set.of(1L, 2L, 3L);

        // the previous node of the first instance has room; the third wants a full node and takes the least loaded
        List<Long> taken = mgr.takeNodeSlots(0L, 100L, List.of(2L, -1L, 3L), eligible);
        Assertions.assertEquals(List.of(2L, 1L, 1L), taken);
        Assertions.assertEquals(2, nodeTasks.get(1L));
        Assertions.assertEquals(4, nodeTasks.get(2L));

        // only eligible nodes count, and an instance without a slot gets -1
        nodeTasks.put(1L, Config.max_routine_load_task_num_per_be);
        Assertions.assertEquals(List.of(-1L), mgr.takeNodeSlots(0L, 100L, List.of(-1L), Set.of(1L)));
    }

    // registers the job of the task with the RoutineLoadMgr of the test, where the scheduler looks the task up
    private void register(KafkaTaskInfo task) {
        Deencapsulation.invoke(routineLoadMgr, "unprotectedAddJob", task.getJob());
    }

    // The scheduler runs the round of a coordinated job coordinated: it takes the slots of the instances, begins the
    // txn, plans the round and executes it.
    @Test
    public void testTheSchedulerRunsTheRoundCoordinated() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_scheduled", "");
        register(task);
        report(new HashMap<>(Map.of(0, 9L, 1, 9L)), 0, 0, true);

        new RoutineLoadTaskScheduler(routineLoadMgr).scheduleOneTask(task);

        Assertions.assertEquals(RoutineLoadExecutionMode.COORDINATED, task.getExecutionPath());
        Assertions.assertNotNull(planner.get());
        Assertions.assertEquals(TransactionStatus.COMMITTED, txnState(task).getTransactionStatus());
        Assertions.assertEquals(0, usedSlots());
        Assertions.assertEquals(1, renewedTasks.size());
    }

    // Without a free slot for its instances, the scheduler puts the round back and begins no txn.
    @Test
    public void testTheSchedulerPutsBackARoundWithoutAFreeSlot() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_scheduled_no_slot", "");
        register(task);
        Map<Long, Integer> nodeTasks = routineLoadMgr.getNodeTasksNum();
        for (long nodeId : new ArrayList<>(nodeTasks.keySet())) {
            nodeTasks.put(nodeId, Config.max_routine_load_task_num_per_be);
        }

        new RoutineLoadTaskScheduler(routineLoadMgr).scheduleOneTask(task);

        Assertions.assertEquals(-1L, task.getTxnId());
        Assertions.assertNull(planner.get());
        Assertions.assertTrue(task.msg.contains("failed to allocate be slot"), task.msg);
    }

    // The round of a caught-up job waits while the source shows no new data, and is checked again after the load
    // interval, which is in milliseconds.
    @Test
    public void testTheSchedulerWaitsForNewDataOfACaughtUpJob() throws Exception {
        KafkaTaskInfo created = createRunningJob("job_scheduled_no_data", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) created.getJob();
        // a round from the latest offsets of the source
        KafkaTaskInfo task = new KafkaTaskInfo(UUIDUtil.genUUID(), job, job.getLoadIntervalMs(),
                System.currentTimeMillis(), new HashMap<>(Map.of(0, 10L, 1, 10L, 2, 0L)), 60000);
        List<RoutineLoadTaskInfo> tasks = Deencapsulation.getField(job, "routineLoadTaskInfoList");
        tasks.add(task);
        register(task);

        new RoutineLoadTaskScheduler(routineLoadMgr).scheduleOneTask(task);

        Assertions.assertEquals(-1L, task.getTxnId());
        Assertions.assertNull(planner.get());
        Assertions.assertTrue(task.msg.contains("ms to check again"), task.msg);
        Assertions.assertEquals(RoutineLoadJob.JobState.RUNNING, job.getState());
    }

    // A round whose txn fails to begin gives back the slots of its instances, and its job pauses.
    @Test
    public void testARoundWhoseTxnFailsToBeginGivesBackItsSlots() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_begin_fails", "");
        register(task);
        new MockUp<RoutineLoadTaskInfo>() {
            @Mock
            public void beginTxn() throws Exception {
                throw new Exception("txn begin failed");
            }
        };

        RoutineLoadTaskScheduler scheduler = new RoutineLoadTaskScheduler(routineLoadMgr);
        Exception e = Assertions.assertThrows(Exception.class, () -> scheduler.scheduleOneTask(task));
        Assertions.assertEquals("txn begin failed", e.getMessage());

        Assertions.assertEquals(0, usedSlots());
        Assertions.assertNull(planner.get());
        Assertions.assertEquals(RoutineLoadJob.JobState.PAUSED, task.getJob().getState());
        Assertions.assertTrue(task.getJob().getPauseReason().contains("failed to begin txn for task"),
                task.getJob().getPauseReason());
    }

    // No node consumes Kafka scan ranges any more, so the rounds run in the classic way. The heartbeats say so too, and
    // the nodes answer so whatever they hold: a heartbeat that read the support before it stopped could still set it.
    private void stopKafkaScanRangeSupport() {
        heartbeatsReportKafkaScanRanges = false;
        for (ComputeNode node : GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackends()) {
            node.setKafkaScanRangeSupported(false);
        }
        new MockUp<ComputeNode>() {
            @Mock
            public boolean isKafkaScanRangeSupported() {
                return false;
            }
        };
    }

    // counts the classic tasks that the scheduler sends to a BE
    private static AtomicInteger countClassicTasks() {
        AtomicInteger sent = new AtomicInteger();
        new MockUp<KafkaTaskInfo>() {
            @Mock
            public TRoutineLoadTask createRoutineLoadTask() {
                sent.incrementAndGet();
                TRoutineLoadTask classicTask = new TRoutineLoadTask();
                classicTask.setType(TLoadSourceType.KAFKA);
                classicTask.setJob_id(1L);
                classicTask.setId(new TUniqueId(1L, 1L));
                classicTask.setTxn_id(1L);
                classicTask.setAuth_code(0L);
                return classicTask;
            }
        };
        return sent;
    }

    // A round that started from where the round before it stopped and runs in the classic way, whose BE commits it on
    // its own, waits until the round before it committed: committing first would lose the data of that round if it
    // then aborted. Once that round committed, it runs in the classic way.
    @Test
    public void testAClassicRoundWaitsForTheRoundBeforeItToCommit() throws Exception {
        KafkaTaskInfo previous = createRunningJob("job_classic_waits", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) previous.getJob();
        previous.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        KafkaTaskInfo task = startNextRound(job, previous, Map.of(0, 5L, 1, 5L, 2, 0L));
        register(task);
        stopKafkaScanRangeSupport();
        AtomicInteger sent = countClassicTasks();
        RoutineLoadTaskScheduler scheduler = new RoutineLoadTaskScheduler(routineLoadMgr);

        scheduler.scheduleOneTask(task);
        Assertions.assertEquals(0, sent.get());
        Assertions.assertEquals(-1L, task.getTxnId());
        Assertions.assertTrue(task.msg.contains("wait for the round before it to commit"), task.msg);

        previous.getRoundCommitted().complete(true);
        scheduler.scheduleOneTask(task);
        Assertions.assertEquals(1, sent.get());
        Assertions.assertEquals(RoutineLoadExecutionMode.CLASSIC, task.getExecutionPath());
        Assertions.assertEquals(TransactionStatus.PREPARE, txnState(task).getTransactionStatus());
    }

    // A round waiting with the txn it began, to run in the classic way, cannot run once the round before it aborted: it
    // aborts its txn, and the job starts over from the committed progress.
    @Test
    public void testAClassicRoundAbortsWithTheRoundBeforeIt() throws Exception {
        KafkaTaskInfo previous = createRunningJob("job_classic_aborts", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) previous.getJob();
        previous.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        KafkaTaskInfo task = startNextRound(job, previous, Map.of(0, 5L, 1, 5L, 2, 0L));
        register(task);
        // the round began its txn and then failed to plan its coordinated execution
        task.beginTxn();
        stopKafkaScanRangeSupport();
        AtomicInteger sent = countClassicTasks();
        GlobalStateMgr.getCurrentState().getRoutineLoadMgr().updateBeTaskSlot();
        RoutineLoadTaskScheduler scheduler = new RoutineLoadTaskScheduler(routineLoadMgr);

        scheduler.scheduleOneTask(task);
        Assertions.assertEquals(0, sent.get());
        Assertions.assertEquals(TransactionStatus.PREPARE, txnState(task).getTransactionStatus());
        Assertions.assertTrue(task.msg.contains("wait for the round before it to commit"), task.msg);

        previous.getRoundCommitted().complete(false);
        scheduler.scheduleOneTask(task);
        Assertions.assertEquals(0, sent.get());
        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        Assertions.assertEquals(CoordinatedRoundExecutor.PREVIOUS_ROUND_ABORTED, txnState(task).getReason());
        Assertions.assertEquals(1, renewedTasks.size());
        Assertions.assertEquals(Map.of(0, 0L, 1, 0L, 2, 0L),
                ((KafkaTaskInfo) renewedTasks.get(0)).getPartitionIdToOffset());
    }

    // Whatever runs it, a round commits only after the round it started from committed.
    @Test
    public void testARoundCannotCommitBeforeTheRoundBeforeIt() throws Exception {
        KafkaTaskInfo previous = createRunningJob("job_commit_order", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) previous.getJob();
        previous.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        KafkaTaskInfo task = startNextRound(job, previous, Map.of(0, 5L, 1, 5L, 2, 0L));
        task.beginTxn();

        TransactionException pending = Assertions.assertThrows(TransactionException.class,
                () -> job.beforeCommitted(txnState(task)));
        Assertions.assertTrue(pending.getMessage().contains("has not committed"), pending.getMessage());
        previous.getRoundCommitted().complete(false);
        Assertions.assertThrows(TransactionException.class, () -> job.beforeCommitted(txnState(task)));
    }

    // A round that fails while the round before it waits to commit is tried again from where it began, after that
    // round: the committed progress does not count that round yet, so starting the job over from it would load the
    // data of that round twice once it commits. If that round then aborts, the retry goes with it, and the job starts
    // over from the committed progress.
    @Test
    public void testARoundFailingBeforeTheRoundBeforeItCommitsIsTriedAgainAfterIt() throws Exception {
        KafkaTaskInfo previous = createRunningJob("job_retry_after_previous", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) previous.getJob();
        previous.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        KafkaTaskInfo task = startNextRound(job, previous, Map.of(0, 10L, 1, 10L, 2, 0L));
        when(coordinator.getExecStatus()).thenReturn(new Status(TStatusCode.INTERNAL_ERROR, "consumer failed"));
        runRound(task);

        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        Assertions.assertEquals(1, renewedTasks.size());
        KafkaTaskInfo retry = (KafkaTaskInfo) renewedTasks.get(0);
        Assertions.assertEquals(Map.of(0, 10L, 1, 10L, 2, 0L), retry.getPartitionIdToOffset());
        Assertions.assertSame(retry, previous.getNextRound());
        Assertions.assertSame(previous.getRoundCommitted(), retry.getPreviousRoundCommitted());
        List<RoutineLoadTaskInfo> tasks = Deencapsulation.getField(job, "routineLoadTaskInfoList");
        Assertions.assertEquals(List.of(previous, retry), tasks);
        Assertions.assertFalse(retry.isRoundDoomed());

        previous.beginTxn();
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(job.getDbId(),
                previous.getTxnId(), "routine load round did not finish in 60s");
        Assertions.assertTrue(retry.isRoundDoomed());
        Assertions.assertEquals(2, renewedTasks.size());
        KafkaTaskInfo restart = (KafkaTaskInfo) renewedTasks.get(1);
        Assertions.assertEquals(Map.of(0, 0L, 1, 0L, 2, 0L), restart.getPartitionIdToOffset());
        Assertions.assertEquals(List.of(restart), tasks);
    }

    // The round that tries a failed round again goes on once the round before it commits, from where it began.
    @Test
    public void testARetriedRoundGoesOnOnceTheRoundBeforeItCommits() throws Exception {
        KafkaTaskInfo previous = createRunningJob("job_retry_previous_commits", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) previous.getJob();
        previous.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        KafkaTaskInfo task = startNextRound(job, previous, Map.of(0, 10L, 1, 10L, 2, 0L));
        when(coordinator.getExecStatus()).thenReturn(new Status(TStatusCode.INTERNAL_ERROR, "consumer failed"));
        runRound(task);
        KafkaTaskInfo retry = (KafkaTaskInfo) renewedTasks.get(0);

        previous.getRoundCommitted().complete(true);
        Assertions.assertFalse(retry.isRoundDoomed());
        Assertions.assertEquals(Map.of(0, 10L, 1, 10L, 2, 0L), retry.getPartitionIdToOffset());
        Assertions.assertTrue(retry.getPreviousRoundCommitted().getNow(false));
    }

    // So is a round that found no data while the round before it waits to commit, which is no failure.
    @Test
    public void testARoundWithoutDataBeforeTheRoundBeforeItCommitsIsTriedAgainAfterIt() throws Exception {
        KafkaTaskInfo previous = createRunningJob("job_retry_no_data", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) previous.getJob();
        previous.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        KafkaTaskInfo task = startNextRound(job, previous, Map.of(0, 10L, 1, 10L, 2, 0L));
        // the round consumed every partition, none of which had a new message
        report(new HashMap<>(Map.of(0, 9L, 1, 9L, 2, -1L)), 0, 0);
        runRound(task);

        Assertions.assertEquals(CoordinatedRoundExecutor.NO_DATA_CONSUMED, txnState(task).getReason());
        Assertions.assertEquals(0, job.getCoordinatedRoundState().getConsecutiveFailures());
        Assertions.assertEquals(1, renewedTasks.size());
        KafkaTaskInfo retry = (KafkaTaskInfo) renewedTasks.get(0);
        Assertions.assertEquals(Map.of(0, 10L, 1, 10L, 2, 0L), retry.getPartitionIdToOffset());
        Assertions.assertSame(retry, previous.getNextRound());
    }

    // A round that aborts while the round before it waits to commit, after its own next round began, is tried again
    // after the round before it; that next round aborts with it and does not start the job over a second time.
    @Test
    public void testTheNextRoundOfARetriedRoundDoesNotStartTheJobOver() throws Exception {
        KafkaTaskInfo previous = createRunningJob("job_retry_next_began", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) previous.getJob();
        previous.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        KafkaTaskInfo task = startNextRound(job, previous, Map.of(0, 10L, 1, 10L, 2, 0L));
        task.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        task.beginTxn();
        KafkaTaskInfo next = startNextRound(job, task, Map.of(0, 20L, 1, 20L, 2, 0L));
        next.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        next.beginTxn();

        // the round timed out waiting for the round before it to commit
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(job.getDbId(), task.getTxnId(),
                "the routine load round before it did not commit in time");
        Assertions.assertEquals(1, renewedTasks.size());
        KafkaTaskInfo retry = (KafkaTaskInfo) renewedTasks.get(0);
        Assertions.assertEquals(Map.of(0, 10L, 1, 10L, 2, 0L), retry.getPartitionIdToOffset());
        Assertions.assertSame(retry, previous.getNextRound());
        Assertions.assertTrue(next.isRoundDoomed());

        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(job.getDbId(), next.getTxnId(),
                CoordinatedRoundExecutor.PREVIOUS_ROUND_ABORTED);
        Assertions.assertEquals(1, renewedTasks.size());
        List<RoutineLoadTaskInfo> tasks = Deencapsulation.getField(job, "routineLoadTaskInfoList");
        Assertions.assertEquals(List.of(previous, retry), tasks);
    }

    // A round that fails after the round that started from it began counts as a failure, so that a persistent error,
    // such as a commit that keeps failing, backs off; the next round, which aborts with it, counts as none, and the
    // job starts over after the backoff rather than the load interval.
    @Test
    public void testARoundFailingAfterItsNextRoundBeganCountsAsAFailure() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_failure_next_began", ", \"load_interval\"=\"200ms\"");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        task.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        task.beginTxn();
        KafkaTaskInfo next = startNextRound(job, task, Map.of(0, 10L, 1, 10L, 2, 0L));
        next.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        next.beginTxn();

        long beforeMs = System.currentTimeMillis();
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(job.getDbId(), task.getTxnId(),
                "failed to commit: the transaction was rejected");
        Assertions.assertEquals(1, job.getCoordinatedRoundState().getConsecutiveFailures());
        Assertions.assertEquals(1, renewedTasks.size());

        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(job.getDbId(), next.getTxnId(),
                CoordinatedRoundExecutor.PREVIOUS_ROUND_ABORTED);
        Assertions.assertEquals(1, job.getCoordinatedRoundState().getConsecutiveFailures());
        Assertions.assertEquals(1, renewedTasks.size());
        KafkaTaskInfo restart = (KafkaTaskInfo) renewedTasks.get(0);
        Assertions.assertEquals(Map.of(0, 0L, 1, 0L, 2, 0L), restart.getPartitionIdToOffset());
        Assertions.assertTrue(restart.getTimeToExecuteMs() >= beforeMs + 1000,
                (restart.getTimeToExecuteMs() - beforeMs) + " ms");
    }

    // A round that runs in the classic way counts once it is sent to a BE: the tries that find no free slot go back to
    // the queue, and neither count nor show the classic way in SHOW ROUTINE LOAD.
    @Test
    public void testAClassicRoundCountsOnceItIsSent() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_classic_counted_once", "");
        register(task);
        stopKafkaScanRangeSupport();
        AtomicInteger sent = countClassicTasks();
        MetricRepo.init();
        long classicBefore = MetricRepo.COUNTER_ROUTINE_LOAD_CLASSIC_ROUNDS.getValue();
        CoordinatedRoundState state = task.getJob().getCoordinatedRoundState();
        Map<Long, Integer> nodeTasks = routineLoadMgr.getNodeTasksNum();
        Map<Long, Integer> freeNodeTasks = new HashMap<>(nodeTasks);
        for (long nodeId : new ArrayList<>(nodeTasks.keySet())) {
            nodeTasks.put(nodeId, Config.max_routine_load_task_num_per_be);
        }
        RoutineLoadTaskScheduler scheduler = new RoutineLoadTaskScheduler(routineLoadMgr);
        scheduler.scheduleOneTask(task);
        scheduler.scheduleOneTask(task);
        Assertions.assertEquals(0, sent.get());
        Assertions.assertEquals(classicBefore, MetricRepo.COUNTER_ROUTINE_LOAD_CLASSIC_ROUNDS.getValue().longValue());
        Assertions.assertNull(state.getLastExecutionPath());
        Assertions.assertNull(task.getExecutionPath());

        nodeTasks.putAll(freeNodeTasks);
        scheduler.scheduleOneTask(task);
        Assertions.assertEquals(1, sent.get());
        Assertions.assertEquals(classicBefore + 1,
                MetricRepo.COUNTER_ROUTINE_LOAD_CLASSIC_ROUNDS.getValue().longValue());
        Assertions.assertEquals(RoutineLoadExecutionMode.CLASSIC, state.getLastExecutionPath());
        Assertions.assertEquals(RoutineLoadExecutionMode.CLASSIC, task.getExecutionPath());
    }

    // In shared-data mode a round takes only the nodes of its CN group: the scheduler places its scan ranges on the
    // nodes of that group alone, while the slots of the warehouse cover all of its CN groups.
    @Test
    public void testARoundTakesOnlyTheNodesOfItsCnGroup() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_cn_group", "");
        ComputeNode node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackends().get(0);
        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return true;
            }
        };
        // the only node is in another CN group of the warehouse than the round
        Deencapsulation.setField(task, "computeResource",
                CNGroupResource.of(node.getWarehouseId(), node.getWorkerGroupId() + 1));
        CoordinatedRoundExecutor elsewhere = new CoordinatedRoundExecutor(task, routineLoadMgr);
        Assertions.assertFalse(elsewhere.canRunCoordinated());
        Assertions.assertFalse(elsewhere.allocateInstances());
        Assertions.assertEquals(0, usedSlots());

        Deencapsulation.setField(task, "computeResource",
                CNGroupResource.of(node.getWarehouseId(), node.getWorkerGroupId()));
        CoordinatedRoundExecutor round = new CoordinatedRoundExecutor(task, routineLoadMgr);
        Assertions.assertTrue(round.canRunCoordinated());
        Assertions.assertTrue(round.allocateInstances());
        Assertions.assertEquals(Set.of(node.getId()), new HashSet<>(task.getInstanceNodeIds()));
        round.releaseInstances();
    }

    // A round plans in the warehouse and on the CN group of its task: the query queue admits the round by the warehouse
    // of the context that the planner and the coordinator read, and the sink's parallelism follows it.
    @Test
    public void testARoundPlansInTheWarehouseAndCnGroupOfItsTask() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_round_warehouse", "");
        Assertions.assertTrue(planRound(task));
        Assertions.assertSame(task.getComputeResource(),
                Deencapsulation.getField(planner.get().getContext(), "computeResource"));

        // In shared-data mode the context takes the task's warehouse too, before the compute resource: setting the
        // warehouse afterwards would drop the compute resource.
        ComputeNode node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackends().get(0);
        ComputeResource cnGroup = CNGroupResource.of(node.getWarehouseId(), node.getWorkerGroupId());
        Deencapsulation.setField(task, "computeResource", cnGroup);
        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return true;
            }
        };
        List<String> calls = new ArrayList<>();
        new MockUp<ConnectContext>() {
            @Mock
            public void setCurrentWarehouseId(long warehouseId) {
                calls.add("warehouse " + warehouseId);
            }

            @Mock
            public void setCurrentComputeResource(Invocation invocation, ComputeResource computeResource) {
                calls.add("compute resource");
                invocation.proceed();
            }
        };
        CoordinatedRoundExecutor round = new CoordinatedRoundExecutor(task, routineLoadMgr);
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
        Deencapsulation.setField(round, "db", db);
        Deencapsulation.setField(round, "table",
                GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "t1"));
        ConnectContext context = Deencapsulation.invoke(round, "createConnectContext",
                StreamLoadInfo.fromRoutineLoadJob(task.getJob()));
        Assertions.assertEquals(List.of("warehouse " + node.getWarehouseId(), "compute resource"), calls);
        Assertions.assertSame(cnGroup, Deencapsulation.getField(context, "computeResource"));
    }

    // A round plans under the id of its job, which no LoadMgr job has, as both come from one id sequence: the
    // coordinator reports the progress of the load to the LoadMgr job of that id, and a txn id may be the id of one.
    @Test
    public void testARoundPlansUnderTheIdOfItsJob() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_round_load_job_id", "");
        Assertions.assertTrue(planRound(task));
        Assertions.assertEquals(task.getJob().getId(), planner.get().getLoadJobId());
    }

    // Whether the cached latest offsets are beyond the progress of a partition that the job consumes.
    @Test
    public void testWhetherTheSourceHasMoreThanTheProgress() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_more_data", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        // the progress is at offset 0 of every partition, and partitions 0 and 1 hold 10 messages
        Assertions.assertTrue(job.hasMoreDataToConsume());
        KafkaProgress progress = (KafkaProgress) job.getProgress();
        progress.addPartitionOffset(Pair.create(0, 10L));
        progress.addPartitionOffset(Pair.create(1, 10L));
        Assertions.assertFalse(job.hasMoreDataToConsume());
        // a partition the job does not consume does not count
        progress.addPartitionOffset(Pair.create(3, 0L));
        job.setPartitionOffset(3, 5);
        Assertions.assertFalse(job.hasMoreDataToConsume());
        job.setPartitionOffset(1, 11);
        Assertions.assertTrue(job.hasMoreDataToConsume());
    }

    // A round whose next round started once its data was written does not ask in its commit whether the source has
    // more: only a commit that creates the next round needs to know, and the commit holds the table lock.
    @Test
    public void testTheCommitOfARoundWhoseNextRoundStartedDoesNotAskTheSource() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_commit_no_lag_check", "");
        AtomicInteger asked = new AtomicInteger();
        new MockUp<KafkaRoutineLoadJob>() {
            @Mock
            boolean hasMoreDataToConsume(Invocation invocation) {
                asked.incrementAndGet();
                return invocation.proceed();
            }
        };
        // every partition was at its end, so only the cached latest offsets could tell that the source has more
        report(new HashMap<>(Map.of(0, 9L, 1, 9L)), 0, 0, true);
        runRound(task);

        Assertions.assertEquals(TransactionStatus.COMMITTED, txnState(task).getTransactionStatus());
        Assertions.assertNotNull(task.getNextRound());
        Assertions.assertEquals(0, asked.get());
    }

    // The BE of a task that ran in the classic way after coordinated rounds commits the task's consumer group offsets
    // itself once its txn committed: a round before it whose offsets reach the committer only later does not move the
    // group back past them, and what that round still commits goes through the node of the round rather than the
    // task's BE, which may be of a version without the commit request.
    @Test
    public void testARoundBeforeAClassicTaskDoesNotMoveTheGroupBackPastIt() throws Exception {
        GlobalStateMgr.getCurrentState().getRoutineLoadMgr().updateBeTaskSlot();
        KafkaTaskInfo task = createRunningJob("job_classic_group_offsets", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        job.markCoordinatedRoundStarted();
        long taskBeId = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackends().get(0).getId();
        task.setBeId(taskBeId);
        // The task ran in the classic way, and its BE commits its txn with what it consumed of partitions 0 and 1: an
        // empty load that moved the offsets, which commits without tablet commit infos.
        task.beginTxn();
        TKafkaRLTaskProgress progress = new TKafkaRLTaskProgress();
        progress.setPartitionCmtOffset(new HashMap<>(Map.of(0, 9L, 1, 4L)));
        progress.setPartitionCmtOffsetTimestamp(new HashMap<>());
        TRLTaskTxnCommitAttachment attachment = new TRLTaskTxnCommitAttachment();
        attachment.setLoadSourceType(TLoadSourceType.KAFKA);
        attachment.setId(new TUniqueId(task.getId().getMostSignificantBits(), task.getId().getLeastSignificantBits()));
        attachment.setJobId(job.getId());
        attachment.setKafkaRLTaskProgress(progress);
        attachment.setLoadedRows(0);
        attachment.setFilteredRows(0);
        attachment.setUnselectedRows(0);
        attachment.setLoadedBytes(0);
        attachment.setReceivedBytes(0);
        attachment.setLoadCostMs(1);
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(job.getDbId());
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().retryCommitOnRateLimitExceeded(db, task.getTxnId(),
                List.of(), List.of(), new RLTaskTxnCommitAttachment(attachment), 10000);
        Assertions.assertEquals(TransactionStatus.COMMITTED, txnState(task).getTransactionStatus());

        // the offsets of a coordinated round before it reach the committer only now
        ConsumerGroupOffsetCommitter.Source source = new ConsumerGroupOffsetCommitter.Source(job.getBrokerList(),
                job.getTopic(), job.snapshotConvertedCustomProperties());
        job.getConsumerGroupOffsetCommitter().offer(job.getName(), source, task.getTxnId() - 1,
                Map.of(0, 5L, 2, 3L), 1L, task.getComputeResource());
        // only that of partition 2, which the task did not consume, goes to the group, through the node of the round
        Assertions.assertEquals(List.of(Map.of(2, 3L)), committedConsumerOffsets);
        Assertions.assertNotEquals(1L, taskBeId);
        Assertions.assertEquals(List.of(1L), committedConsumerNodes);
    }

    // A round counts in load_finished when its txn commits, as a load that FE commits does: a committed round becomes
    // visible, also when its job stops before that and no longer hears of the txn.
    @Test
    public void testACommittedRoundCountsAsAFinishedLoad() throws Exception {
        MetricRepo.init();
        KafkaTaskInfo task = createRunningJob("job_load_finished", "");
        long finishedBefore = MetricRepo.COUNTER_LOAD_FINISHED.getValue();
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);
        runRound(task);
        TransactionState state = txnState(task);
        Assertions.assertEquals(TransactionStatus.COMMITTED, state.getTransactionStatus());
        Assertions.assertEquals(finishedBefore + 1, MetricRepo.COUNTER_LOAD_FINISHED.getValue().longValue());

        // the job stops before the round becomes visible, and the publish does not count it again
        task.getJob().updateState(RoutineLoadJob.JobState.STOPPED,
                new ErrorReason(InternalErrorCode.MANUAL_STOP_ERR, "stopped by the test"));
        task.getJob().afterVisible(state);
        Assertions.assertEquals(finishedBefore + 1, MetricRepo.COUNTER_LOAD_FINISHED.getValue().longValue());
    }

    // An abort of a round's txn can meet the stop of the round's job, which leaves the callbacks of the txns after the
    // txn manager looked it up for the abort. beforeAborted keeps the job lock all the same: the txn manager then finds
    // the job gone and releases the lock with onStateTransformAbandoned instead of afterAborted.
    @Test
    public void testAnAbortThatMeetsTheStopOfItsJobKeepsTheJobLockForTheTxnManager() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_abort_meets_stop", "");
        RoutineLoadJob job = task.getJob();
        task.beginTxn();
        TransactionState state = txnState(task);
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().removeCallback(job.getId());

        job.beforeAborted(state);
        Assertions.assertTrue(job.lock.isWriteLockedByCurrentThread());
        Assertions.assertDoesNotThrow(() -> job.onStateTransformAbandoned(state, TransactionStatus.ABORTED));
        Assertions.assertFalse(job.lock.isWriteLocked());
    }

    // takes the slots of the round, begins its txn and plans it, as the scheduler does, then gives the slots back
    private boolean planRound(KafkaTaskInfo task) throws Exception {
        CoordinatedRoundExecutor round = new CoordinatedRoundExecutor(task, routineLoadMgr);
        Assertions.assertTrue(round.allocateInstances());
        task.beginTxn();
        try {
            return round.plan();
        } finally {
            round.releaseInstances();
        }
    }

    // A round checks the merge condition of its job against the columns it loads, as a classic task does: a condition
    // column left out of the columns of a partial update, or dropped since the job was created, fails the plan, and
    // the round falls back to the classic way, which pauses the job with the same error.
    @Test
    public void testARoundChecksTheMergeConditionAgainstTheColumnsItLoads() throws Exception {
        String properties = ", \"merge_condition\"=\"ver\", \"partial_update\"=\"true\"";
        KafkaTaskInfo missing = createRunningJob("job_merge_condition_missing", "t_pk", " COLUMNS(k1, v1)",
                properties);
        Assertions.assertFalse(planRound(missing));

        KafkaTaskInfo loaded = createRunningJob("job_merge_condition_loaded", "t_pk", " COLUMNS(k1, v1, ver)",
                properties);
        Assertions.assertTrue(planRound(loaded));
    }

    // whether the sink of the last planned round creates the partitions its rows need
    private boolean plannedSinkCreatesPartitions() {
        for (PlanFragment fragment : planner.get().getFragments()) {
            if (fragment.getSink() instanceof OlapTableSink) {
                return Deencapsulation.getField(fragment.getSink(), "enableAutomaticPartition");
            }
        }
        Assertions.fail("the round has no OlapTableSink");
        return false;
    }

    // A round of a job that names partitions keeps automatic partition creation off, as a classic task does: the rows
    // outside the named partitions are filtered instead of creating partitions or landing in others.
    @Test
    public void testARoundIntoNamedPartitionsCreatesNoPartition() throws Exception {
        KafkaTaskInfo named = createRunningJob("job_named_partitions", "t_auto", " PARTITION(p1_1)", "");
        Assertions.assertTrue(planRound(named));
        Assertions.assertFalse(plannedSinkCreatesPartitions());

        KafkaTaskInfo unnamed = createRunningJob("job_unnamed_partitions", "t_auto", "", "");
        Assertions.assertTrue(planRound(unnamed));
        Assertions.assertTrue(plannedSinkCreatesPartitions());
    }

    // A round that wrote its data and then failed the filter ratio passes the tablets it wrote to its abort, so that
    // their nodes delete what it wrote, as the rollback of a classic task does.
    @Test
    public void testAnAbortedRoundPassesTheTabletsItWrote() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_abort_tablets", ", \"max_filter_ratio\"=\"0.1\"");
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 5, 5);
        when(coordinator.getCommitInfos()).thenReturn(Lists.newArrayList(new TTabletCommitInfo(10L, 20L)));
        Map<Long, List<TabletCommitInfo>> abortedTablets = new HashMap<>();
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public void abortTransaction(Invocation invocation, long dbId, long transactionId, String reason,
                                         List<TabletCommitInfo> finishedTablets, List<TabletFailInfo> failedTablets,
                                         TxnCommitAttachment txnCommitAttachment) {
                abortedTablets.put(transactionId, finishedTablets);
                invocation.proceed();
            }
        };
        runRound(task);

        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        List<TabletCommitInfo> tablets = abortedTablets.get(task.getTxnId());
        Assertions.assertNotNull(tablets);
        Assertions.assertEquals(List.of(10L), tablets.stream().map(TabletCommitInfo::getTabletId).toList());
    }

    // A written round keeps the tablets it wrote on its transaction, so that an abort that passes none, as by the
    // transaction manager when the transaction times out while the round waits for the round before it to commit, still
    // has their nodes delete what the round wrote: the abort takes the tablets the transaction keeps.
    @Test
    public void testAWrittenRoundKeepsItsTabletsOnItsTxnForAnAbortWithoutThem() throws Exception {
        KafkaTaskInfo previous = createRunningJob("job_tablets_on_txn", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) previous.getJob();
        previous.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);
        KafkaTaskInfo task = startNextRound(job, previous, Map.of(0, 0L, 1, 0L, 2, 0L));
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);
        when(coordinator.getCommitInfos()).thenReturn(Lists.newArrayList(new TTabletCommitInfo(10L, 20L)));
        runRound(task);
        Assertions.assertEquals(TransactionStatus.PREPARE, txnState(task).getTransactionStatus());
        Assertions.assertEquals(List.of(10L), keptTablets(task));

        // the abort of the transaction manager when the transaction times out, which passes no tablets
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getDatabaseTransactionMgr(job.getDbId())
                .abortTransaction(task.getTxnId(), DatabaseTransactionMgr.TXN_TIMEOUT_BY_MANAGER, null);
        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        Assertions.assertEquals(List.of(10L), keptTablets(task));

        // the round before it ends, and the waiting round finishes on its already aborted transaction
        previous.getRoundCommitted().complete(false);
        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        Assertions.assertEquals(DatabaseTransactionMgr.TXN_TIMEOUT_BY_MANAGER, txnState(task).getReason());
    }

    // the ids of the tablets that the transaction of the round keeps
    private List<Long> keptTablets(KafkaTaskInfo task) {
        Set<TabletCommitInfo> tablets = txnState(task).getTabletCommitInfos();
        return tablets == null ? List.of() : tablets.stream().map(TabletCommitInfo::getTabletId).toList();
    }

    // A round whose work after its data is written fails before the commit aborts its txn at once, rather than leave
    // it to time out.
    @Test
    public void testARoundThatFailsAfterItsDataIsWrittenAbortsItsTxn() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_fails_after_written", "");
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);
        new MockUp<RoutineLoadJob>() {
            @Mock
            public void onCoordinatedRoundWritten(RoutineLoadTaskInfo round, Map<Integer, Long> nextOffsets) {
                throw new IllegalStateException("injected failure after the data was written");
            }
        };
        runRound(task);

        Assertions.assertEquals(TransactionStatus.ABORTED, txnState(task).getTransactionStatus());
        Assertions.assertTrue(txnState(task).getReason().contains("injected failure"), txnState(task).getReason());
    }

    // A round queries and commits to the source its scan ranges were built from: an ALTER of the paused job may change
    // the brokers or the group while the round finishes.
    @Test
    public void testARoundCommitsItsOffsetsToTheSourceItConsumed() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_source_snapshot", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        Map<String, String> customProperties = Deencapsulation.getField(job, "customProperties");
        customProperties.put("group.id", "group_before_alter");
        job.convertCustomProperties(true);
        report(new HashMap<>(Map.of(0, 9L, 1, 4L)), 0, 0);
        CoordinatedRoundExecutor round = new CoordinatedRoundExecutor(task, routineLoadMgr);
        Assertions.assertTrue(round.allocateInstances());
        task.beginTxn();
        Assertions.assertTrue(round.plan());
        task.setExecutionPath(RoutineLoadExecutionMode.COORDINATED);

        // what ALTER ROUTINE LOAD ... FROM KAFKA ("kafka_broker_list" = ..., "property.group.id" = ...) changes
        Deencapsulation.setField(job, "brokerList", "127.0.0.2:9092");
        customProperties.put("group.id", "group_after_alter");
        job.convertCustomProperties(true);
        round.execute();

        Assertions.assertEquals(TransactionStatus.COMMITTED, txnState(task).getTransactionStatus());
        Assertions.assertEquals(List.of(Map.of(0, 9L, 1, 4L)), committedConsumerOffsets);
        Assertions.assertEquals(List.of("127.0.0.1:9092"), committedConsumerBrokers);
        Assertions.assertEquals("group_before_alter", committedConsumerProperties.get(0).get("group.id"));
    }

    // While the query of an earlier round of the job still runs, a round does not ask the source: with a slow source a
    // query for every round would hold a thread for every round. That round cannot tell whether the job caught up, as
    // when a query fails. Once a query ran, the round after it asks again.
    @Test
    public void testARoundDoesNotAskTheSourceWhileAnEarlierQueryRuns() throws Exception {
        AtomicInteger queries = new AtomicInteger();
        new MockUp<KafkaUtil>() {
            @Mock
            public Map<Integer, Long> getLatestOffsets(String brokerList, String topic,
                                                       ImmutableMap<String, String> properties,
                                                       List<Integer> partitions, ComputeResource computeResource) {
                queries.incrementAndGet();
                return new HashMap<>(Map.of(0, 10L, 1, 10L));
            }
        };
        KafkaTaskInfo task = createRunningJob("job_one_query", "");
        KafkaRoutineLoadJob job = (KafkaRoutineLoadJob) task.getJob();
        // the round stopped on its limits before the end of its partitions; an empty load that moved the offsets commits
        report(new HashMap<>(Map.of(0, 4L, 1, 4L)), 0, 0, false);
        Assertions.assertTrue(job.tryStartLatestOffsetsQuery());
        runRound(task);
        Assertions.assertEquals(TransactionStatus.COMMITTED, txnState(task).getTransactionStatus());
        Assertions.assertEquals(0, queries.get());
        Assertions.assertNull(task.getCaughtUpAfterRound());
        job.endLatestOffsetsQuery();

        KafkaTaskInfo next = createRunningJob("job_one_query_next", "");
        report(new HashMap<>(Map.of(0, 4L, 1, 4L)), 0, 0, false);
        runRound(next);
        Assertions.assertEquals(1, queries.get());
        Assertions.assertTrue(((KafkaRoutineLoadJob) next.getJob()).tryStartLatestOffsetsQuery());
    }

    private static double slowdownFactor(CoordinatedRoundExecutor round, Set<Long> partitionIds) throws Exception {
        Method method = CoordinatedRoundExecutor.class.getDeclaredMethod("getSlowdownFactor", Set.class);
        method.setAccessible(true);
        return (Double) method.invoke(round, partitionIds);
    }

    // Under the ingestion slowdown a round sizes itself by the compaction scores of the partitions the last committed
    // round wrote, as the commit rate limiter delays a commit by the partitions it writes alone; by those of all of the
    // table's partitions only until a round of the job committed; and not at all while the slowdown delays no commit.
    @Test
    public void testTheSlowdownCountsThePartitionsTheRoundsWrite() throws Exception {
        KafkaTaskInfo task = createRunningJob("job_slowdown_partitions", "");
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(DB, "t1");
        // a partition of the table with a high score, and the one the rounds wrote, with a low score
        long hot = table.getPhysicalPartitions().iterator().next().getId();
        long written = hot + 1000000;
        CoordinatedRoundExecutor round = new CoordinatedRoundExecutor(task, routineLoadMgr);
        Deencapsulation.setField(round, "db", db);
        Deencapsulation.setField(round, "table", table);
        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return true;
            }
        };
        AtomicInteger lookups = new AtomicInteger();
        new MockUp<CompactionMgr>() {
            @Mock
            public PartitionStatistics getStatistics(PartitionIdentifier identifier) {
                lookups.incrementAndGet();
                double score = identifier.getPartitionId() == hot ? 300 : 50;
                PartitionStatistics statistics = new PartitionStatistics(identifier);
                statistics.setCompactionScore(new Quantiles(score, score, score));
                return statistics;
            }
        };
        TransactionState txnState = new TransactionState();
        TableCommitInfo tableCommitInfo = new TableCommitInfo(table.getId());
        tableCommitInfo.addPartitionCommitInfo(new PartitionCommitInfo(written, 2, 0));
        txnState.putIdToTableCommitInfo(table.getId(), tableCommitInfo);
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return txnState;
            }
        };
        boolean savedSlowdown = Config.lake_enable_ingest_slowdown;
        Config.lake_enable_ingest_slowdown = true;
        try {
            double hotFactor = CommitRateLimiter.commitDelayFactor(300);
            Assertions.assertTrue(hotFactor > 0);
            Assertions.assertEquals(0, slowdownFactor(round, Set.of(written)), 0);
            Assertions.assertEquals(hotFactor, slowdownFactor(round, Set.of(hot)), 1e-9);
            // until a round of the job committed, all partitions of the table count
            Assertions.assertEquals(hotFactor, slowdownFactor(round, Set.of()), 1e-9);

            // the commit of a round remembers the partitions its txn wrote; one that did not commit keeps them
            CoordinatedRoundState state = task.getJob().getCoordinatedRoundState();
            Method remember = CoordinatedRoundExecutor.class.getDeclaredMethod("rememberSlowdownFactor", long.class,
                    boolean.class);
            remember.setAccessible(true);
            remember.invoke(round, 1L, true);
            Assertions.assertEquals(Set.of(written), state.getWrittenPartitionIds());
            remember.invoke(round, 2L, false);
            Assertions.assertEquals(Set.of(written), state.getWrittenPartitionIds());

            Config.lake_enable_ingest_slowdown = false;
            lookups.set(0);
            Assertions.assertEquals(0, slowdownFactor(round, Set.of(hot)), 0);
            Assertions.assertEquals(0, lookups.get());
        } finally {
            Config.lake_enable_ingest_slowdown = savedSlowdown;
        }
    }

    // StarRocks has no compute resource of a CN group, so this stands in for one: unlike
    // WarehouseManager.DEFAULT_RESOURCE, it names a fixed CN group (worker group) of a warehouse, and two
    // resources of the same warehouse and CN group are equal.
    private static final class CNGroupResource implements ComputeResource {
        private final long warehouseId;
        private final long cnGroupId;

        private CNGroupResource(long warehouseId, long cnGroupId) {
            this.warehouseId = warehouseId;
            this.cnGroupId = cnGroupId;
        }

        static CNGroupResource of(long warehouseId, long cnGroupId) {
            return new CNGroupResource(warehouseId, cnGroupId);
        }

        @Override
        public long getWarehouseId() {
            return warehouseId;
        }

        @Override
        public long getWorkerGroupId() {
            return cnGroupId;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof CNGroupResource)) {
                return false;
            }
            CNGroupResource other = (CNGroupResource) obj;
            return warehouseId == other.warehouseId && cnGroupId == other.cnGroupId;
        }

        @Override
        public int hashCode() {
            return Objects.hash(warehouseId, cnGroupId);
        }

        @Override
        public String toString() {
            return "{warehouseId=" + warehouseId + ", cnGroupId=" + cnGroupId + "}";
        }
    }
}
