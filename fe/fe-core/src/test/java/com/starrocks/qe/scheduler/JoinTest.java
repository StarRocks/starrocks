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

package com.starrocks.qe.scheduler;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.load.loadv2.LoadJob;
import com.starrocks.planner.RuntimeFilterDescription;
import com.starrocks.planner.TableFunctionTableSink;
import com.starrocks.proto.PCancelPlanFragmentRequest;
import com.starrocks.proto.PCancelPlanFragmentResult;
import com.starrocks.proto.PExecPlanFragmentResult;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SimpleScheduler;
import com.starrocks.qe.scheduler.dag.ExecutionFragment;
import com.starrocks.qe.scheduler.dag.FragmentInstanceExecState;
import com.starrocks.rpc.ConfigurableSerDesFactory;
import com.starrocks.rpc.PExecPlanFragmentRequest;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.system.ComputeNode;
import com.starrocks.task.LoadEtlTask;
import com.starrocks.thrift.FrontendServiceVersion;
import com.starrocks.thrift.TDataSinkType;
import com.starrocks.thrift.TExecPlanFragmentParams;
import com.starrocks.thrift.TReportExecStatusParams;
import com.starrocks.thrift.TSinkCommitInfo;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TTabletCommitInfo;
import com.starrocks.thrift.TTabletFailInfo;
import com.starrocks.thrift.TUniqueId;
import mockit.Mock;
import mockit.MockUp;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TException;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static com.starrocks.utframe.MockedBackend.MockPBackendService;

public class JoinTest extends SchedulerTestBase {

    @Test
    public void testLayoutOfEachRuntimeFilterOfShuffleJoin() throws Exception {
        String sql = "select count(*) from lineitem t1 join [shuffle] lineitem t2 " +
                "on t1.L_PARTKEY = t2.L_PARTKEY and t1.L_SUPPKEY = t2.L_SUPPKEY";
        SessionVariable sv = connectContext.getSessionVariable();
        long prevProbeMinSize = sv.getGlobalRuntimeFilterProbeMinSize();
        sv.setGlobalRuntimeFilterProbeMinSize(0);
        try {
            DefaultCoordinator scheduler = startScheduling(sql);
            List<ExecutionFragment> builders = scheduler.getExecutionDAG().getFragmentsInPreorder().stream()
                    .filter(f -> f.getPlanFragment().getBuildRuntimeFilters().size() > 1)
                    .collect(Collectors.toList());
            Assertions.assertEquals(1, builders.size());
            ExecutionFragment builder = builders.get(0);
            Assertions.assertTrue(builder.getInstances().size() > 1);
            for (RuntimeFilterDescription rf : builder.getPlanFragment().getBuildRuntimeFilters().values()) {
                Assertions.assertEquals(builder.getInstances().size(), rf.toThrift().getLayout().getNum_instances());
            }
        } finally {
            sv.setGlobalRuntimeFilterProbeMinSize(prevProbeMinSize);
        }
    }

    @Disabled
    @Test
    public void testCancelAtJoining() throws Exception {
        String sql = "insert into lineitem select * from lineitem";
        DefaultCoordinator scheduler = startScheduling(sql);

        AtomicBoolean joinFinished = new AtomicBoolean(false);
        Thread joinThread = new Thread(() -> joinFinished.set(scheduler.join(300)));
        joinThread.start();

        scheduler.cancel("Cancel by test");
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(joinFinished::get);

        Assertions.assertTrue(scheduler.isDone());
        Assertions.assertTrue(scheduler.checkBackendState());
        Assertions.assertTrue(scheduler.getExecStatus().isCancelled());
    }

    @Test
    public void testBackendBecomeDeadAtJoining() throws Exception {
        String sql = "insert into lineitem select * from lineitem";
        DefaultCoordinator scheduler = startScheduling(sql);

        AtomicBoolean joinFinished = new AtomicBoolean(false);
        Thread joinThread = new Thread(() -> joinFinished.set(scheduler.join(300)));
        joinThread.start();

        new MockUp<ComputeNode>() {
            @Mock
            public long getLastMissingHeartbeatTime() {
                return 10L;
            }
        };
        Awaitility.await().atMost(7, TimeUnit.SECONDS).until(joinFinished::get);

        Assertions.assertFalse(scheduler.isDone());
        Assertions.assertFalse(scheduler.checkBackendState());
        Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, scheduler.getExecStatus().getErrorCode());
    }

    @Disabled
    @Test
    public void testReportFailedExecutionAtJoining() throws Exception {
        String sql = "insert into lineitem select * from lineitem";
        DefaultCoordinator scheduler = startScheduling(sql);

        AtomicBoolean joinFinished = new AtomicBoolean(false);
        Thread joinThread = new Thread(() -> joinFinished.set(scheduler.join(300)));
        joinThread.start();

        scheduler.getExecutionDAG().getExecutionIndexesInJob().forEach(indexInJob -> {
            TReportExecStatusParams request = new TReportExecStatusParams(FrontendServiceVersion.V1);
            request.setBackend_num(indexInJob);
            request.setDone(true);
            request.setStatus(new TStatus(TStatusCode.INTERNAL_ERROR));

            scheduler.updateFragmentExecStatus(request);
        });

        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(joinFinished::get);

        Assertions.assertTrue(scheduler.isDone());
        Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, scheduler.getExecStatus().getErrorCode());
    }

    @Test
    public void testJoinFinishSuccessfully() throws Exception {
        String sql = "insert into lineitem select * from lineitem";
        DefaultCoordinator scheduler = startScheduling(sql);

        AtomicBoolean joinFinished = new AtomicBoolean(false);
        Thread joinThread = new Thread(() -> joinFinished.set(scheduler.join(300)));
        joinThread.start();

        // Receive non-EOS updateFragmentExecStatus for each Execution.
        scheduler.getExecutionDAG().getExecutionIndexesInJob().forEach(indexInJob -> {
            TReportExecStatusParams request = new TReportExecStatusParams(FrontendServiceVersion.V1);
            request.setBackend_num(indexInJob);
            request.setDone(false);
            request.setStatus(new TStatus(TStatusCode.OK));

            scheduler.updateFragmentExecStatus(request);
        });
        for (FragmentInstanceExecState execution : scheduler.getExecutionDAG().getExecutions()) {
            Assertions.assertFalse(execution.isFinished());
        }
        Assertions.assertFalse(joinFinished.get());

        // Receive duplicated EOS updateFragmentExecStatus for each Execution.
        final List<String> deltaUrls = Lists.newArrayList();
        final Map<String, Long> loadCounters = Maps.newHashMap();
        String trackingUrl = "track_url";
        final List<String> exportFiles = Lists.newArrayList();
        final List<TTabletCommitInfo> commitInfos = Lists.newArrayList();
        final List<TTabletFailInfo> failInfos = Lists.newArrayList();
        final Set<String> rejectedRecordPaths = Sets.newHashSet();
        final List<TSinkCommitInfo> sinkCommitInfos = Lists.newArrayList();
        for (int i = 0; i < 2; i++) {
            final int finalIndex = i;
            scheduler.getExecutionDAG().getExecutions().forEach(execution -> {
                int indexInJob = execution.getIndexInJob();

                TReportExecStatusParams request = new TReportExecStatusParams(FrontendServiceVersion.V1);

                request.setBackend_num(indexInJob)
                        .setDone(true)
                        .setStatus(new TStatus(TStatusCode.OK))
                        .setFragment_instance_id(execution.getInstanceId());

                String deltaUrl = "delta_url-" + indexInJob + "-" + finalIndex;
                request.setDelta_urls(Collections.singletonList(deltaUrl));

                request.setTracking_url(trackingUrl);

                String exportFile = "export_file-" + indexInJob + "-" + finalIndex;
                request.setExport_files(Collections.singletonList(exportFile));

                TTabletCommitInfo commitInfo = new TTabletCommitInfo(indexInJob, indexInJob);
                request.setCommitInfos(Collections.singletonList(commitInfo));

                TTabletFailInfo failInfo = new TTabletFailInfo();
                request.setFailInfos(Collections.singletonList(failInfo));

                String rejectedRecordPath = "rejectedRecordPath-" + indexInJob + "-" + finalIndex;
                request.setRejected_record_path(rejectedRecordPath);

                TSinkCommitInfo sinkCommitInfo = new TSinkCommitInfo();
                request.setSink_commit_infos(Collections.singletonList(sinkCommitInfo));

                Map<String, String> currLoadCounters = ImmutableMap.of(
                        LoadEtlTask.DPP_NORMAL_ALL, String.valueOf(finalIndex + 10),
                        LoadEtlTask.DPP_ABNORMAL_ALL, String.valueOf(finalIndex + 20),
                        LoadJob.UNSELECTED_ROWS, String.valueOf(finalIndex + 30),
                        LoadJob.LOADED_BYTES, String.valueOf(finalIndex + 40)
                );
                request.setLoad_counters(currLoadCounters);

                if (finalIndex == 0) {
                    deltaUrls.add(deltaUrl);
                    exportFiles.add(exportFile);
                    commitInfos.add(commitInfo);
                    failInfos.add(failInfo);
                    rejectedRecordPaths.add(execution.getAddress().getHostname() + ":" + rejectedRecordPath);
                    sinkCommitInfos.add(sinkCommitInfo);

                    currLoadCounters.forEach((key, value) -> {
                        long longValue = Long.parseLong(value);
                        loadCounters.compute(key, (k, v) -> v == null ? longValue : v + longValue);
                    });
                }

                scheduler.updateFragmentExecStatus(request);
            });
        }
        for (FragmentInstanceExecState execution : scheduler.getExecutionDAG().getExecutions()) {
            Assertions.assertTrue(execution.isFinished());
        }

        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(joinFinished::get);

        Assertions.assertTrue(scheduler.isDone());
        Assertions.assertTrue(scheduler.getExecStatus().ok());

        // Check updateLoadInformation.
        Assertions.assertEquals(deltaUrls, scheduler.getDeltaUrls());
        Assertions.assertEquals(trackingUrl, scheduler.getTrackingUrl());
        Assertions.assertEquals(exportFiles, scheduler.getExportFiles());
        Assertions.assertEquals(commitInfos, scheduler.getCommitInfos());
        Assertions.assertEquals(failInfos, scheduler.getFailInfos());
        Assertions.assertEquals(new ArrayList<>(rejectedRecordPaths), scheduler.getRejectedRecordPaths());
        Assertions.assertEquals(sinkCommitInfos, scheduler.getSinkCommitInfos());

        Map<String, String> stringLoadCounters = loadCounters.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, entry -> String.valueOf(entry.getValue())));
        Assertions.assertEquals(stringLoadCounters, scheduler.getLoadCounters());
    }

    @Test
    public void testProfileWaitAfterCancelUsesProfileTimeout() throws Exception {
        String sql = "insert into lineitem select * from lineitem";
        DefaultCoordinator scheduler = startScheduling(sql);

        int savedProfileTimeout = connectContext.getSessionVariable().getProfileTimeout();
        boolean savedEnableProfile = connectContext.getSessionVariable().isEnableProfile();
        try {
            // With the profile enabled the cancel path deliberately keeps the latch held so it can still
            // collect the profile of the fragments that failed.
            connectContext.getSessionVariable().setEnableProfile(true);
            setProfileTimeout(0);

            scheduler.cancel("Cancel by test");
            Assertions.assertFalse(scheduler.isDone());
            Assertions.assertTrue(scheduler.join(300));
            Assertions.assertTrue(scheduler.isDone());
            Assertions.assertTrue(scheduler.getExecStatus().isCancelled());
        } finally {
            setProfileTimeout(savedProfileTimeout);
            connectContext.getSessionVariable().setEnableProfile(savedEnableProfile);
        }
    }

    private void setProfileTimeout(int timeoutSecond) throws Exception {
        GlobalStateMgr.getCurrentState().getVariableMgr().setSystemVariable(
                connectContext.getSessionVariable(),
                new SystemVariable(SessionVariable.PROFILE_TIMEOUT, new IntLiteral(timeoutSecond)), true);
    }

    @Test
    public void testSummarizeUnreportedInstances() throws Exception {
        String sql = "insert into lineitem select * from lineitem";
        DefaultCoordinator scheduler = startScheduling(sql);

        // Nothing has reported yet, so every deployed instance is still pending.
        DefaultCoordinator.UnreportedInstanceSummary summary = scheduler.summarizeUnreportedInstances();
        Assertions.assertEquals(scheduler.getExecutionDAG().getExecutions().size(), summary.total());

        // Each entry must name the worker that owns the instance, that is what makes the log actionable.
        Set<String> expectedWorkers = scheduler.getExecutionDAG().getExecutions().stream()
                .map(execState -> String.valueOf(execState.getWorker().getId()))
                .collect(Collectors.toSet());
        for (String description : summary.sample()) {
            int at = description.indexOf('@');
            int stateStart = description.indexOf('(');
            Assertions.assertTrue(at > 0 && stateStart > at, description);
            Assertions.assertTrue(expectedWorkers.contains(description.substring(at + 1, stateStart)), description);
        }

        // The per-worker breakdown is what the log leans on when the fan-out is too wide to name, so it
        // must account for every pending instance.
        Assertions.assertEquals(summary.total(),
                summary.pendingPerWorker().values().stream().mapToLong(Long::longValue).sum());
        Assertions.assertTrue(expectedWorkers.containsAll(
                summary.pendingPerWorker().keySet().stream().map(String::valueOf).collect(Collectors.toSet())));

        // A done report retires its instance, so it must drop out of the list.
        FragmentInstanceExecState reported = scheduler.getExecutionDAG().getExecutions().iterator().next();
        TReportExecStatusParams request = new TReportExecStatusParams(FrontendServiceVersion.V1);
        request.setBackend_num(reported.getIndexInJob())
                .setDone(true)
                .setStatus(new TStatus(TStatusCode.OK))
                .setFragment_instance_id(reported.getInstanceId());
        scheduler.updateFragmentExecStatus(request);

        Assertions.assertEquals(summary.total() - 1, scheduler.summarizeUnreportedInstances().total());

        // Keep the expensive formatted descriptions bounded even if the profile latch contains a wide fan-out.
        QueryRuntimeProfile queryProfile = Deencapsulation.getField(scheduler, "queryProfile");
        List<TUniqueId> wideFanOut = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            wideFanOut.add(new TUniqueId(0, i));
        }
        queryProfile.attachInstances(wideFanOut);
        summary = scheduler.summarizeUnreportedInstances();
        Assertions.assertEquals(wideFanOut.size(), summary.total());
        Assertions.assertEquals(20, summary.sample().size());
    }

    @Test
    public void testUpdateExecStatusConcurrently() throws Exception {
        String sql = "insert into lineitem select a.* from lineitem a join lineitem b on a.L_ORDERKEY=b.L_ORDERKEY";
        DefaultCoordinator scheduler = startScheduling(sql);
        List<Integer> executionIndexes = scheduler.getExecutionDAG().getExecutions().stream()
                .map(FragmentInstanceExecState::getIndexInJob)
                .collect(Collectors.toList());
        int fragmentInstanceCount = executionIndexes.size();
        // threads for each fragment instance to mock duplicated updateFragmentExecStatus and some of them are not EOS.
        final int threadCountPerInstance = 10;
        ExecutorService executor = Executors.newFixedThreadPool(threadCountPerInstance * fragmentInstanceCount);
        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < fragmentInstanceCount * threadCountPerInstance; i++) {
            final int indexInJob = i % fragmentInstanceCount;
            final boolean isDone = i % 2 == 0;
            futures.add(executor.submit(() -> {
                TReportExecStatusParams request = new TReportExecStatusParams(FrontendServiceVersion.V1);
                request.setBackend_num(indexInJob);
                request.setDone(isDone);
                request.setStatus(new TStatus(TStatusCode.OK));
                scheduler.updateFragmentExecStatus(request);
            }));
        }
        // ensure finishInstance will not be called duplicate
        for (Future<?> f : futures) {
            f.get();
        }
        executor.shutdown();
        for (int i = 0; i < fragmentInstanceCount; i++) {
            int indexInJob = executionIndexes.get(i);
            FragmentInstanceExecState execState = scheduler.getExecutionDAG().getExecution(indexInJob);
            System.out.println(execState.getState());
            Assertions.assertTrue(execState.getState() == FragmentInstanceExecState.State.FINISHED);
        }
    }

    private static void reportCancelled(DefaultCoordinator scheduler, FragmentInstanceExecState execution) {
        TReportExecStatusParams request = new TReportExecStatusParams(FrontendServiceVersion.V1);
        request.setBackend_num(execution.getIndexInJob())
                .setDone(true)
                .setStatus(new TStatus(TStatusCode.CANCELLED))
                .setFragment_instance_id(execution.getInstanceId());
        scheduler.updateFragmentExecStatus(request);
    }

    // One instance of the root fragment writes the files, the instances of the other fragment scan lineitem.
    private static final String UNLOAD_SQL = "insert into files(\"path\" = \"hdfs://127.0.0.1:9000/unload/\", " +
            "\"format\" = \"csv\", \"single\" = \"true\") select * from lineitem";

    private static boolean isTableFunctionTableSink(FragmentInstanceExecState execution) {
        return execution.getFragmentInstance().getExecFragment().getPlanFragment().getSink()
                instanceof TableFunctionTableSink;
    }

    private static FragmentInstanceExecState getTableFunctionTableSink(DefaultCoordinator scheduler) {
        List<FragmentInstanceExecState> sinks = scheduler.getExecutionDAG().getExecutions().stream()
                .filter(JoinTest::isTableFunctionTableSink)
                .collect(Collectors.toList());
        Assertions.assertEquals(1, sinks.size());
        return sinks.get(0);
    }

    @Test
    public void testWaitForTableFunctionTableSinksToStopAfterCancel() throws Exception {
        DefaultCoordinator scheduler = startScheduling(UNLOAD_SQL);
        FragmentInstanceExecState sink = getTableFunctionTableSink(scheduler);
        Assertions.assertTrue(scheduler.getExecutionDAG().getExecutions().stream()
                .anyMatch(execution -> !isTableFunctionTableSink(execution)));

        // A cancel only asks the backends to stop: until the sink reports its final status, it may still commit
        // files or roll them back.
        scheduler.cancel("Cancel by test");
        Assertions.assertFalse(scheduler.waitForTableFunctionTableSinksToStop(10));

        // the scan instances touch no file of the sink, so they are not waited for although they never report
        reportCancelled(scheduler, sink);
        Assertions.assertTrue(scheduler.waitForTableFunctionTableSinksToStop(10));
    }

    @Test
    public void testWaitForTableFunctionTableSinksToStopOnlyOnFinalReport() throws Exception {
        DefaultCoordinator scheduler = startScheduling(UNLOAD_SQL);
        FragmentInstanceExecState sink = getTableFunctionTableSink(scheduler);

        scheduler.cancel("Cancel by test");
        Assertions.assertFalse(scheduler.waitForTableFunctionTableSinksToStop(10));

        // a backend that misses heartbeats may still write to the storage, for example behind a network partition
        new MockUp<ComputeNode>() {
            @Mock
            public long getLastMissingHeartbeatTime() {
                return Long.MAX_VALUE;
            }
        };
        Assertions.assertFalse(scheduler.waitForTableFunctionTableSinksToStop(10));

        // A new start time of the backend proves nothing either: a backend that restarted right before the deployment
        // runs the instance in its new process, and reports the new start time only with its first heartbeat.
        new MockUp<ComputeNode>() {
            @Mock
            public long getLastStartTime() {
                return Long.MAX_VALUE;
            }
        };
        Assertions.assertFalse(scheduler.waitForTableFunctionTableSinksToStop(10));

        reportCancelled(scheduler, sink);
        Assertions.assertTrue(scheduler.waitForTableFunctionTableSinksToStop(10));
    }

    @Test
    public void testWaitForTableFunctionTableSinksToStopAfterUnknownDeployment() throws Exception {
        String protocol = connectContext.getSessionVariable().getThriftPlanProtocol();
        Set<TUniqueId> cancelledInstances = ConcurrentHashMap.newKeySet();
        setBackendService(new MockPBackendService() {
            @Override
            public Future<PExecPlanFragmentResult> execPlanFragmentAsync(PExecPlanFragmentRequest request) {
                TExecPlanFragmentParams params = new TExecPlanFragmentParams();
                try {
                    TDeserializer deserializer = ConfigurableSerDesFactory.getTDeserializer(protocol);
                    deserializer.deserialize(params, request.getSerializedRequest());
                } catch (TException e) {
                    throw new RuntimeException(e);
                }
                if (!params.getFragment().isSetOutput_sink() ||
                        params.getFragment().getOutput_sink().getType() != TDataSinkType.TABLE_FUNCTION_TABLE_SINK) {
                    return super.execPlanFragmentAsync(request);
                }
                // the backend may have started the sink, but the answer to its deployment is lost
                return CompletableFuture.failedFuture(new RuntimeException("connection reset by peer"));
            }

            @Override
            public Future<PCancelPlanFragmentResult> cancelPlanFragmentAsync(PCancelPlanFragmentRequest request) {
                cancelledInstances.add(new TUniqueId(request.finstId.hi, request.finstId.lo));
                return super.cancelPlanFragmentAsync(request);
            }
        });

        DefaultCoordinator scheduler = getScheduler(UNLOAD_SQL);
        Assertions.assertThrows(RpcException.class, scheduler::exec);
        FragmentInstanceExecState sink = getTableFunctionTableSink(scheduler);
        try {
            // the cancel of the failed statement sends nothing to the sink, whose state is FAILED
            Assertions.assertEquals(FragmentInstanceExecState.State.FAILED, sink.getState());
            Assertions.assertFalse(cancelledInstances.contains(sink.getInstanceId()));

            // so the wait asks the backend to stop the sink, and goes on until the sink reports
            Assertions.assertFalse(scheduler.waitForTableFunctionTableSinksToStop(10));
            Assertions.assertTrue(cancelledInstances.contains(sink.getInstanceId()));

            reportCancelled(scheduler, sink);
            Assertions.assertTrue(scheduler.waitForTableFunctionTableSinksToStop(10));
        } finally {
            long backendId = sink.getWorker().getId();
            SimpleScheduler.removeFromBlocklist(backendId);
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> !SimpleScheduler.isInBlocklist(backendId));
        }
    }

    /**
     * Why a statement may only remove the QeProcessorImpl entry it registered itself:
     * QeProcessorImpl.unregisterQuery() calls onFinished() on the coordinator it removes, so when anything
     * else removes a running INSERT's entry, such as another statement under the same execution id whose
     * own registration was refused, the INSERT's join() returns at once, done, with an OK status and no
     * commit infos, although no fragment instance has finished; StmtExecutor then commits nothing.
     */
    @Test
    public void testUnregisteringARunningInsertEndsItsJoinWithNoCommitInfos() throws Exception {
        String sql = "insert into lineitem select * from lineitem";
        DefaultCoordinator scheduler = startScheduling(sql);
        TUniqueId executionId = connectContext.getExecutionId();
        QeProcessorImpl.INSTANCE.registerQuery(executionId, new QeProcessorImpl.QueryInfo(connectContext, sql, scheduler));
        try {
            AtomicBoolean joinFinished = new AtomicBoolean(false);
            Thread joinThread = new Thread(() -> joinFinished.set(scheduler.join(300)));
            joinThread.setDaemon(true);
            joinThread.start();
            // No fragment instance has reported: the INSERT is still running.
            Awaitility.await().during(1, TimeUnit.SECONDS).atMost(2, TimeUnit.SECONDS).until(() -> !joinFinished.get());

            // Another statement under the same execution id: its registration is refused, then it removes the id.
            Assertions.assertThrows(AlreadyExistsException.class, () -> QeProcessorImpl.INSTANCE.registerQuery(
                    executionId, QeProcessorImpl.QueryInfo.fromPlanningQuery(connectContext, sql)));
            QeProcessorImpl.INSTANCE.unregisterQuery(executionId);

            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(joinFinished::get);
            // StmtExecutor.handleDMLStmt() goes on to commit when isDone() and the status is OK.
            Assertions.assertTrue(scheduler.isDone());
            Assertions.assertTrue(scheduler.getExecStatus().ok());
            Assertions.assertTrue(scheduler.getCommitInfos().isEmpty());
            for (FragmentInstanceExecState execution : scheduler.getExecutionDAG().getExecutions()) {
                Assertions.assertFalse(execution.isFinished());
            }
        } finally {
            QeProcessorImpl.INSTANCE.unregisterQuery(executionId);
        }
    }
}
