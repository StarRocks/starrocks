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

<<<<<<< HEAD
=======
import com.starrocks.common.StarRocksException;
import com.starrocks.proto.PExecPlanFragmentResult;
import com.starrocks.proto.StatusPB;
>>>>>>> 823c6c7532e ([BugFix][RB-2255] Fix connector LIMIT queries hanging until query_timeout with incremental scan ranges (#76037))
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.scheduler.dag.FragmentInstanceExecState;
import com.starrocks.qe.scheduler.slot.DeployState;
import com.starrocks.thrift.TExecPlanFragmentParams;
import com.starrocks.thrift.THdfsScanRange;
import com.starrocks.thrift.TPlanFragmentExecParams;
import com.starrocks.thrift.TScanRangeParams;
import com.starrocks.thrift.TUniqueId;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
<<<<<<< HEAD
=======
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
>>>>>>> 823c6c7532e ([BugFix][RB-2255] Fix connector LIMIT queries hanging until query_timeout with incremental scan ranges (#76037))

public class IncrementalDeployHiveTest extends SchedulerConnectorTestBase {

    @Test
    public void testSchedule() throws Exception {
        // test different settings.
        connectContext.getSessionVariable().setEnableConnectorIncrementalScanRanges(true);
        {
            connectContext.getSessionVariable().setConnectorIncrementalScanRangeNumber(20);
            runSchedule();
        }
        {
            connectContext.getSessionVariable().setConnectorIncrementalScanRangeNumber(1000);
            runSchedule();
        }
        {
            connectContext.getSessionVariable().setConnectorIncrementalScanRangeNumber(20);
            connectContext.getSessionVariable().setEnablePhasedScheduler(true);
            runSchedule();
        }
    }

<<<<<<< HEAD
=======
    // Deploys the query, then lets the background threads deliver its files in rounds, until one of the rounds fails.
    private DefaultCoordinator runUntilARoundFails() throws Exception {
        connectContext.getSessionVariable().setEnableConnectorIncrementalScanRanges(true);
        connectContext.getSessionVariable().setConnectorIncrementalScanRangeNumber(20);
        connectContext.getSessionVariable().setEnablePhasedScheduler(false);
        DefaultCoordinator coordinator = getScheduler("select * from hive0.file_split_db.file_split_tbl");
        coordinator.execWithQueryDeployExecutor(connectContext);
        Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> !coordinator.getExecStatus().ok());
        return coordinator;
    }

    // A BE that dies after the first round fails the query in a way that StmtExecutor retries, as in the first round.
    @Test
    public void testRpcFailureOfALaterRoundIsRetryable() throws Exception {
        setBackendService(address -> new MockPBackendService() {
            @Override
            public Future<PExecPlanFragmentResult> execPlanFragmentAsync(PExecPlanFragmentRequest request) {
                TExecPlanFragmentParams params = new TExecPlanFragmentParams();
                try {
                    request.getRequest(params);
                } catch (TException e) {
                    throw new RuntimeException(e);
                }
                // only the first round has the plan
                if (!params.isSetFragment()) {
                    throw new RuntimeException("connection refused");
                }
                return super.execPlanFragmentAsync(request);
            }
        });
        try {
            DefaultCoordinator coordinator = runUntilARoundFails();
            Assertions.assertEquals(TStatusCode.THRIFT_RPC_ERROR, coordinator.getExecStatus().getErrorCode());
            Assertions.assertThrows(RpcException.class, coordinator::getNext);
        } finally {
            for (long backendId = 10001; backendId <= 10003; backendId++) {
                SimpleScheduler.removeFromBlocklist(backendId);
            }
        }
    }

    // Without memory to list the files, the query fails at once. It must not wait for more files until it times out.
    @Test
    public void testAnErrorInALaterRoundFailsTheQuery() throws Exception {
        setBackendService(address -> new MockPBackendService());
        AtomicInteger rounds = new AtomicInteger();
        new MockUp<HDFSBackendSelector>() {
            @Mock
            public void computeScanRangeAssignment(Invocation invocation) throws StarRocksException {
                if (rounds.incrementAndGet() > 1) {
                    throw new OutOfMemoryError("no memory to list the files");
                }
                invocation.proceed();
            }
        };
        DefaultCoordinator coordinator = runUntilARoundFails();
        Assertions.assertTrue(coordinator.getExecStatus().isCancelled());
        Assertions.assertTrue(coordinator.getExecStatus().getErrorMsg().contains("no memory to list the files"));
        Assertions.assertThrows(StarRocksException.class, coordinator::getNext);
    }

    private static List<TScanRangeParams> scanRangesOf(TExecPlanFragmentParams request) {
        List<TScanRangeParams> scanRanges = new ArrayList<>();
        request.params.getPer_node_scan_ranges().values().forEach(scanRanges::addAll);
        request.params.getNode_to_per_driver_seq_scan_ranges().values()
                .forEach(perDriver -> perDriver.values().forEach(scanRanges::addAll));
        return scanRanges;
    }

    // When a BE reports that a scan has reached its limit, one more round tells every instance that no more files come.
    // Without it the instances that have read all their files wait until the query times out.
    private void checkInstancesAreToldToStopAtLimit(boolean phasedScheduler) throws Exception {
        connectContext.getSessionVariable().setEnableConnectorIncrementalScanRanges(true);
        connectContext.getSessionVariable().setConnectorIncrementalScanRangeNumber(5);
        connectContext.getSessionVariable().setEnablePhasedScheduler(phasedScheduler);

        Map<TUniqueId, List<TExecPlanFragmentParams>> requests = new ConcurrentHashMap<>();
        setBackendService(address -> new MockPBackendService() {
            @Override
            public Future<PExecPlanFragmentResult> execPlanFragmentAsync(PExecPlanFragmentRequest request) {
                TExecPlanFragmentParams params = new TExecPlanFragmentParams();
                try {
                    request.getRequest(params);
                } catch (TException e) {
                    throw new RuntimeException(e);
                }
                if (!scanRangesOf(params).isEmpty()) {
                    requests.computeIfAbsent(params.params.getFragment_instance_id(),
                            k -> new CopyOnWriteArrayList<>()).add(params);
                }
                PExecPlanFragmentResult result = new PExecPlanFragmentResult();
                result.status = new StatusPB();
                result.status.statusCode = 0;
                // The BE can report the limit only in the response to a later round, which has no plan.
                if (!params.isSetFragment()) {
                    result.closedScanNodes = new ArrayList<>(params.params.getPer_node_scan_ranges().keySet());
                }
                return CompletableFuture.completedFuture(result);
            }
        });

        startScheduling("select * from hive0.file_split_db.file_split_tbl limit 10");

        Assertions.assertEquals(3, requests.size());
        for (List<TExecPlanFragmentParams> rounds : requests.values()) {
            // the deployment, the round whose response reports the limit, and the round that ends the delivery
            Assertions.assertEquals(3, rounds.size());
            for (int i = 0; i < 2; i++) {
                List<TScanRangeParams> scanRanges = scanRangesOf(rounds.get(i));
                Assertions.assertTrue(scanRanges.get(scanRanges.size() - 1).isHas_more());
            }
            for (TScanRangeParams scanRange : scanRangesOf(rounds.get(2))) {
                Assertions.assertTrue(scanRange.isEmpty(), "the last round must not have files");
                Assertions.assertFalse(scanRange.isHas_more());
            }
        }
    }

    @Test
    public void testInstancesAreToldToStopAtLimit() throws Exception {
        checkInstancesAreToldToStopAtLimit(false);
    }

    @Test
    public void testInstancesAreToldToStopAtLimitWithPhasedScheduler() throws Exception {
        try {
            checkInstancesAreToldToStopAtLimit(true);
        } finally {
            connectContext.getSessionVariable().setEnablePhasedScheduler(false);
        }
    }

>>>>>>> 823c6c7532e ([BugFix][RB-2255] Fix connector LIMIT queries hanging until query_timeout with incremental scan ranges (#76037))
    public void runSchedule() throws Exception {
        String sql = "select * from hive0.file_split_db.file_split_tbl";
        List<TExecPlanFragmentParams> requests = new ArrayList<>();
        int maxScanRangeNumber = connectContext.getSessionVariable().getConnectorIncrementalScanRangeNumber();
        // deploy
        new MockUp<Deployer>() {
            @Mock
            public void deployFragments(DeployState deployState) {
                logSysInfo("----- deploy fragments ------");
                final List<List<FragmentInstanceExecState>> state =
                        deployState.getThreeStageExecutionsToDeploy();
                int scanRangeNumber = 0;
                for (List<FragmentInstanceExecState> execStates : state) {
                    for (FragmentInstanceExecState execState : execStates) {
                        {
                            TPlanFragmentExecParams params = execState.getRequestToDeploy().params;
                            // there is a placeholder
                            if (!params.getPer_node_scan_ranges().isEmpty()) {
                                scanRangeNumber += params.getPer_node_scan_rangesSize() - 1;
                            }
                            for (List<TScanRangeParams> v : params.getPer_node_scan_ranges().values()) {
                                for (TScanRangeParams p : v) {
                                    logSysInfo(p + ", " + System.identityHashCode(p));
                                }
                            }
                        }
                        // instance.node2ScanRanges is shared during incremental deployment.
                        requests.add(execState.getRequestToDeploy().deepCopy());
                    }
                }
                Assertions.assertTrue(scanRangeNumber <= maxScanRangeNumber);
            }
        };
        final DefaultCoordinator coordinator = startScheduling(sql);
        Assertions.assertTrue(coordinator.getJobSpec().isIncrementalScanRanges());
        Map<TUniqueId, List<TScanRangeParams>> workload = new HashMap<>();
        for (TExecPlanFragmentParams r : requests) {
            TPlanFragmentExecParams params = r.params;
            TUniqueId fragmentInstanceId = params.getFragment_instance_id();
            if (params.getPer_node_scan_ranges().isEmpty()) {
                continue;
            }
            List<TScanRangeParams> scanRanges = workload.computeIfAbsent(fragmentInstanceId, key -> new
                    ArrayList<>());
            for (List<TScanRangeParams> v : params.getPer_node_scan_ranges().values()) {
                scanRanges.addAll(v);
            }
        }
        // 3 nodes, each node has 1 instance.
        Assertions.assertEquals(workload.size(), 3);
        Map<String, List<THdfsScanRange>> fileRangesMap = new HashMap<>();
        for (Map.Entry<TUniqueId, List<TScanRangeParams>> kv : workload.entrySet()) {
            logSysInfo("----- checking fragment: " + kv.getKey() + "-----");
            List<TScanRangeParams> v = kv.getValue();
            for (int index = 0; index < v.size(); index++) {
                TScanRangeParams p = v.get(index);
                logSysInfo(p + ", " + System.identityHashCode(p));
                if (p.isEmpty()) {
                    if (!p.has_more) {
                        Assertions.assertTrue((index + 1) == v.size());
                    }
                } else {
                    THdfsScanRange sc = p.scan_range.hdfs_scan_range;
                    String file = sc.relative_path;
                    List<THdfsScanRange> ranges = fileRangesMap.computeIfAbsent(file, x -> new ArrayList<>());
                    ranges.add(sc);
                }
            }
        }

        for (Map.Entry<String, List<THdfsScanRange>> kv : fileRangesMap.entrySet()) {
            logSysInfo("----- checking file: " + kv.getKey() + "-----");
            List<THdfsScanRange> fileRangess = kv.getValue();
            fileRangess.sort(new Comparator<THdfsScanRange>() {
                @Override
                public int compare(THdfsScanRange o1, THdfsScanRange o2) {
                    return (int) (o1.offset - o2.offset);
                }
            });
            for (int i = 0; i < fileRangess.size(); i++) {
                THdfsScanRange f = fileRangess.get(i);
                if (i == 0) {
                    Assertions.assertEquals(f.offset, 0);
                } else if ((i + 1) == fileRangess.size()) {
                    Assertions.assertEquals(f.offset + f.length, f.file_length);
                } else {
                    THdfsScanRange nf = fileRangess.get(i + 1);
                    Assertions.assertEquals((f.offset + f.length), nf.offset);
                }
            }
        }
    }
}
