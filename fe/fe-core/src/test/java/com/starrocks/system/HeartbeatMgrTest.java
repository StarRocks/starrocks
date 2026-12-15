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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/system/HeartbeatMgrTest.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.system;

import com.google.common.util.concurrent.MoreExecutors;
import com.starrocks.catalog.FsBroker;
import com.starrocks.common.Pair;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.LeaderDaemon;
import com.starrocks.common.util.Util;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.memory.ProcessMemoryStats;
import com.starrocks.persist.HbPackage;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.system.HeartbeatMgr.BrokerHeartbeatHandler;
import com.starrocks.system.HeartbeatMgr.FrontendHeartbeatHandler;
import com.starrocks.system.HeartbeatResponse.HbStatus;
import com.starrocks.thrift.HeartbeatService;
import com.starrocks.thrift.TBrokerOperationStatus;
import com.starrocks.thrift.TBrokerOperationStatusCode;
import com.starrocks.thrift.TBrokerPingBrokerRequest;
import com.starrocks.thrift.TFileBrokerService;
import com.starrocks.thrift.THeartbeatResult;
import com.starrocks.thrift.TMasterInfo;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TRunMode;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.GlobalTransactionMgr;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import mockit.Verifications;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;

public class HeartbeatMgrTest {

    @Mocked
    private GlobalStateMgr globalStateMgr;

    @Mocked
    private NodeMgr nodeMgr;

    @BeforeEach
    public void setUp() {
        new Expectations() {
            {
                globalStateMgr.getNodeMgr();
                minTimes = 0;
                result = nodeMgr;

                globalStateMgr.isReady();
                minTimes = 0;
                result = true;

                GlobalStateMgr.getCurrentState();
                minTimes = 0;
                result = globalStateMgr;
            }
        };

        new Expectations(nodeMgr) {
            {
                nodeMgr.getSelfNode();
                minTimes = 0;
                result = Pair.create("192.168.1.3", 9010); // not self
            }
        };
    }

    @Test
    public void testFrontendHbHandler() {
        new MockUp<Util>() {
            @Mock
            public String getResultForUrl(String urlStr, String encodedAuthInfo, int connectTimeoutMs,
                                          int readTimeoutMs) {
                if (urlStr.contains("192.168.1.1")) {
                    return "{\"replayedJournalId\":191224,\"queryPort\":9131,\"rpcPort\":9121,\"status\":\"OK\"," +
                            "\"msg\":\"Success\",\"feStartTime\":1637288321250,\"feVersion\":\"2.0-ac45651a\"}";
                } else {
                    return "{\"replayedJournalId\":0,\"queryPort\":0,\"rpcPort\":0,\"status\":\"FAILED\",\"msg\":\"not ready\"}";
                }
            }
        };

        Frontend fe = new Frontend(FrontendNodeType.FOLLOWER, "test", "192.168.1.1", 9010);
        FrontendHeartbeatHandler handler = new FrontendHeartbeatHandler(fe, 0, "abcd");
        HeartbeatResponse response = handler.call();

        Assertions.assertTrue(response instanceof FrontendHbResponse);
        FrontendHbResponse hbResponse = (FrontendHbResponse) response;
        Assertions.assertEquals(191224, hbResponse.getReplayedJournalId());
        Assertions.assertEquals(9121, hbResponse.getRpcPort());
        Assertions.assertEquals(9131, hbResponse.getQueryPort());
        Assertions.assertEquals(HbStatus.OK, hbResponse.getStatus());
        Assertions.assertEquals(1637288321250L, hbResponse.getFeStartTime());
        Assertions.assertEquals("2.0-ac45651a", hbResponse.getFeVersion());

        Frontend fe2 = new Frontend(FrontendNodeType.FOLLOWER, "test2", "192.168.1.2", 9010);
        handler = new FrontendHeartbeatHandler(fe2, 0, "abcd");
        response = handler.call();

        Assertions.assertTrue(response instanceof FrontendHbResponse);
        hbResponse = (FrontendHbResponse) response;
        Assertions.assertEquals(0, hbResponse.getReplayedJournalId());
        Assertions.assertEquals(0, hbResponse.getRpcPort());
        Assertions.assertEquals(0, hbResponse.getQueryPort());
        Assertions.assertEquals(HbStatus.BAD, hbResponse.getStatus());

    }

    @Test
<<<<<<< HEAD
=======
    public void testFrontendHbHandlerReadsLakeIndexPayloadRebuild() {
        new MockUp<Util>() {
            @Mock
            public String getResultForUrl(String urlStr, String encodedAuthInfo, int connectTimeoutMs,
                                          int readTimeoutMs) {
                String reply = "{\"replayedJournalId\":191224,\"queryPort\":9131,\"rpcPort\":9121,\"status\":\"OK\","
                        + "\"msg\":\"Success\",\"feStartTime\":1637288321250,\"feVersion\":\"2.0-ac45651a\"";
                // An FE from before the rebuild does not send the key.
                return urlStr.contains("192.168.1.1") ? reply + "}" : reply + ",\"rebuildsLakeIndexPayload\":true}";
            }
        };

        HeartbeatResponse olderFe = new FrontendHeartbeatHandler(
                new Frontend(FrontendNodeType.FOLLOWER, "older", "192.168.1.1", 9010), 0, "abcd").call();
        Assertions.assertEquals(HbStatus.OK, olderFe.getStatus());
        Assertions.assertFalse(((FrontendHbResponse) olderFe).rebuildsLakeIndexPayload());

        HeartbeatResponse upgradedFe = new FrontendHeartbeatHandler(
                new Frontend(FrontendNodeType.FOLLOWER, "upgraded", "192.168.1.2", 9010), 0, "abcd").call();
        Assertions.assertEquals(HbStatus.OK, upgradedFe.getStatus());
        Assertions.assertTrue(((FrontendHbResponse) upgradedFe).rebuildsLakeIndexPayload());

        // The heartbeat to the FE itself does not go over HTTP.
        HeartbeatResponse self = new FrontendHeartbeatHandler(
                new Frontend(FrontendNodeType.FOLLOWER, "self", "192.168.1.3", 9010), 0, "abcd").call();
        Assertions.assertEquals(HbStatus.OK, self.getStatus());
        Assertions.assertTrue(((FrontendHbResponse) self).rebuildsLakeIndexPayload());
    }

    @Test
    public void testFrontendHbHandlerReadsHeapMemoryRatio() {
        new MockUp<Util>() {
            @Mock
            public String getResultForUrl(String urlStr, String encodedAuthInfo, int connectTimeoutMs,
                                          int readTimeoutMs) {
                String reply = "{\"replayedJournalId\":191224,\"queryPort\":9131,\"rpcPort\":9121,\"status\":\"OK\","
                        + "\"msg\":\"Success\",\"feStartTime\":1637288321250,\"feVersion\":\"2.0-ac45651a\"";
                // An FE from before the value does not send the key.
                return urlStr.contains("192.168.1.1") ? reply + "}" : reply + ",\"heapMemoryRatio\":37.5}";
            }
        };
        new MockUp<ProcessMemoryStats>() {
            @Mock
            public double getHeapMemoryUsedPercent() {
                return 12.34;
            }
        };

        HeartbeatResponse olderFe = new FrontendHeartbeatHandler(
                new Frontend(FrontendNodeType.FOLLOWER, "older", "192.168.1.1", 9010), 0, "abcd").call();
        Assertions.assertEquals(HbStatus.OK, olderFe.getStatus());
        Assertions.assertEquals((double) ProcessMemoryStats.UNKNOWN, ((FrontendHbResponse) olderFe).getHeapMemoryRatio());

        HeartbeatResponse upgradedFe = new FrontendHeartbeatHandler(
                new Frontend(FrontendNodeType.FOLLOWER, "upgraded", "192.168.1.2", 9010), 0, "abcd").call();
        Assertions.assertEquals(HbStatus.OK, upgradedFe.getStatus());
        Assertions.assertEquals(37.5, ((FrontendHbResponse) upgradedFe).getHeapMemoryRatio());

        // The heartbeat to the FE itself does not go over HTTP, it reads the value of this JVM.
        HeartbeatResponse self = new FrontendHeartbeatHandler(
                new Frontend(FrontendNodeType.FOLLOWER, "self", "192.168.1.3", 9010), 0, "abcd").call();
        Assertions.assertEquals(HbStatus.OK, self.getStatus());
        Assertions.assertEquals(12.34, ((FrontendHbResponse) self).getHeapMemoryRatio());
    }

    @Test
>>>>>>> eadf480 ([Enhancement] Show the heap memory ratio of each FE in SHOW FRONTENDS (#86977))
    public void testBrokerHbHandler(@Mocked TFileBrokerService.Client client) throws Exception {
        TBrokerOperationStatus status = new TBrokerOperationStatus();
        status.setStatusCode(TBrokerOperationStatusCode.OK);

        new MockUp<ThriftConnectionPool<TFileBrokerService.Client>>() {
            @Mock
            public TFileBrokerService.Client borrowObject(TNetworkAddress address, int timeoutMs) throws Exception {
                return client;
            }

            @Mock
            public void returnObject(TNetworkAddress address, TFileBrokerService.Client object) {
                return;
            }

            @Mock
            public void invalidateObject(TNetworkAddress address, TFileBrokerService.Client object) {
                return;
            }
        };

        new Expectations() {
            {
                client.ping((TBrokerPingBrokerRequest) any);
                minTimes = 0;
                result = status;
            }
        };

        FsBroker broker = new FsBroker("192.168.1.1", 8111);
        BrokerHeartbeatHandler handler = new BrokerHeartbeatHandler("hdfs", broker, "abc");
        HeartbeatResponse response = handler.call();

        Assertions.assertTrue(response instanceof BrokerHbResponse);
        BrokerHbResponse hbResponse = (BrokerHbResponse) response;
        System.out.println(hbResponse.toString());
        Assertions.assertEquals(HbStatus.OK, hbResponse.getStatus());
    }

    @Test
    public void testBackendHandler(@Mocked HeartbeatService.Client client) throws Exception {
        TStatus status = new TStatus(TStatusCode.ABORTED);
        status.setError_msgs(Collections.singletonList("error_msg"));
        THeartbeatResult res = new THeartbeatResult();
        res.setStatus(status);

        new MockUp<ThriftConnectionPool<?>>() {
            @Mock
            public HeartbeatService.Client borrowObject(TNetworkAddress address, int timeoutMs) throws Exception {
                return client;
            }

            @Mock
            public void returnObject(TNetworkAddress address, HeartbeatService.Client object) {
            }

            @Mock
            public void invalidateObject(TNetworkAddress address, HeartbeatService.Client object) {
            }
        };

        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };

        new MockUp<HeartbeatMgr>() {
            @Mock
            public long computeMinActiveTxnId() {
                return 100L;
            }
        };

        new Expectations() {
            {
                client.heartbeat((TMasterInfo) any);
                minTimes = 1;
                result = res;
            }
        };

        // call setLeader() to init the MASTER_INFO
        new HeartbeatMgr(false).setLeader(1, "123", 1);

        ComputeNode cn = new ComputeNode(1, "192.168.1.1", 8111);
        HeartbeatMgr.BackendHeartbeatHandler handler = new HeartbeatMgr.BackendHeartbeatHandler(cn, true);
        HeartbeatResponse response = handler.call();
        Assertions.assertTrue(response instanceof BackendHbResponse);
        BackendHbResponse hbResponse = (BackendHbResponse) response;
        Assertions.assertEquals(HbStatus.BAD, hbResponse.getStatus());

        new Verifications() {
            {
                TMasterInfo masterInfo;
                client.heartbeat(masterInfo = withCapture());
                // verify the runMode is set in the masterInfo request
                Assertions.assertNotNull(masterInfo);
                Assertions.assertEquals(TRunMode.SHARED_DATA, masterInfo.getRun_mode());
            }
        };
    }

    // A node that answers with another process uid than before restarted, maybe without ever being found dead. The
    // leader aborts the transactions of its old process, off the heartbeat thread.
    @Test
    public void testRestartedBackendAbortsTxnsOfItsOldProcess(@Mocked SystemInfoService clusterInfo,
                                                             @Mocked GlobalTransactionMgr txnMgr) {
        ComputeNode cn = new ComputeNode(10001, "192.168.1.1", 9050);
        new Expectations() {
            {
                nodeMgr.getClusterInfo();
                minTimes = 0;
                result = clusterInfo;

                clusterInfo.getBackend(10001L);
                minTimes = 0;
                result = null;

                clusterInfo.getComputeNode(10001L);
                minTimes = 0;
                result = cn;

                globalStateMgr.getGlobalTransactionMgr();
                minTimes = 0;
                result = txnMgr;
            }
        };
        TUniqueId processA = new TUniqueId(1L, 1L);
        TUniqueId processB = new TUniqueId(2L, 2L);
        TUniqueId processC = new TUniqueId(3L, 3L);
        TUniqueId processD = new TUniqueId(4L, 4L);

        HeartbeatMgr mgr = newParkedHeartbeatMgr();
        mgr.restartAbortExecutor.set(MoreExecutors.newDirectExecutorService());
        // the first answer seen from the node
        handleBackendHeartbeat(mgr, processA);
        handleBackendHeartbeat(mgr, processA);
        Deencapsulation.invoke(mgr, "handleHbResponse",
                new BackendHbResponse(10001, TStatusCode.UNKNOWN, "connection refused"), false);
        handleBackendHeartbeat(mgr, processB);
        // a node that sends no process uid
        handleBackendHeartbeat(mgr, null);
        // a follower leaves it to the leader
        BackendHbResponse replayed = backendHeartbeat(processC);
        replayed.aliveStatus = HeartbeatResponse.AliveStatus.ALIVE;
        HbPackage hbPackage = new HbPackage();
        hbPackage.addHbResponse(replayed);
        mgr.replayHearbeat(hbPackage);
        handleBackendHeartbeat(mgr, processC);

        // The process uid is kept on the node, so a restart across a new leader term is still noticed.
        mgr.start();
        stopAndAwaitQuiesced(mgr);
        mgr.restartAbortExecutor.set(MoreExecutors.newDirectExecutorService());
        handleBackendHeartbeat(mgr, processD);
        Assertions.assertEquals(processD, cn.getProcessUid());

        new Verifications() {
            {
                txnMgr.abortTxnWhenCoordinateBeRestart(10001L, "192.168.1.1", processA);
                times = 1;
                txnMgr.abortTxnWhenCoordinateBeRestart(10001L, "192.168.1.1", processB);
                times = 1;
                txnMgr.abortTxnWhenCoordinateBeRestart(10001L, "192.168.1.1", processC);
                times = 1;
                txnMgr.abortTxnWhenCoordinateBeRestart(anyLong, anyString, (TUniqueId) any);
                times = 3;
            }
        };
    }

    private static BackendHbResponse backendHeartbeat(TUniqueId processUid) {
        BackendHbResponse response = new BackendHbResponse(10001, 9060, 8040, 8060, 0,
                System.currentTimeMillis(), "", 8, 1L << 30);
        response.setRebootTime(1000L);
        response.setProcessUid(processUid);
        return response;
    }

    private static void handleBackendHeartbeat(HeartbeatMgr mgr, TUniqueId processUid) {
        Deencapsulation.invoke(mgr, "handleHbResponse", backendHeartbeat(processUid), false);
    }

    // With the mocked GlobalStateMgr (isReady() true, no valid leader lease) a real worker self-stops
    // right after start() and runs onStopped() on its own thread, shutting down and nulling the executor
    // while the test thread is still reading it. Park the worker until stopped so that only the test
    // thread drives start()/onStopped().
    private static HeartbeatMgr newParkedHeartbeatMgr() {
        return new HeartbeatMgr(false) {
            @Override
            protected void runOneCycle() throws InterruptedException {
                while (!isStopRequested()) {
                    Thread.sleep(10);
                }
            }
        };
    }

    private static void stopAndAwaitQuiesced(HeartbeatMgr mgr) {
        mgr.setStop();
        LeaderDaemon.awaitQuiesced(List.of(mgr), 10_000L);
    }

    @Test
    public void testOnStoppedShutsDownAndAwaitsExecutorTermination() {
        HeartbeatMgr mgr = newParkedHeartbeatMgr();
        // start() lazy-inits the executor.
        mgr.start();
        try {
            ExecutorService before = mgr.executor;
            Assertions.assertNotNull(before, "executor must be initialized after start()");

            // protected onStopped() is visible from the same package.
            mgr.onStopped();

            Assertions.assertTrue(before.isShutdown(), "previous executor must be shut down");
            Assertions.assertTrue(before.isTerminated(),
                    "previous executor must be terminated after onStopped() awaits drain");
            // Nulled after the drain for consistency with the other pool-owning daemons
            // (PublishVersionDaemon, AutovacuumDaemon); start() lazily rebuilds either way.
            Assertions.assertNull(mgr.executor, "executor reference is dropped after successful drain");
        } finally {
            stopAndAwaitQuiesced(mgr);
        }
    }

    @Test
    public void testStartRebuildsExecutorAfterOnStopped() {
        HeartbeatMgr mgr = newParkedHeartbeatMgr();
        mgr.start();
        try {
            ExecutorService originalExecutor = mgr.executor;
            mgr.onStopped();
            Assertions.assertTrue(originalExecutor.isTerminated());

            mgr.start();
            Assertions.assertNotSame(originalExecutor, mgr.executor,
                    "executor must be rebuilt on re-election");
            Assertions.assertFalse(mgr.executor.isShutdown(),
                    "rebuilt executor must accept new heartbeats");
        } finally {
            stopAndAwaitQuiesced(mgr);
        }
    }

}
