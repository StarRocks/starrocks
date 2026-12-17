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

package com.starrocks.system;

import com.google.common.collect.ImmutableList;
import com.starrocks.common.Config;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.DnsCache;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.proto.ComputeNodePB;
import com.starrocks.qe.CoordinatorMonitor;
import com.starrocks.qe.scheduler.slot.ResourceUsageMonitor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LeaderLease;
import com.starrocks.server.RunMode;
import com.starrocks.system.HeartbeatResponse.HbStatus;
import com.starrocks.thrift.TStatusCode;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import org.json.JSONObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class ComputeNodeTest {

    @Test
    public void testHbStatusAliveChanged() {

        class TestCase {
            final boolean isReplay;

            final HbStatus responseStatus;
            final HeartbeatResponse.AliveStatus aliveStatus;
            final boolean nodeAlive;

            final boolean expectedNeedSync;
            final boolean expectedNeedNotifyCoordinatorMonitor;
            final boolean expectedAlive;

            public TestCase(boolean isReplay,
                            HbStatus responseStatus, HeartbeatResponse.AliveStatus aliveStatus,
                            boolean nodeAlive,
                            boolean expectedNeedSync, boolean expectedNeedNotifyCoordinatorMonitor,
                            boolean expectedAlive) {
                this.isReplay = isReplay;
                this.responseStatus = responseStatus;
                this.aliveStatus = aliveStatus;
                this.nodeAlive = nodeAlive;
                this.expectedNeedSync = expectedNeedSync;
                this.expectedNeedNotifyCoordinatorMonitor = expectedNeedNotifyCoordinatorMonitor;
                this.expectedAlive = expectedAlive;
            }
        }

        BackendHbResponse hbResponse = new BackendHbResponse();
        ComputeNode node = new ComputeNode();
        node.setArrowFlightPort(hbResponse.getArrowFlightPort());
        node.setBrpcPort(hbResponse.getBrpcPort()); // Don't return needSync by different BrpcPort.
        CoordinatorMonitor coordinatorMonitor = CoordinatorMonitor.getInstance();

        List<TestCase> testCases = ImmutableList.of(
                new TestCase(false, HbStatus.BAD, null, true, true, true, false),
                new TestCase(false, HbStatus.BAD, null, false, true, false, false),
                // need sync to reset the node's heartbeatRetryTimes
                new TestCase(false, HbStatus.OK, null, true, true, false, true),
                new TestCase(false, HbStatus.OK, null, false, true, false, true),

                new TestCase(true, HbStatus.BAD, null, true, false, true, false),
                new TestCase(true, HbStatus.BAD, null, false, false, false, false),
                new TestCase(true, HbStatus.OK, null, true, false, false, true),
                new TestCase(true, HbStatus.OK, null, false, false, false, true),

                new TestCase(true, HbStatus.BAD, HeartbeatResponse.AliveStatus.NOT_ALIVE, true, false, true, false),
                new TestCase(true, HbStatus.BAD, HeartbeatResponse.AliveStatus.NOT_ALIVE, false, false, false, false),
                new TestCase(true, HbStatus.OK, HeartbeatResponse.AliveStatus.ALIVE, true, false, false, true),
                new TestCase(true, HbStatus.OK, HeartbeatResponse.AliveStatus.ALIVE, false, false, false, true)

        );

        int prevHeartbeatRetryTimes = Config.heartbeat_retry_times;
        try {
            Config.heartbeat_retry_times = 0;

            long nextNodeId = 0L;
            for (TestCase tc : testCases) {
                hbResponse.status = tc.responseStatus;
                hbResponse.setStatusCode(
                        tc.responseStatus == HbStatus.OK ? TStatusCode.OK : TStatusCode.INTERNAL_ERROR);
                hbResponse.aliveStatus = tc.aliveStatus;
                node.setId(nextNodeId++);
                node.setAlive(tc.nodeAlive);
                new Expectations(coordinatorMonitor) {
                    {
                        coordinatorMonitor.addDeadBackend(node.getId());
                        times = tc.expectedNeedNotifyCoordinatorMonitor ? 1 : 0;
                    }
                };
                boolean needSync = node.handleHbResponse(hbResponse, tc.isReplay);
                if (!tc.isReplay) { // Only check needSync for the FE leader.
                    Assertions.assertEquals(tc.expectedNeedSync, needSync, "nodeId: " + node.getId());
                }
                Assertions.assertEquals(tc.expectedAlive, node.isAlive(), "nodeId: " + node.getId());
            }
        } finally {
            Config.heartbeat_retry_times = prevHeartbeatRetryTimes;
        }
    }

    @Test
    public void testUpdateStartTime() {
        BackendHbResponse hbResponse = new BackendHbResponse();
        hbResponse.status = HbStatus.OK;
        hbResponse.setRebootTime(1000L);
        ComputeNode node = new ComputeNode();
        boolean needSync = node.handleHbResponse(hbResponse, false);
        Assertions.assertEquals(1000000L, node.getLastStartTime());
        Assertions.assertTrue(needSync);
    }

    // A node that comes back or restarts may have a new IP, so the leader resolves its hostname again instead of
    // keeping the old IP until the TTL passes. A follower that replays the heartbeat does not: its JVM DNS cache may
    // still hold the old IP, and resolving it then would keep that IP for another TTL. It only starts the refresh
    // that is due for an entry older than the TTL.
    @Test
    public void testRevivedOrRestartedNodeIsResolvedAgain() {
        String host = "cn-0.starrocks.svc";
        ComputeNode node = new ComputeNode(1, host, 9050);
        ComputeNode nodeInFollower = new ComputeNode(1, host, 9050);
        BackendHbResponse hbResponse = new BackendHbResponse(node.getId(), node.getBePort(), node.getHttpPort(),
                node.getBrpcPort(), node.getStarletPort(), System.currentTimeMillis(), node.getVersion(),
                node.getCpuCores(), 0);
        try (MockedStatic<DnsCache> dnsCache = Mockito.mockStatic(DnsCache.class)) {
            // the node comes alive
            node.handleHbResponse(hbResponse, false);
            dnsCache.verify(() -> DnsCache.invalidate(host), Mockito.times(1));
            // a regular heartbeat does not resolve it again
            node.handleHbResponse(hbResponse, false);
            dnsCache.verify(() -> DnsCache.invalidate(host), Mockito.times(1));
            // the node restarted between two heartbeats, too quickly to be marked dead
            hbResponse.setRebootTime(System.currentTimeMillis() / 1000);
            node.handleHbResponse(hbResponse, false);
            Assertions.assertTrue(node.isAlive());
            dnsCache.verify(() -> DnsCache.invalidate(host), Mockito.times(2));
            dnsCache.verify(() -> DnsCache.refreshIfDue(host), Mockito.never());
            // a follower replays the heartbeat that brought the node back
            nodeInFollower.handleHbResponse(hbResponse, true);
            Assertions.assertTrue(nodeInFollower.isAlive());
            dnsCache.verify(() -> DnsCache.invalidate(host), Mockito.times(2));
            dnsCache.verify(() -> DnsCache.refreshIfDue(host), Mockito.times(1));
            // a regular heartbeat replayed by the follower does not
            nodeInFollower.handleHbResponse(hbResponse, true);
            dnsCache.verify(() -> DnsCache.refreshIfDue(host), Mockito.times(1));
        }
    }

    @Test
    public void testShutdownStatus() {
        ComputeNode node = new ComputeNode();
        ComputeNode nodeInFollower = new ComputeNode();
        long hbTimestamp = System.currentTimeMillis();
        BackendHbResponse hbResponse =
                new BackendHbResponse(node.getId(), node.getBePort(), node.getHttpPort(), node.getBrpcPort(),
                        node.getStarletPort(), hbTimestamp, node.getVersion(), node.getCpuCores(), 0);

        node.handleHbResponse(hbResponse, false);
        { // regular HbResponse
            Assertions.assertFalse(node.handleHbResponse(hbResponse, false));
            Assertions.assertTrue(node.isAlive());
            Assertions.assertEquals(ComputeNode.Status.OK, node.getStatus());
        }
        { // first shutdown HbResponse
            BackendHbResponse shutdownResponse =
                    new BackendHbResponse(node.getId(), TStatusCode.SHUTDOWN, "BE is in shutting down");

            Assertions.assertTrue(node.handleHbResponse(shutdownResponse, false));
            Assertions.assertFalse(node.isAlive());
            Assertions.assertEquals(ComputeNode.Status.SHUTDOWN, node.getStatus());
            Assertions.assertEquals(shutdownResponse.getHbTime(), node.getLastUpdateMs());
        }
        { // second shutdown HbResponse
            BackendHbResponse shutdownResponse =
                    new BackendHbResponse(node.getId(), TStatusCode.SHUTDOWN, "BE is in shutting down");

            Assertions.assertTrue(node.handleHbResponse(shutdownResponse, false));
            Assertions.assertTrue(nodeInFollower.handleHbResponse(shutdownResponse, true));
            Assertions.assertFalse(node.isAlive());
            Assertions.assertEquals(ComputeNode.Status.SHUTDOWN, node.getStatus());
            Assertions.assertEquals(ComputeNode.Status.SHUTDOWN, nodeInFollower.getStatus());
            Assertions.assertEquals(shutdownResponse.getHbTime(), node.getLastUpdateMs());
            Assertions.assertEquals(shutdownResponse.getHbTime(), nodeInFollower.getLastUpdateMs());
        }
        long lastUpdateTime = node.getLastUpdateMs();
        for (int i = 0; i <= Config.heartbeat_retry_times + 2; ++i) {
            BackendHbResponse errorResponse =
                    new BackendHbResponse(node.getId(), TStatusCode.INTERNAL_ERROR, "Internal Error");

            Assertions.assertTrue(node.handleHbResponse(errorResponse, false));
            Assertions.assertTrue(nodeInFollower.handleHbResponse(errorResponse, true));
            Assertions.assertFalse(node.isAlive());
            // lasUpdateTime will not be updated
            Assertions.assertEquals(lastUpdateTime, node.getLastUpdateMs());

            // start from the (heartbeat_retry_times)th response (started from 0), the status changed to disconnected.
            if (i >= Config.heartbeat_retry_times) {
                Assertions.assertEquals(ComputeNode.Status.DISCONNECTED, node.getStatus(), String.format("i=%d", i));
                Assertions.assertEquals(ComputeNode.Status.DISCONNECTED, nodeInFollower.getStatus(), String.format("i=%d", i));
            } else {
                Assertions.assertEquals(ComputeNode.Status.SHUTDOWN, node.getStatus(), String.format("i=%d", i));
                Assertions.assertEquals(ComputeNode.Status.SHUTDOWN, nodeInFollower.getStatus(), String.format("i=%d", i));
            }
        }
    }

    /** The lake index fast-path flag follows the heartbeat on the leader and on a follower, and survives in the image. */
    @Test
    public void testLakeIndexFastPathSupportFollowsHeartbeat() {
        ComputeNode leader = new ComputeNode();
        ComputeNode follower = new ComputeNode();
        BackendHbResponse response = new BackendHbResponse(leader.getId(), leader.getBePort(), leader.getHttpPort(),
                leader.getBrpcPort(), leader.getStarletPort(), System.currentTimeMillis(), leader.getVersion(),
                leader.getCpuCores(), 0);
        response.setSupportLakeIndexFastPath(true);
        Assertions.assertTrue(leader.handleHbResponse(response, false));
        Assertions.assertTrue(follower.handleHbResponse(generateReplayResponse(response), true));
        Assertions.assertTrue(follower.isSupportLakeIndexFastPath());
        Assertions.assertTrue(
                GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(leader), ComputeNode.class).isSupportLakeIndexFastPath());
        response.setSupportLakeIndexFastPath(false);
        Assertions.assertTrue(leader.handleHbResponse(response, false));
        Assertions.assertFalse(leader.isSupportLakeIndexFastPath());
    }

    /**
     * Only a live heartbeat certifies the flag, and only for the leader session that received it: a replayed entry or
     * an image does not. A failed heartbeat withdraws it while the node still counts as alive, so a node restarted on
     * an older binary is not trusted until its next successful heartbeat reports what it runs.
     */
    @Test
    public void testLakeIndexFastPathHeartbeatCertification() {
        ComputeNode node = new ComputeNode();
        LeaderLease lease = new LeaderLease(10L, 1L);
        GlobalStateMgr gsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(gsm.captureLeaderLease()).thenReturn(lease);
        BackendHbResponse ok = new BackendHbResponse(node.getId(), node.getBePort(), node.getHttpPort(),
                node.getBrpcPort(), node.getStarletPort(), System.currentTimeMillis(), node.getVersion(),
                node.getCpuCores(), 0);
        ok.setSupportLakeIndexFastPath(true);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            node.handleHbResponse(generateReplayResponse(ok), true);
            Assertions.assertFalse(node.hasLakeIndexFastPathHeartbeat(lease));
            node.handleHbResponse(ok, false);
            Assertions.assertTrue(node.hasLakeIndexFastPathHeartbeat(lease));
            Assertions.assertFalse(node.hasLakeIndexFastPathHeartbeat(new LeaderLease(10L, 2L)));
            Assertions.assertFalse(GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(node), ComputeNode.class)
                    .hasLakeIndexFastPathHeartbeat(lease));

            node.handleHbResponse(new BackendHbResponse(node.getId(), TStatusCode.INTERNAL_ERROR, "refused"), false);
            Assertions.assertTrue(node.isAlive());
            Assertions.assertFalse(node.hasLakeIndexFastPathHeartbeat(lease));

            ok.setSupportLakeIndexFastPath(false);
            node.handleHbResponse(ok, false);
            Assertions.assertTrue(node.hasLakeIndexFastPathHeartbeat(lease));
            Assertions.assertFalse(node.isSupportLakeIndexFastPath());
        }
    }

    private BackendHbResponse generateReplayResponse(BackendHbResponse response) {
        return GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(response), BackendHbResponse.class);
    }

    @Test
    public void testShutdownCancelQuery() {
        CoordinatorMonitor coordinatorMonitor = CoordinatorMonitor.getInstance();
        ResourceUsageMonitor resourceUsageMonitor = GlobalStateMgr.getCurrentState().getResourceUsageMonitor();

        int oldHeartbeatRetry = Config.heartbeat_retry_times;
        Config.heartbeat_retry_times = 1;

        ComputeNode nodeInLeader = new ComputeNode();
        ComputeNode nodeInFollower = new ComputeNode();
        long hbTimestamp = System.currentTimeMillis();
        BackendHbResponse hbResponse =
                new BackendHbResponse(nodeInLeader.getId(), nodeInLeader.getBePort(), nodeInLeader.getHttpPort(),
                        nodeInLeader.getBrpcPort(),
                        nodeInLeader.getStarletPort(), hbTimestamp, nodeInLeader.getVersion(),
                        nodeInLeader.getCpuCores(), 0);

        try {
            // first OK hbResponse for both leader and follower
            nodeInLeader.handleHbResponse(hbResponse, false);
            nodeInFollower.handleHbResponse(generateReplayResponse(hbResponse), true);

            // second OK hbResponse for both leader and follower
            {
                Assertions.assertFalse(nodeInLeader.handleHbResponse(hbResponse, false));
                Assertions.assertTrue(nodeInLeader.isAlive());
                Assertions.assertEquals(ComputeNode.Status.OK, nodeInLeader.getStatus());

                Assertions.assertFalse(nodeInFollower.handleHbResponse(generateReplayResponse(hbResponse), true));
                Assertions.assertTrue(nodeInFollower.isAlive());
                Assertions.assertEquals(ComputeNode.Status.OK, nodeInFollower.getStatus());
            }

            // second OK hbResponse for both leader and follower
            {
                Assertions.assertFalse(nodeInLeader.handleHbResponse(hbResponse, false));
                Assertions.assertTrue(nodeInLeader.isAlive());
                Assertions.assertEquals(ComputeNode.Status.OK, nodeInLeader.getStatus());

                Assertions.assertFalse(nodeInFollower.handleHbResponse(generateReplayResponse(hbResponse), true));
                Assertions.assertTrue(nodeInFollower.isAlive());
                Assertions.assertEquals(ComputeNode.Status.OK, nodeInFollower.getStatus());
            }

            // first shutdown hbResponse
            {
                BackendHbResponse shutdownResponse =
                        new BackendHbResponse(nodeInLeader.getId(), TStatusCode.SHUTDOWN, "BE is in shutting down");
                new Expectations(resourceUsageMonitor) {
                    {
                        resourceUsageMonitor.notifyBackendDead();
                        times = 2; // one for leader and one for the follower
                    }
                };
                new Expectations(coordinatorMonitor) {
                    {
                        coordinatorMonitor.addDeadBackend(anyLong);
                        times = 0; // should not call at all
                    }
                };
                Assertions.assertTrue(nodeInLeader.handleHbResponse(shutdownResponse, false));
                Assertions.assertFalse(nodeInLeader.isAlive());
                Assertions.assertEquals(ComputeNode.Status.SHUTDOWN, nodeInLeader.getStatus());
                Assertions.assertEquals(shutdownResponse.getHbTime(), nodeInLeader.getLastUpdateMs());

                Assertions.assertTrue(nodeInFollower.handleHbResponse(generateReplayResponse(shutdownResponse), true));
                Assertions.assertFalse(nodeInFollower.isAlive());
                Assertions.assertEquals(ComputeNode.Status.SHUTDOWN, nodeInFollower.getStatus());
                Assertions.assertEquals(shutdownResponse.getHbTime(), nodeInFollower.getLastUpdateMs());
            }
            // second shutdown hbResponse
            {
                BackendHbResponse shutdownResponse =
                        new BackendHbResponse(nodeInLeader.getId(), TStatusCode.SHUTDOWN, "BE is in shutting down");
                // triggers nothing
                new Expectations(resourceUsageMonitor) {
                    {
                        resourceUsageMonitor.notifyBackendDead();
                        times = 0;
                    }
                };
                new Expectations(coordinatorMonitor) {
                    {
                        coordinatorMonitor.addDeadBackend(anyLong);
                        times = 0;
                    }
                };
                Assertions.assertTrue(nodeInLeader.handleHbResponse(shutdownResponse, false));
                Assertions.assertFalse(nodeInLeader.isAlive());
                Assertions.assertEquals(ComputeNode.Status.SHUTDOWN, nodeInLeader.getStatus());
                Assertions.assertEquals(shutdownResponse.getHbTime(), nodeInLeader.getLastUpdateMs());

                Assertions.assertTrue(nodeInFollower.handleHbResponse(generateReplayResponse(shutdownResponse), true));
                Assertions.assertFalse(nodeInFollower.isAlive());
                Assertions.assertEquals(ComputeNode.Status.SHUTDOWN, nodeInFollower.getStatus());
                Assertions.assertEquals(shutdownResponse.getHbTime(), nodeInFollower.getLastUpdateMs());
            }
            // first Error hbResponse
            {
                long hbTime = nodeInLeader.getLastUpdateMs();
                BackendHbResponse errorResponse =
                        new BackendHbResponse(nodeInLeader.getId(), TStatusCode.THRIFT_RPC_ERROR, "rpc error");
                // triggers nothing
                new Expectations(resourceUsageMonitor) {
                    {
                        resourceUsageMonitor.notifyBackendDead();
                        times = 0;
                    }
                };
                new Expectations(coordinatorMonitor) {
                    {
                        coordinatorMonitor.addDeadBackend(anyLong);
                        times = 0;
                    }
                };
                Assertions.assertTrue(nodeInLeader.handleHbResponse(errorResponse, false));
                Assertions.assertFalse(nodeInLeader.isAlive());
                Assertions.assertEquals(ComputeNode.Status.SHUTDOWN, nodeInLeader.getStatus());
                // lastUpdateMs not updated
                Assertions.assertNotEquals(errorResponse.getHbTime(), nodeInFollower.getLastUpdateMs());
                Assertions.assertEquals(hbTime, nodeInFollower.getLastUpdateMs());

                Assertions.assertTrue(nodeInFollower.handleHbResponse(generateReplayResponse(errorResponse), true));
                Assertions.assertFalse(nodeInFollower.isAlive());
                Assertions.assertEquals(ComputeNode.Status.SHUTDOWN, nodeInFollower.getStatus());
                Assertions.assertNotEquals(errorResponse.getHbTime(), nodeInFollower.getLastUpdateMs());
                Assertions.assertEquals(hbTime, nodeInFollower.getLastUpdateMs());
            }
            // second Error hbResponse
            {
                long hbTime = nodeInLeader.getLastUpdateMs();
                BackendHbResponse errorResponse =
                        new BackendHbResponse(nodeInLeader.getId(), TStatusCode.THRIFT_RPC_ERROR, "rpc error");
                new Expectations(resourceUsageMonitor) {
                    {
                        resourceUsageMonitor.notifyBackendDead();
                        times = 0;
                    }
                };
                new Expectations(coordinatorMonitor) {
                    {
                        coordinatorMonitor.addDeadBackend(anyLong);
                        times = 2;
                    }
                };
                Assertions.assertTrue(nodeInLeader.handleHbResponse(errorResponse, false));
                Assertions.assertFalse(nodeInLeader.isAlive());
                Assertions.assertEquals(ComputeNode.Status.DISCONNECTED, nodeInLeader.getStatus());
                // lastUpdateMs not updated
                Assertions.assertNotEquals(errorResponse.getHbTime(), nodeInFollower.getLastUpdateMs());
                Assertions.assertEquals(hbTime, nodeInFollower.getLastUpdateMs());

                Assertions.assertTrue(nodeInFollower.handleHbResponse(generateReplayResponse(errorResponse), true));
                Assertions.assertFalse(nodeInFollower.isAlive());
                Assertions.assertEquals(ComputeNode.Status.DISCONNECTED, nodeInFollower.getStatus());
                Assertions.assertNotEquals(errorResponse.getHbTime(), nodeInFollower.getLastUpdateMs());
                Assertions.assertEquals(hbTime, nodeInFollower.getLastUpdateMs());
            }
        } finally {
            Config.heartbeat_retry_times = oldHeartbeatRetry;
        }
    }

    private static class VerifyComputeNodeStatus {
        public boolean isAlive;
        public HeartbeatResponse.AliveStatus aliveStatus;
        public ComputeNode.Status status;

        public VerifyComputeNodeStatus() {
            // nothing
        }
        public VerifyComputeNodeStatus(boolean isAlive, HeartbeatResponse.AliveStatus aliveStatus, ComputeNode.Status status) {
            this.isAlive = isAlive;
            this.aliveStatus = aliveStatus;
            this.status = status;
        }
    }

    @Test
    public void testRpcErrorReplayRetryAndAliveStatusMismatch() throws InterruptedException {
        int prevHeartbeatRetryTimes = Config.heartbeat_retry_times;
        Config.heartbeat_retry_times = 3;
        ComputeNode node = new ComputeNode();

        List<BackendHbResponse> replayResponses = new ArrayList<>();
        List<VerifyComputeNodeStatus> verifyReplayNodeStatus = new ArrayList<>();

        BackendHbResponse hbResponse =
                new BackendHbResponse(node.getId(), node.getBePort(), node.getHttpPort(), node.getBrpcPort(),
                        node.getStarletPort(), System.currentTimeMillis(), node.getVersion(), node.getCpuCores(), 0);

        node.handleHbResponse(hbResponse, false);

        { // regular HbResponse
            Assertions.assertFalse(node.handleHbResponse(hbResponse, false));
            Assertions.assertTrue(node.isAlive());
            Assertions.assertEquals(ComputeNode.Status.OK, node.getStatus());

            verifyReplayNodeStatus.add(
                    new VerifyComputeNodeStatus(node.isAlive(), hbResponse.aliveStatus, node.getStatus()));
            replayResponses.add(generateReplayResponse(hbResponse));
        }

        // 4 hbResponses
        // the first 3 hbResponses still record the node as ALIVE
        // the 4th hbResponses records the node as NOT_ALIVE
        for (int i = 0; i <= Config.heartbeat_retry_times; ++i) {
            BackendHbResponse errorResponse =
                    new BackendHbResponse(node.getId(), TStatusCode.INTERNAL_ERROR, "Internal Error");
            Assertions.assertTrue(node.handleHbResponse(errorResponse, false));

            VerifyComputeNodeStatus verifyStatus = new VerifyComputeNodeStatus();
            verifyStatus.isAlive = node.isAlive();
            verifyStatus.status = node.getStatus();

            if (i == Config.heartbeat_retry_times) {
                Assertions.assertFalse(node.isAlive());
                Assertions.assertEquals(HeartbeatResponse.AliveStatus.NOT_ALIVE, errorResponse.aliveStatus);
                verifyStatus.aliveStatus = HeartbeatResponse.AliveStatus.NOT_ALIVE;
            } else {
                Assertions.assertTrue(node.isAlive());
                Assertions.assertEquals(HeartbeatResponse.AliveStatus.ALIVE, errorResponse.aliveStatus);
                verifyStatus.aliveStatus = HeartbeatResponse.AliveStatus.ALIVE;
            }
            replayResponses.add(generateReplayResponse(errorResponse));
            verifyReplayNodeStatus.add(verifyStatus);
            // delay a few milliseconds
            Thread.sleep(1);
        }

        // now reduce the retry config to 2
        // the first 2 hbResponses still detect the node as ALIVE
        // the 3th hbResponse will mark the node as NOT_ALIVE but then dictated by the aliveStatus, force to ALIVE
        // the 4th hbResponse will mark the node as NOT_ALIVE
        Config.heartbeat_retry_times = Config.heartbeat_retry_times - 1;
        ComputeNode replayNode = new ComputeNode();
        Assertions.assertEquals(replayResponses.size(), verifyReplayNodeStatus.size());
        for (int i = 0; i < replayResponses.size(); ++i) {
            // even though the `heartbeat_retry_times` changed, the replay result
            // should be consistent with the one when generating the edit log.
            BackendHbResponse hb = replayResponses.get(i);
            VerifyComputeNodeStatus verifyStatus = verifyReplayNodeStatus.get(i);

            replayNode.handleHbResponse(hb, true);
            Assertions.assertEquals(verifyStatus.isAlive, replayNode.isAlive());
            Assertions.assertEquals(verifyStatus.status, replayNode.getStatus());
            Assertions.assertEquals(verifyStatus.aliveStatus, hb.aliveStatus);
        }

        Config.heartbeat_retry_times = prevHeartbeatRetryTimes;
    }

    void verifyNodeAliveAndStatus(ComputeNode node, boolean expectedAlive, ComputeNode.Status expectedStatus) {
        Assertions.assertEquals(expectedAlive, node.isAlive());
        Assertions.assertEquals(expectedStatus, node.getStatus());
    }

    @Test
    public void testSetAliveInterface() {
        ComputeNode node = new ComputeNode();
        verifyNodeAliveAndStatus(node, false, ComputeNode.Status.CONNECTING);
        Assertions.assertTrue(node.setAlive(true));
        verifyNodeAliveAndStatus(node, true, ComputeNode.Status.OK);
        // set again, nothing changed
        Assertions.assertFalse(node.setAlive(true));
        verifyNodeAliveAndStatus(node, true, ComputeNode.Status.OK);

        Assertions.assertTrue(node.setAlive(false));
        verifyNodeAliveAndStatus(node, false, ComputeNode.Status.DISCONNECTED);
        // set again, nothing changed
        Assertions.assertFalse(node.setAlive(false));
        verifyNodeAliveAndStatus(node, false, ComputeNode.Status.DISCONNECTED);

        node = new ComputeNode();
        // isAlive: true, Status: Connecting
        node.getIsAlive().set(true);
        // setAlive will only change the alive variable, keep the status unchanged
        Assertions.assertTrue(node.setAlive(false));
        verifyNodeAliveAndStatus(node, false, ComputeNode.Status.CONNECTING);
    }

    BackendHbResponse generateHbResponse(ComputeNode node, TStatusCode tStatusCode, long rebootTimeSecs) {
        if (tStatusCode != TStatusCode.OK) {
            return new BackendHbResponse(node.getId(), tStatusCode, "Unknown Error");
        }
        BackendHbResponse hbResponse =
                new BackendHbResponse(node.getId(), node.getBePort(), node.getHttpPort(), node.getBrpcPort(),
                        node.getStarletPort(), System.currentTimeMillis(), node.getVersion(), node.getCpuCores(), 0);
        hbResponse.setRebootTime(rebootTimeSecs);
        return hbResponse;
    }

    @Test
    public void testComputeNodeLastStartTimeUpdate() {
        int previousRetryTimes = Config.heartbeat_retry_times;
        // no retry, set to not_alive for the first hb failure
        Config.heartbeat_retry_times = 0;

        long nodeId = 1000;
        ComputeNode node = new ComputeNode(nodeId, "127.0.0.1", 9050);
        long rebootTimeA = System.currentTimeMillis() / 1000 - 60;
        BackendHbResponse hbResponse;

        hbResponse = generateHbResponse(node, TStatusCode.OK, rebootTimeA);
        Assertions.assertTrue(node.handleHbResponse(hbResponse, false));
        Assertions.assertEquals(rebootTimeA * 1000, node.getLastStartTime());
        Assertions.assertTrue(node.isAlive());

        // simulate that a few intermittent heartbeat probing failures due to high load or unstable network.
        // FE marks the BE as dead and then the node is back alive
        hbResponse = generateHbResponse(node, TStatusCode.THRIFT_RPC_ERROR, 0);
        Assertions.assertTrue(node.handleHbResponse(hbResponse, false));
        Assertions.assertFalse(node.isAlive());
        // BE reports heartbeat with the same rebootTime
        hbResponse = generateHbResponse(node, TStatusCode.OK, rebootTimeA);
        Assertions.assertTrue(node.handleHbResponse(hbResponse, false));
        Assertions.assertTrue(node.isAlive());
        // reboot time should not change
        Assertions.assertEquals(rebootTimeA * 1000, node.getLastStartTime());

        // response an OK status, but the rebootTime changed.
        // This simulates the case that the BE is restarted quickly in between the two heartbeat probes.
        long rebootTimeB = System.currentTimeMillis() / 1000;
        hbResponse = generateHbResponse(node, TStatusCode.OK, rebootTimeB);
        Assertions.assertTrue(node.handleHbResponse(hbResponse, false));
        Assertions.assertTrue(node.isAlive());
        // reboot time changed
        Assertions.assertEquals(rebootTimeB * 1000, node.getLastStartTime());

        Config.heartbeat_retry_times = previousRetryTimes;
    }

    String removeJsonKeyFromJsonString(String jsonString, String key) {
        JSONObject jsonObject = new JSONObject(jsonString);
        jsonObject.remove(key);
        return jsonObject.toString();
    }

    @Test
    public void testComputeNodeStatusUpgradeCompatibility() {
        long nodeId = 1000;
        ComputeNode node = new ComputeNode(nodeId, "127.0.0.1", 9050);
        long rebootTime = System.currentTimeMillis() / 1000 - 60;
        BackendHbResponse hbResponse = generateHbResponse(node, TStatusCode.OK, rebootTime);
        Assertions.assertTrue(node.handleHbResponse(hbResponse, false));
        Assertions.assertEquals(ComputeNode.Status.OK, node.getStatus());
        Assertions.assertTrue(node.isAlive());
        Assertions.assertTrue(node.isAvailable());

        {
            String jsonString = GsonUtils.GSON.toJson(node);
            {
                // Replay the node from the jsonString, validate the gsonPostProcess doesn't have side effect
                ComputeNode reloadNode = GsonUtils.GSON.fromJson(jsonString, ComputeNode.class);
                Assertions.assertEquals(ComputeNode.Status.OK, reloadNode.getStatus());
                Assertions.assertTrue(reloadNode.isAlive());
                Assertions.assertTrue(reloadNode.isAvailable());
                // Receive CN heartbeat, can correctly handle it.
                hbResponse = generateHbResponse(node, TStatusCode.OK, rebootTime);
                reloadNode.handleHbResponse(hbResponse, false);
                Assertions.assertEquals(ComputeNode.Status.OK, reloadNode.getStatus());
                Assertions.assertTrue(reloadNode.isAlive());
                Assertions.assertTrue(reloadNode.isAvailable());
            }
            // Remove the "status" serialization from the jsonString to simulate the scenario where the node was
            // upgraded from an old version where there is no "status" field.
            String reducedJsonString = removeJsonKeyFromJsonString(jsonString, "status");
            {
                // Replay the node from the reducedJsonString
                ComputeNode reloadNode = GsonUtils.GSON.fromJson(reducedJsonString, ComputeNode.class);
                Assertions.assertEquals(ComputeNode.Status.OK, reloadNode.getStatus());
                Assertions.assertTrue(reloadNode.isAlive());
                Assertions.assertTrue(reloadNode.isAvailable());
                // Receive CN heartbeat, can correctly handle it.
                hbResponse = generateHbResponse(node, TStatusCode.OK, rebootTime);
                reloadNode.handleHbResponse(hbResponse, false);
                Assertions.assertEquals(ComputeNode.Status.OK, reloadNode.getStatus());
                Assertions.assertTrue(reloadNode.isAlive());
                Assertions.assertTrue(reloadNode.isAvailable());
            }
        }

        // Simulate a dead node and upgrade
        node.setAlive(false);
        Assertions.assertEquals(ComputeNode.Status.DISCONNECTED, node.getStatus());
        Assertions.assertFalse(node.isAlive());
        Assertions.assertFalse(node.isAvailable());

        {
            String jsonString = GsonUtils.GSON.toJson(node);
            {
                // Replay the node from the jsonString, validate the gsonPostProcess doesn't have side effect
                ComputeNode reloadNode = GsonUtils.GSON.fromJson(jsonString, ComputeNode.class);
                Assertions.assertEquals(ComputeNode.Status.DISCONNECTED, reloadNode.getStatus());
                Assertions.assertFalse(reloadNode.isAlive());
                Assertions.assertFalse(reloadNode.isAvailable());
                // Receive CN heartbeat, can correctly handle it.
                hbResponse = generateHbResponse(node, TStatusCode.OK, rebootTime);
                reloadNode.handleHbResponse(hbResponse, false);
                Assertions.assertEquals(ComputeNode.Status.OK, reloadNode.getStatus());
                Assertions.assertTrue(reloadNode.isAlive());
                Assertions.assertTrue(reloadNode.isAvailable());
            }
            // Remove the "status" serialization from the jsonString to simulate the scenario where the node was
            // upgraded from an old version where there is no "status" field.
            String reducedJsonString = removeJsonKeyFromJsonString(jsonString, "status");
            {
                // Replay the node from the reducedJsonString
                ComputeNode reloadNode = GsonUtils.GSON.fromJson(reducedJsonString, ComputeNode.class);
                // changed to CONNECTING, but it's fine
                Assertions.assertEquals(ComputeNode.Status.CONNECTING, reloadNode.getStatus());
                Assertions.assertFalse(reloadNode.isAlive());
                Assertions.assertFalse(reloadNode.isAvailable());
                // Receive CN heartbeat, can correctly handle it.
                hbResponse = generateHbResponse(node, TStatusCode.OK, rebootTime);
                reloadNode.handleHbResponse(hbResponse, false);
                Assertions.assertEquals(ComputeNode.Status.OK, reloadNode.getStatus());
                Assertions.assertTrue(reloadNode.isAlive());
                Assertions.assertTrue(reloadNode.isAvailable());
            }
        }
    }

    @Test
    public void testIsChangedWhenHeartbeatRetryTimeChanged() {
        int oldHeartbeatRetry = Config.heartbeat_retry_times;
        Config.heartbeat_retry_times = 3;
        long nodeId = 1020250724;
        ComputeNode cnNodeInLeader = new ComputeNode(nodeId, "127.0.0.1", 9050);
        ComputeNode cnNodeInFollower = new ComputeNode(nodeId, "127.0.0.1", 9050);

        Assertions.assertFalse(cnNodeInLeader.isAlive());
        Assertions.assertFalse(cnNodeInFollower.isAlive());

        // Generate a series of hbResponses in the following order
        // Leader:   OK | OK | ERR | OK | ERR | ERR | OK | ERR | ERR | ERR | OK
        // Follower:  N |  N |  Y  |  Y |  Y  |  Y  |  Y |  Y  |  Y  |   Y | Y
        List<TStatusCode> statusCodes = List.of(
                TStatusCode.OK,
                TStatusCode.OK,
                TStatusCode.INTERNAL_ERROR,
                TStatusCode.OK,
                TStatusCode.INTERNAL_ERROR,
                TStatusCode.INTERNAL_ERROR,
                TStatusCode.OK,
                TStatusCode.OK,
                TStatusCode.INTERNAL_ERROR,
                TStatusCode.INTERNAL_ERROR,
                TStatusCode.INTERNAL_ERROR,
                TStatusCode.INTERNAL_ERROR,
                TStatusCode.OK);
        List<Boolean> expectedIsChanged = List.of(
                true, // the first OK response, turn alive from false to true
                false, // OK
                true,  // ERR
                true,  // OK
                true,  // ERR
                true,  // ERR
                true,  // OK
                false, // OK, consecutive OKs should not change the state
                true,  // ERR
                true,  // ERR
                true,  // ERR
                true,  // ERR
                true   // OK
        );

        int i = 0;
        for (TStatusCode statusCode : statusCodes) {
            String identifier = String.format("i=%d, statusCode=%s", i, statusCode);
            BackendHbResponse hbResponse = generateHbResponse(cnNodeInLeader, statusCode, 0);
            boolean expectedChange = expectedIsChanged.get(i++);
            boolean isChanged = cnNodeInLeader.handleHbResponse(hbResponse, false);
            Assertions.assertEquals(expectedChange, isChanged, identifier);
            if (isChanged) {
                cnNodeInFollower.handleHbResponse(hbResponse, true);
            }
            Assertions.assertEquals(cnNodeInLeader.isAlive(), cnNodeInFollower.isAlive(), identifier);
            Assertions.assertEquals(getRetryHeartbeatTimes(cnNodeInLeader), getRetryHeartbeatTimes(cnNodeInFollower),
                    identifier);
        }
        Config.heartbeat_retry_times = oldHeartbeatRetry;
    }

    static int getRetryHeartbeatTimes(ComputeNode node) {
        return Deencapsulation.getField(node, "heartbeatRetryTimes");
    }

    // ==================== [Part B] drained state of a decommissioning node ====================

    private static void mockRunMode(RunMode runMode) {
        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return runMode;
            }
        };
    }

    private static void reportIdle(ComputeNode node) {
        node.updateResourceUsage(0, 100, 10);
        node.updateRemainingWork(0, 0, 0);
    }

    @Test
    public void testDecommissionStatusOfNodeThatIsNotDecommissioned() {
        mockRunMode(RunMode.SHARED_DATA);
        ComputeNode node = new ComputeNode(1, "127.0.0.1", 9050);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.NOT_DECOMMISSIONED, node.getDecommissionStatus());
        // nothing reported yet
        Assertions.assertEquals(-1, node.getNumRunningLoads());
        Assertions.assertEquals(-1, node.getNumRunningBackgroundTasks());
        Assertions.assertEquals(-1, node.getNumUnfetchedQueryResults());

        for (int i = 0; i < 5; i++) {
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.NOT_DECOMMISSIONED, node.getDecommissionStatus());
        }
        node.updateRemainingWork(3, 2, 1);
        Assertions.assertEquals(3, node.getNumRunningLoads());
        Assertions.assertEquals(2, node.getNumRunningBackgroundTasks());
        Assertions.assertEquals(1, node.getNumUnfetchedQueryResults());
    }

    @Test
    public void testDecommissionStatusInSharedNothing() {
        mockRunMode(RunMode.SHARED_NOTHING);
        Backend backend = new Backend(1, "127.0.0.1", 9050);
        backend.setDecommissioned(true);
        for (int i = 0; i < 5; i++) {
            reportIdle(backend);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.NOT_DECOMMISSIONED, backend.getDecommissionStatus());
        }
    }

    @Test
    public void testDrainedAfterTwoIdleReportsSinceTheMark() {
        mockRunMode(RunMode.SHARED_DATA);
        for (ComputeNode node : ImmutableList.of(new ComputeNode(1, "127.0.0.1", 9050),
                new Backend(2, "127.0.0.2", 9050))) {
            // Reports received before the mark do not count, however many and however idle.
            for (int i = 0; i < 5; i++) {
                reportIdle(node);
            }
            Assertions.assertTrue(node.setDecommissioned(true));
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());

            // One idle report is not enough: a request planned before the mark may still be on its way.
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());
            for (int i = 0; i < 5; i++) {
                reportIdle(node);
                Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());
            }

            // Setting the mark the node already has, as the replay of a second log does, keeps what was counted.
            Assertions.assertFalse(node.setDecommissioned(true));
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());
        }
    }

    @Test
    public void testNonIdleReportRestartsTheCount() {
        mockRunMode(RunMode.SHARED_DATA);
        // {running queries, running loads, running background tasks, unfetched query results}
        long[][] busyReports = {
                {1, 0, 0, 0}, {0, 1, 0, 0}, {0, 0, 1, 0}, {0, 0, 0, 1}, {4, 3, 2, 1}
        };
        for (long[] busy : busyReports) {
            ComputeNode node = new ComputeNode(1, "127.0.0.1", 9050);
            node.setDecommissioned(true);

            reportIdle(node);
            node.updateResourceUsage((int) busy[0], 100, 10);
            node.updateRemainingWork(busy[1], busy[2], busy[3]);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
            Assertions.assertEquals(busy[1], node.getNumRunningLoads());
            Assertions.assertEquals(busy[2], node.getNumRunningBackgroundTasks());
            Assertions.assertEquals(busy[3], node.getNumUnfetchedQueryResults());
            // the idle report before the busy one is forgotten
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus(),
                    Arrays.toString(busy));
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());

            // a drained node that reports work again is draining again
            node.updateResourceUsage((int) busy[0], 100, 10);
            node.updateRemainingWork(busy[1], busy[2], busy[3]);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus(),
                    Arrays.toString(busy));
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());
        }
    }

    // A node of a version that does not report the three numbers is never taken as drained.
    @Test
    public void testReportWithUnsetFieldsIsNotIdle() {
        mockRunMode(RunMode.SHARED_DATA);
        long[][] unsetReports = {
                {-1, -1, -1}, {-1, 0, 0}, {0, -1, 0}, {0, 0, -1}
        };
        for (long[] unset : unsetReports) {
            ComputeNode node = new ComputeNode(1, "127.0.0.1", 9050);
            node.setDecommissioned(true);
            for (int i = 0; i < 5; i++) {
                node.updateResourceUsage(0, 100, 10);
                node.updateRemainingWork(unset[0], unset[1], unset[2]);
                Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus(),
                        Arrays.toString(unset));
            }

            // and such a report restarts the count like a busy one
            reportIdle(node);
            node.updateRemainingWork(unset[0], unset[1], unset[2]);
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());
        }
    }

    @Test
    public void testCancelAndMarkAgainStartsFromDraining() {
        mockRunMode(RunMode.SHARED_DATA);
        ComputeNode node = new ComputeNode(1, "127.0.0.1", 9050);
        node.setDecommissioned(true);
        reportIdle(node);
        reportIdle(node);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());

        node.setDecommissioned(false);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.NOT_DECOMMISSIONED, node.getDecommissionStatus());
        reportIdle(node);
        reportIdle(node);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.NOT_DECOMMISSIONED, node.getDecommissionStatus());

        node.setDecommissioned(true);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
        reportIdle(node);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
        reportIdle(node);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());

        // cancelled after one idle report: that report is not carried over to the next decommission
        node.setDecommissioned(false);
        node.setDecommissioned(true);
        reportIdle(node);
        node.setDecommissioned(false);
        node.setDecommissioned(true);
        reportIdle(node);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
    }

    // The drained state is derived from the reports: after a restart or a leader change it is counted again.
    @Test
    public void testDrainedStateIsNotPersisted() {
        mockRunMode(RunMode.SHARED_DATA);
        ComputeNode node = new ComputeNode(1, "127.0.0.1", 9050);
        node.setDecommissioned(true);
        node.updateRemainingWork(0, 0, 0);
        node.updateRemainingWork(0, 0, 0);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());

        String json = GsonUtils.GSON.toJson(node);
        ComputeNode loaded = GsonUtils.GSON.fromJson(json, ComputeNode.class);
        Assertions.assertTrue(loaded.isDecommissioned());
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, loaded.getDecommissionStatus());
        Assertions.assertEquals(-1, loaded.getNumRunningLoads());
        Assertions.assertEquals(-1, loaded.getNumRunningBackgroundTasks());
        Assertions.assertEquals(-1, loaded.getNumUnfetchedQueryResults());

        loaded.updateRemainingWork(0, 0, 0);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, loaded.getDecommissionStatus());
        loaded.updateRemainingWork(0, 0, 0);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, loaded.getDecommissionStatus());
    }

    // ==================== handover of the tablets of a decommissioning node ====================

    private static ComputeNode newDecommissionedNodeWithWorker() {
        ComputeNode node = new ComputeNode(1, "127.0.0.1", 9050);
        node.setStarletPort(9070);
        node.setDecommissioned(true);
        return node;
    }

    private static void setHandoverProgress(ComputeNode node, long pendingShards) {
        node.updateHandoverProgress(node.beginHandoverRefresh(System.currentTimeMillis(), 0), pendingShards, 0, "");
    }

    @Test
    public void testNeedsHandover() {
        mockRunMode(RunMode.SHARED_DATA);
        ComputeNode node = new ComputeNode(1, "127.0.0.1", 9050);
        Assertions.assertFalse(node.needsHandover());
        node.setDecommissioned(true);
        // no StarMgr worker before the starlet port is reported
        Assertions.assertFalse(node.needsHandover());
        Assertions.assertEquals(-1, node.beginHandoverRefresh(1000, 0));
        node.setStarletPort(9070);
        Assertions.assertTrue(node.needsHandover());
        node.setDecommissioned(false);
        Assertions.assertFalse(node.needsHandover());
        Assertions.assertEquals(-1, node.beginHandoverRefresh(1000, 0));

        mockRunMode(RunMode.SHARED_NOTHING);
        Backend backend = new Backend(2, "127.0.0.2", 9050);
        backend.setStarletPort(9070);
        backend.setDecommissioned(true);
        Assertions.assertFalse(backend.needsHandover());
        Assertions.assertEquals(-1, backend.beginHandoverRefresh(1000, 0));
    }

    @Test
    public void testUnknownHandoverProgressIsNotDrained() {
        mockRunMode(RunMode.SHARED_DATA);
        ComputeNode node = newDecommissionedNodeWithWorker();
        Assertions.assertEquals(-1, node.getPendingShards());
        Assertions.assertEquals(-1, node.getWarmingReplicas());
        Assertions.assertEquals("", node.getDrainBlockedReason());

        // StarMgr was not asked yet
        for (int i = 0; i < 5; i++) {
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
        }
        // StarMgr was asked and does not know
        node.updateHandoverProgress(node.beginHandoverRefresh(1000, 0), -1, -1, null);
        Assertions.assertEquals("", node.getDrainBlockedReason());
        for (int i = 0; i < 5; i++) {
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
        }
    }

    @Test
    public void testPendingShardsAreNotDrained() {
        mockRunMode(RunMode.SHARED_DATA);
        ComputeNode node = newDecommissionedNodeWithWorker();
        node.updateHandoverProgress(node.beginHandoverRefresh(1000, 0), 12, 3, "no worker has enough space");
        Assertions.assertEquals(12, node.getPendingShards());
        Assertions.assertEquals(3, node.getWarmingReplicas());
        Assertions.assertEquals("no worker has enough space", node.getDrainBlockedReason());
        for (int i = 0; i < 5; i++) {
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
        }
    }

    @Test
    public void testDrainedAfterTwoIdleReportsSinceTheHandover() {
        mockRunMode(RunMode.SHARED_DATA);
        ComputeNode node = newDecommissionedNodeWithWorker();
        // Idle reports received before the handover is complete do not count, however many.
        for (int i = 0; i < 5; i++) {
            reportIdle(node);
        }
        setHandoverProgress(node, 1);
        for (int i = 0; i < 5; i++) {
            reportIdle(node);
        }
        setHandoverProgress(node, 0);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());

        reportIdle(node);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
        reportIdle(node);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());

        // the same answer again keeps what was counted
        setHandoverProgress(node, 0);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());

        // a busy report restarts the count, the handover stays complete
        node.updateResourceUsage(1, 100, 10);
        node.updateRemainingWork(0, 0, 0);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
        reportIdle(node);
        reportIdle(node);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());
    }

    @Test
    public void testHandoverNoLongerCompleteRestartsTheCount() {
        mockRunMode(RunMode.SHARED_DATA);
        // pending shards again, and unknown
        for (long pendingShards : new long[] {4, -1}) {
            ComputeNode node = newDecommissionedNodeWithWorker();
            setHandoverProgress(node, 0);
            reportIdle(node);
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());

            setHandoverProgress(node, pendingShards);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
            reportIdle(node);
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());

            // complete again: the idle reports counted before are forgotten
            setHandoverProgress(node, 0);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());
        }
    }

    @Test
    public void testChangingTheMarkResetsTheHandoverProgress() {
        mockRunMode(RunMode.SHARED_DATA);
        ComputeNode node = newDecommissionedNodeWithWorker();
        node.updateHandoverProgress(node.beginHandoverRefresh(1000, 0), 0, 2, "blocked");
        reportIdle(node);
        reportIdle(node);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());

        node.setDecommissioned(false);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.NOT_DECOMMISSIONED, node.getDecommissionStatus());
        Assertions.assertEquals(-1, node.getPendingShards());
        Assertions.assertEquals(-1, node.getWarmingReplicas());
        Assertions.assertEquals("", node.getDrainBlockedReason());

        // the progress of the earlier decommission is not carried over to the next one
        node.setDecommissioned(true);
        Assertions.assertEquals(-1, node.getPendingShards());
        reportIdle(node);
        reportIdle(node);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
    }

    @Test
    public void testHandoverRefreshIsThrottled() {
        mockRunMode(RunMode.SHARED_DATA);
        ComputeNode node = newDecommissionedNodeWithWorker();
        // the first one is never held back
        Assertions.assertTrue(node.beginHandoverRefresh(1000, 5000) >= 0);
        Assertions.assertEquals(-1, node.beginHandoverRefresh(1001, 5000));
        Assertions.assertEquals(-1, node.beginHandoverRefresh(5999, 5000));
        Assertions.assertTrue(node.beginHandoverRefresh(6000, 5000) >= 0);
        Assertions.assertEquals(-1, node.beginHandoverRefresh(6001, 5000));

        // a new mark is fetched for at once
        node.setDecommissioned(false);
        node.setDecommissioned(true);
        Assertions.assertTrue(node.beginHandoverRefresh(6002, 5000) >= 0);
    }

    // An answer StarMgr gave before the mark changed says nothing about the decommission that followed.
    @Test
    public void testHandoverProgressOfAnEarlierMarkIsDropped() {
        mockRunMode(RunMode.SHARED_DATA);
        ComputeNode node = newDecommissionedNodeWithWorker();
        long epoch = node.beginHandoverRefresh(1000, 5000);
        node.setDecommissioned(false);
        node.updateHandoverProgress(epoch, 0, 0, "");
        Assertions.assertEquals(-1, node.getPendingShards());

        node.setDecommissioned(true);
        node.updateHandoverProgress(epoch, 0, 0, "");
        Assertions.assertEquals(-1, node.getPendingShards());
        reportIdle(node);
        reportIdle(node);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
    }

    @Test
    public void testHandoverProgressIsNotPersisted() {
        mockRunMode(RunMode.SHARED_DATA);
        ComputeNode node = newDecommissionedNodeWithWorker();
        node.updateHandoverProgress(node.beginHandoverRefresh(1000, 0), 0, 2, "blocked");
        reportIdle(node);
        reportIdle(node);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus());

        ComputeNode loaded = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(node), ComputeNode.class);
        Assertions.assertTrue(loaded.needsHandover());
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, loaded.getDecommissionStatus());
        Assertions.assertEquals(-1, loaded.getPendingShards());
        Assertions.assertEquals(-1, loaded.getWarmingReplicas());
        Assertions.assertEquals("", loaded.getDrainBlockedReason());
    }

    // ==================== drain time limit of a decommissioning node ====================

    private static final long START_MS = 1_700_000_000_000L;

    private static void withMaxDrainTimeSec(long seconds, Runnable test) {
        long saved = Config.decommission_max_drain_time_sec;
        Config.decommission_max_drain_time_sec = seconds;
        try {
            test.run();
        } finally {
            Config.decommission_max_drain_time_sec = saved;
        }
    }

    private static ComputeNode newNodeDecommissionedAt(long startMs) {
        ComputeNode node = new ComputeNode(1, "127.0.0.1", 9050);
        node.setStarletPort(9070);
        node.setDecommissioned(true);
        node.setDecommissionStartTimeMs(startMs);
        return node;
    }

    @Test
    public void testDrainTimeout() {
        mockRunMode(RunMode.SHARED_DATA);
        ComputeNode node = newNodeDecommissionedAt(START_MS);
        Assertions.assertEquals(START_MS, node.getDecommissionStartTimeMs());
        Assertions.assertEquals(START_MS, node.getDrainStartTimeMs());

        withMaxDrainTimeSec(100, () -> {
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus(START_MS));
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING,
                    node.getDecommissionStatus(START_MS + 99_999));
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT,
                    node.getDecommissionStatus(START_MS + 100_000));
            // asked again: still timed out
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT,
                    node.getDecommissionStatus(START_MS + 100_001));
            // the status without a time uses the clock, which is far past the start
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT, node.getDecommissionStatus());
        });
    }

    @Test
    public void testNoDrainTimeoutWithoutLimit() {
        mockRunMode(RunMode.SHARED_DATA);
        ComputeNode node = newNodeDecommissionedAt(START_MS);
        // the default
        Assertions.assertEquals(0, Config.decommission_max_drain_time_sec);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING,
                node.getDecommissionStatus(START_MS + 365L * 86400 * 1000));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus());
        withMaxDrainTimeSec(-1, () -> Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING,
                node.getDecommissionStatus(START_MS + 365L * 86400 * 1000)));
    }

    @Test
    public void testDrainTimeoutFollowsTheConfig() {
        mockRunMode(RunMode.SHARED_DATA);
        ComputeNode node = newNodeDecommissionedAt(START_MS);
        long nowMs = START_MS + 150_000;

        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus(nowMs));
        withMaxDrainTimeSec(100, () ->
                Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT, node.getDecommissionStatus(nowMs)));
        // a longer limit
        withMaxDrainTimeSec(200, () ->
                Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus(nowMs)));
        withMaxDrainTimeSec(150, () ->
                Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT, node.getDecommissionStatus(nowMs)));
        // no limit again
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, node.getDecommissionStatus(nowMs));
    }

    @Test
    public void testDrainedWinsOverDrainTimeout() {
        mockRunMode(RunMode.SHARED_DATA);
        withMaxDrainTimeSec(100, () -> {
            // drained before the limit: stays drained after it
            ComputeNode node = newNodeDecommissionedAt(START_MS);
            setHandoverProgress(node, 0);
            reportIdle(node);
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, node.getDecommissionStatus(START_MS + 1000));
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED,
                    node.getDecommissionStatus(START_MS + 500_000));

            // work again after the limit
            node.updateResourceUsage(1, 100, 10);
            node.updateRemainingWork(0, 0, 0);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT,
                    node.getDecommissionStatus(START_MS + 500_000));
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING,
                    node.getDecommissionStatus(START_MS + 1000));

            // drained after the limit
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT,
                    node.getDecommissionStatus(START_MS + 500_000));
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED,
                    node.getDecommissionStatus(START_MS + 500_000));
        });
    }

    // The timeout only changes the status: the handover progress and the counters are still kept up to date.
    @Test
    public void testDrainTimeoutKeepsTheProgress() {
        mockRunMode(RunMode.SHARED_DATA);
        withMaxDrainTimeSec(100, () -> {
            ComputeNode node = newNodeDecommissionedAt(START_MS);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT,
                    node.getDecommissionStatus(START_MS + 500_000));
            Assertions.assertTrue(node.needsHandover());
            Assertions.assertTrue(node.beginHandoverRefresh(START_MS + 500_000, 5000) >= 0);
            setHandoverProgress(node, 7);
            node.updateRemainingWork(3, 2, 1);
            Assertions.assertEquals(7, node.getPendingShards());
            Assertions.assertEquals(3, node.getNumRunningLoads());
            Assertions.assertEquals(2, node.getNumRunningBackgroundTasks());
            Assertions.assertEquals(1, node.getNumUnfetchedQueryResults());
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT,
                    node.getDecommissionStatus(START_MS + 500_000));
        });
    }

    @Test
    public void testCancelClearsTheDecommissionStartTime() {
        mockRunMode(RunMode.SHARED_DATA);
        withMaxDrainTimeSec(100, () -> {
            ComputeNode node = newNodeDecommissionedAt(START_MS);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT,
                    node.getDecommissionStatus(START_MS + 500_000));

            node.setDecommissioned(false);
            Assertions.assertEquals(0, node.getDecommissionStartTimeMs());
            Assertions.assertEquals(0, node.getDrainStartTimeMs());
            Assertions.assertEquals(ComputeNode.DecommissionStatus.NOT_DECOMMISSIONED,
                    node.getDecommissionStatus(START_MS + 500_000));

            // a later decommission starts the clock again
            node.setDecommissioned(true);
            node.setDecommissionStartTimeMs(START_MS + 500_000);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING,
                    node.getDecommissionStatus(START_MS + 500_000));
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING,
                    node.getDecommissionStatus(START_MS + 599_999));
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT,
                    node.getDecommissionStatus(START_MS + 600_000));

            // setting the mark the node already has keeps the start time
            Assertions.assertFalse(node.setDecommissioned(true));
            Assertions.assertEquals(START_MS + 500_000, node.getDecommissionStartTimeMs());
        });
    }

    // A node that was marked by a version that did not record the start time does not time out at once: the limit
    // is counted from the first time its drain is looked at.
    @Test
    public void testDrainTimeoutOfNodeWithoutStartTime() {
        mockRunMode(RunMode.SHARED_DATA);
        withMaxDrainTimeSec(100, () -> {
            ComputeNode node = new ComputeNode(1, "127.0.0.1", 9050);
            node.setDecommissioned(true);
            ComputeNode loaded = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(node), ComputeNode.class);
            Assertions.assertTrue(loaded.isDecommissioned());
            Assertions.assertEquals(0, loaded.getDecommissionStartTimeMs());

            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, loaded.getDecommissionStatus(START_MS));
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING,
                    loaded.getDecommissionStatus(START_MS + 99_999));
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT,
                    loaded.getDecommissionStatus(START_MS + 100_000));
            // nothing is made up for the persisted value
            Assertions.assertEquals(0, loaded.getDecommissionStartTimeMs());
            Assertions.assertEquals(START_MS, loaded.getDrainStartTimeMs());

            // a start time that arrives later is the one that counts
            loaded.setDecommissionStartTimeMs(START_MS + 50_000);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING,
                    loaded.getDecommissionStatus(START_MS + 100_000));
        });
    }

    @Test
    public void testNoDrainTimeoutInSharedNothing() {
        mockRunMode(RunMode.SHARED_NOTHING);
        withMaxDrainTimeSec(100, () -> {
            Backend backend = new Backend(1, "127.0.0.1", 9050);
            backend.setDecommissioned(true);
            Assertions.assertEquals(0, backend.getDecommissionStartTimeMs());
            Assertions.assertEquals(0, backend.getDrainStartTimeMs());
            Assertions.assertEquals(ComputeNode.DecommissionStatus.NOT_DECOMMISSIONED,
                    backend.getDecommissionStatus(START_MS + 500_000));
            Assertions.assertEquals(ComputeNode.DecommissionStatus.NOT_DECOMMISSIONED, backend.getDecommissionStatus());
        });
    }

    @Test
    public void testNotDecommissionedNodeDoesNotTimeOut() {
        mockRunMode(RunMode.SHARED_DATA);
        withMaxDrainTimeSec(100, () -> {
            ComputeNode node = new ComputeNode(1, "127.0.0.1", 9050);
            reportIdle(node);
            Assertions.assertEquals(ComputeNode.DecommissionStatus.NOT_DECOMMISSIONED, node.getDecommissionStatus());
            Assertions.assertEquals(0, node.getDrainStartTimeMs());
        });
    }

    // The start time is kept by both image formats, and a node of an image written before it existed has none.
    @Test
    public void testDecommissionStartTimeIsPersisted() {
        mockRunMode(RunMode.SHARED_DATA);
        for (ComputeNode node : ImmutableList.of(new ComputeNode(1, "127.0.0.1", 9050),
                new Backend(2, "127.0.0.2", 9050))) {
            Assertions.assertEquals(0, node.getDecommissionStartTimeMs());
            node.setDecommissioned(true);
            node.setDecommissionStartTimeMs(START_MS);

            ComputeNode fromJson = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(node), node.getClass());
            Assertions.assertTrue(fromJson.isDecommissioned());
            Assertions.assertEquals(START_MS, fromJson.getDecommissionStartTimeMs());
            ComputeNode fromProto = node instanceof Backend
                    ? Backend.fromProto(((Backend) node).toBackendProto())
                    : ComputeNode.fromProto(node.toComputeNodeProto());
            Assertions.assertTrue(fromProto.isDecommissioned());
            Assertions.assertEquals(START_MS, fromProto.getDecommissionStartTimeMs());
            withMaxDrainTimeSec(100, () -> {
                for (ComputeNode loaded : ImmutableList.of(fromJson, fromProto)) {
                    Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING,
                            loaded.getDecommissionStatus(START_MS + 99_999));
                    Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT,
                            loaded.getDecommissionStatus(START_MS + 100_000));
                }
            });
        }

        ComputeNode node = newNodeDecommissionedAt(START_MS);
        JSONObject json = new JSONObject(GsonUtils.GSON.toJson(node));
        Assertions.assertEquals(START_MS, json.getLong("decommissionStartTimeMs"));
        json.remove("decommissionStartTimeMs");
        ComputeNode oldJsonNode = GsonUtils.GSON.fromJson(json.toString(), ComputeNode.class);
        Assertions.assertTrue(oldJsonNode.isDecommissioned());
        Assertions.assertEquals(0, oldJsonNode.getDecommissionStartTimeMs());

        ComputeNodePB proto = node.toComputeNodeProto();
        Assertions.assertTrue(proto.getCore().hasDecommissionStartTimeMs());
        ComputeNodePB oldProto = ComputeNodePB.newBuilder()
                .setCore(proto.getCore().toBuilder().clearDecommissionStartTimeMs()).build();
        ComputeNode oldProtoNode = ComputeNode.fromProto(oldProto);
        Assertions.assertTrue(oldProtoNode.isDecommissioned());
        Assertions.assertEquals(0, oldProtoNode.getDecommissionStartTimeMs());

        // a node that is not decommissioned writes an explicit 0
        ComputeNodePB idle = new ComputeNode(3, "127.0.0.3", 9050).toComputeNodeProto();
        Assertions.assertTrue(idle.getCore().hasDecommissionStartTimeMs());
        Assertions.assertEquals(0, ComputeNode.fromProto(idle).getDecommissionStartTimeMs());
    }
}
