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

import com.staros.proto.WorkerDrainStatus;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.leader.CheckpointController;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.ast.DropBackendClause;
import com.starrocks.sql.ast.DropComputeNodeClause;
import com.starrocks.sql.ast.HostPort;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.thrift.TResourceUsage;
import com.starrocks.utframe.MockJournal;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * The drained state of a decommissioning node, as SystemInfoService feeds and uses it: the report of the work a node
 * still has, the progress of the handover of its tablets fetched from StarMgr, and the guard that keeps DROP from
 * failing that work.
 */
public class SystemInfoServiceDropDrainingNodeTest {
    private static final int HEARTBEAT_PORT = 9050;
    private static final int STARLET_PORT = 9070;

    private SystemInfoService service;
    private StarOSAgent starOSAgent;
    private RunMode runMode = RunMode.SHARED_DATA;
    // Kept ahead of the clock that the reports are handled with.
    private long fetchTimeMs = 0;

    @BeforeEach
    public void setUp() throws Exception {
        UtFrameUtils.setUpForPersistTest();
        service = new SystemInfoService();

        GlobalStateMgr.getCurrentState().setHaProtocol(new MockJournal.MockProtocol());
        GlobalStateMgr.getCurrentState().setCheckpointController(new CheckpointController("controller", new MockJournal(), ""));
        GlobalStateMgr.getCurrentState().initDefaultWarehouse();

        starOSAgent = Mockito.mock(StarOSAgent.class);
        new MockUp<GlobalStateMgr>() {
            @Mock
            public StarOSAgent getStarOSAgent() {
                return starOSAgent;
            }
        };
        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return runMode;
            }
        };
    }

    @AfterEach
    public void tearDown() {
        Config.decommission_max_drain_time_sec = 0;
        BackendResourceStat.getInstance().reset();
        UtFrameUtils.tearDownForPersisTest();
    }

    private static String host(long id) {
        return "192.168.8." + id;
    }

    private ComputeNode addComputeNode(long id) {
        ComputeNode node = new ComputeNode(id, host(id), HEARTBEAT_PORT);
        node.setStarletPort(STARLET_PORT);
        node.setAlive(true);
        service.addComputeNode(node);
        return node;
    }

    private Backend addBackend(long id) {
        Backend backend = new Backend(id, host(id), HEARTBEAT_PORT);
        backend.setStarletPort(STARLET_PORT);
        backend.setAlive(true);
        service.addBackend(backend);
        return backend;
    }

    private static DropComputeNodeClause dropClause(boolean force, long... ids) {
        List<String> hostPorts = new ArrayList<>();
        for (long id : ids) {
            hostPorts.add(host(id) + ":" + HEARTBEAT_PORT);
        }
        DropComputeNodeClause clause = new DropComputeNodeClause(hostPorts, "", "", force, NodePosition.ZERO);
        for (long id : ids) {
            clause.getHostPortPairs().add(new HostPort(host(id), HEARTBEAT_PORT));
        }
        return clause;
    }

    private static DropBackendClause dropBackendClause(boolean force, long id) {
        DropBackendClause clause = new DropBackendClause(List.of(host(id) + ":" + HEARTBEAT_PORT), force, "");
        clause.getHostPortPairs().add(new HostPort(host(id), HEARTBEAT_PORT));
        return clause;
    }

    private static TResourceUsage usage(int numRunningQueries) {
        TResourceUsage usage = new TResourceUsage();
        usage.setNum_running_queries(numRunningQueries);
        usage.setMem_used_bytes(100);
        usage.setCpu_used_permille(10);
        return usage;
    }

    private static TResourceUsage usage(int numRunningQueries, long loads, long backgroundTasks, long results) {
        TResourceUsage usage = usage(numRunningQueries);
        usage.setNum_running_loads(loads);
        usage.setNum_running_background_tasks(backgroundTasks);
        usage.setNum_unfetched_query_results(results);
        return usage;
    }

    private static String workerAddr(long id) {
        return host(id) + ":" + STARLET_PORT;
    }

    private static WorkerDrainStatus drainStatus(long pendingShards, String blockedReason) {
        return WorkerDrainStatus.newBuilder().setPendingShards(pendingShards).setWarmingReplicas(2)
                .setBlockedReason(blockedReason).build();
    }

    // Fetches the handover progress now, whenever it was last fetched. The reports that follow do not fetch it again.
    private void fetchHandoverProgress(ComputeNode node) {
        fetchTimeMs = Math.max(fetchTimeMs, System.currentTimeMillis()) + SystemInfoService.HANDOVER_REFRESH_INTERVAL_MS;
        service.refreshHandoverProgress(node, fetchTimeMs);
    }

    private void completeHandover(ComputeNode node) throws Exception {
        Mockito.doReturn(drainStatus(0, "")).when(starOSAgent).getWorkerDrainStatus(workerAddr(node.getId()));
        fetchHandoverProgress(node);
        Assertions.assertEquals(0, node.getPendingShards());
    }

    private void report(ComputeNode node, TResourceUsage usage) {
        // what ReportHandler.resourceUsageReport does
        node.updateResourceUsage(usage.getNum_running_queries(), usage.getMem_used_bytes(),
                usage.getCpu_used_permille());
        service.updateRemainingWork(node.getId(), usage);
    }

    // ==================== updateRemainingWork ====================

    @Test
    public void testUpdateRemainingWork() {
        ComputeNode cn1 = addComputeNode(1);
        Backend be2 = addBackend(2);

        service.updateRemainingWork(1, usage(0, 3, 2, 1));
        Assertions.assertEquals(3, cn1.getNumRunningLoads());
        Assertions.assertEquals(2, cn1.getNumRunningBackgroundTasks());
        Assertions.assertEquals(1, cn1.getNumUnfetchedQueryResults());

        service.updateRemainingWork(2, usage(0, 0, 0, 0));
        Assertions.assertEquals(0, be2.getNumRunningLoads());
        Assertions.assertEquals(0, be2.getNumRunningBackgroundTasks());
        Assertions.assertEquals(0, be2.getNumUnfetchedQueryResults());

        // a node of a version that does not report them: unset is -1, not 0
        service.updateRemainingWork(1, usage(0));
        Assertions.assertEquals(-1, cn1.getNumRunningLoads());
        Assertions.assertEquals(-1, cn1.getNumRunningBackgroundTasks());
        Assertions.assertEquals(-1, cn1.getNumUnfetchedQueryResults());

        // each field on its own
        TResourceUsage partial = usage(0);
        partial.setNum_running_background_tasks(7);
        service.updateRemainingWork(1, partial);
        Assertions.assertEquals(-1, cn1.getNumRunningLoads());
        Assertions.assertEquals(7, cn1.getNumRunningBackgroundTasks());
        Assertions.assertEquals(-1, cn1.getNumUnfetchedQueryResults());

        // unknown node
        Assertions.assertDoesNotThrow(() -> service.updateRemainingWork(99, usage(0, 0, 0, 0)));
    }

    @Test
    public void testReportsDriveTheDrainedState() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        cn1.setDecommissioned(true);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        completeHandover(cn1);

        // an old node never reports the three numbers
        for (int i = 0; i < 3; i++) {
            report(cn1, usage(0));
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        }
        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        // the running queries of the same report count
        report(cn1, usage(1, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, cn1.getDecommissionStatus());
    }

    // ==================== handover progress ====================

    @Test
    public void testHandoverProgressDrivesTheDrainedState() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        cn1.setDecommissioned(true);
        Mockito.doReturn(drainStatus(3, "")).when(starOSAgent).getWorkerDrainStatus(workerAddr(1));

        // tablets pending: idle is not enough
        for (int i = 0; i < 3; i++) {
            report(cn1, usage(0, 0, 0, 0));
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        }
        Assertions.assertEquals(3, cn1.getPendingShards());
        Assertions.assertEquals(2, cn1.getWarmingReplicas());

        // handed over: only the reports after that count
        completeHandover(cn1);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, cn1.getDecommissionStatus());

        // tablets pending again
        Mockito.doReturn(drainStatus(1, "no space")).when(starOSAgent).getWorkerDrainStatus(workerAddr(1));
        fetchHandoverProgress(cn1);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        Assertions.assertEquals(1, cn1.getPendingShards());
        Assertions.assertEquals("no space", cn1.getDrainBlockedReason());
        report(cn1, usage(0, 0, 0, 0));
        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());

        completeHandover(cn1);
        Assertions.assertEquals("", cn1.getDrainBlockedReason());
        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, cn1.getDecommissionStatus());

        // cancelled: nothing is kept
        cn1.setDecommissioned(false);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.NOT_DECOMMISSIONED, cn1.getDecommissionStatus());
        Assertions.assertEquals(-1, cn1.getPendingShards());
    }

    // The report in which the handover is found complete was sent before that was known, so it does not count.
    @Test
    public void testReportThatFetchesTheProgressDoesNotCount() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        cn1.setDecommissioned(true);
        Mockito.doReturn(drainStatus(0, "")).when(starOSAgent).getWorkerDrainStatus(workerAddr(1));

        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(0, cn1.getPendingShards());
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, cn1.getDecommissionStatus());
    }

    @Test
    public void testUnknownHandoverProgressIsNotDrained() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        cn1.setDecommissioned(true);

        // StarMgr has no progress for the worker
        Mockito.doReturn(null).when(starOSAgent).getWorkerDrainStatus(workerAddr(1));
        for (int i = 0; i < 3; i++) {
            report(cn1, usage(0, 0, 0, 0));
            Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        }
        Assertions.assertEquals(-1, cn1.getPendingShards());

        // StarMgr fails after the node was drained: the node is draining again, and the report does not fail
        completeHandover(cn1);
        report(cn1, usage(0, 0, 0, 0));
        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, cn1.getDecommissionStatus());
        Mockito.doThrow(new DdlException("starmgr is down")).when(starOSAgent).getWorkerDrainStatus(workerAddr(1));
        Assertions.assertDoesNotThrow(() -> fetchHandoverProgress(cn1));
        Assertions.assertEquals(-1, cn1.getPendingShards());
        Assertions.assertEquals(-1, cn1.getWarmingReplicas());
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        report(cn1, usage(0, 0, 0, 0));
        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());

        // any other failure as well
        completeHandover(cn1);
        Mockito.doThrow(new IllegalStateException("unexpected")).when(starOSAgent)
                .getWorkerDrainStatus(workerAddr(1));
        Assertions.assertDoesNotThrow(() -> fetchHandoverProgress(cn1));
        Assertions.assertEquals(-1, cn1.getPendingShards());
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());

        // and it recovers with the next answer
        completeHandover(cn1);
        report(cn1, usage(0, 0, 0, 0));
        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, cn1.getDecommissionStatus());
    }

    @Test
    public void testHandoverProgressIsNotFetchedOnEveryReport() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        cn1.setDecommissioned(true);
        Mockito.doReturn(drainStatus(3, "")).when(starOSAgent).getWorkerDrainStatus(workerAddr(1));

        long now = System.currentTimeMillis();
        service.refreshHandoverProgress(cn1, now);
        for (int i = 1; i < SystemInfoService.HANDOVER_REFRESH_INTERVAL_MS; i += 500) {
            service.refreshHandoverProgress(cn1, now + i);
        }
        verify(starOSAgent, times(1)).getWorkerDrainStatus(workerAddr(1));
        service.refreshHandoverProgress(cn1, now + SystemInfoService.HANDOVER_REFRESH_INTERVAL_MS);
        verify(starOSAgent, times(2)).getWorkerDrainStatus(workerAddr(1));
    }

    @Test
    public void testHandoverProgressIsOnlyFetchedForDecommissioningNodesWithWorker() throws Exception {
        // not decommissioned
        ComputeNode cn1 = addComputeNode(1);
        report(cn1, usage(0, 0, 0, 0));

        // decommissioned, but it has not reported its starlet port: no worker, drained as soon as it is idle
        ComputeNode cn2 = addComputeNode(2);
        cn2.setStarletPort(0);
        cn2.setDecommissioned(true);
        report(cn2, usage(0, 0, 0, 0));
        report(cn2, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, cn2.getDecommissionStatus());

        verify(starOSAgent, never()).getWorkerDrainStatus(anyString());

        // shared-nothing
        runMode = RunMode.SHARED_NOTHING;
        Backend be3 = addBackend(3);
        be3.setDecommissioned(true);
        report(be3, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.NOT_DECOMMISSIONED, be3.getDecommissionStatus());
        verify(starOSAgent, never()).getWorkerDrainStatus(anyString());
    }

    // ==================== DROP COMPUTE NODE ====================

    @Test
    public void testDropDrainingComputeNodeIsRefused() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        addComputeNode(2);
        cn1.setDecommissioned(true);

        // nothing reported yet
        DdlException e = Assertions.assertThrows(DdlException.class, () -> service.dropComputeNodes(dropClause(false, 1)));
        Assertions.assertEquals("Node " + host(1) + ":" + HEARTBEAT_PORT
                + " is being decommissioned and still has work to finish:"
                + " tablets not handed over to other nodes yet unknown, running queries 0, running loads not reported,"
                + " running background tasks not reported, unfetched query results not reported."
                + " Drop it after SHOW COMPUTE NODES shows it as DRAINED,"
                + " or use ALTER SYSTEM DROP COMPUTE NODE ... FORCE to drop it now and fail the work it is running.",
                e.getMessage());

        // the message carries the four numbers
        report(cn1, usage(5, 4, 3, 2));
        e = Assertions.assertThrows(DdlException.class, () -> service.dropComputeNodes(dropClause(false, 1)));
        Assertions.assertTrue(e.getMessage().contains("running queries 5, running loads 4,"
                + " running background tasks 3, unfetched query results 2."), e.getMessage());

        // idle, but its tablets are not handed over yet
        Mockito.doReturn(drainStatus(12, "")).when(starOSAgent).getWorkerDrainStatus(workerAddr(1));
        fetchHandoverProgress(cn1);
        report(cn1, usage(0, 0, 0, 0));
        report(cn1, usage(0, 0, 0, 0));
        e = Assertions.assertThrows(DdlException.class, () -> service.dropComputeNodes(dropClause(false, 1)));
        Assertions.assertTrue(e.getMessage().contains("still has work to finish:"
                + " tablets not handed over to other nodes yet 12, running queries 0, running loads 0,"
                + " running background tasks 0, unfetched query results 0."), e.getMessage());

        // the handover cannot make progress
        Mockito.doReturn(drainStatus(12, "no other worker in the worker group")).when(starOSAgent)
                .getWorkerDrainStatus(workerAddr(1));
        fetchHandoverProgress(cn1);
        e = Assertions.assertThrows(DdlException.class, () -> service.dropComputeNodes(dropClause(false, 1)));
        Assertions.assertTrue(e.getMessage().contains("tablets not handed over to other nodes yet 12"
                + " (blocked: no other worker in the worker group), running queries 0,"), e.getMessage());

        // handed over and idle, but for one report only
        completeHandover(cn1);
        report(cn1, usage(0, 0, 0, 0));
        e = Assertions.assertThrows(DdlException.class, () -> service.dropComputeNodes(dropClause(false, 1)));
        Assertions.assertTrue(e.getMessage().contains("tablets not handed over to other nodes yet 0,"
                + " running queries 0, running loads 0,"
                + " running background tasks 0, unfetched query results 0."), e.getMessage());

        Assertions.assertSame(cn1, service.getComputeNode(1));
        verify(starOSAgent, never()).removeWorker(anyString(), anyLong());
    }

    @Test
    public void testDropDrainingComputeNodeWithForce() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        addComputeNode(2);
        cn1.setDecommissioned(true);
        report(cn1, usage(5, 4, 3, 2));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());

        service.dropComputeNodes(dropClause(true, 1));

        Assertions.assertNull(service.getComputeNode(1));
        verify(starOSAgent).removeWorker(host(1) + ":" + STARLET_PORT, cn1.getWorkerGroupId());
    }

    @Test
    public void testDropDrainedComputeNode() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        addComputeNode(2);
        cn1.setDecommissioned(true);
        completeHandover(cn1);
        report(cn1, usage(0, 0, 0, 0));
        report(cn1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, cn1.getDecommissionStatus());

        service.dropComputeNodes(dropClause(false, 1));

        Assertions.assertNull(service.getComputeNode(1));
    }

    // A node whose tablets are not handed over is refused even when it has nothing running.
    @Test
    public void testDropIdleComputeNodeWithUnknownHandoverIsRefused() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        addComputeNode(2);
        cn1.setDecommissioned(true);
        Mockito.doThrow(new DdlException("starmgr is down")).when(starOSAgent).getWorkerDrainStatus(workerAddr(1));
        for (int i = 0; i < 3; i++) {
            report(cn1, usage(0, 0, 0, 0));
        }

        DdlException e = Assertions.assertThrows(DdlException.class, () -> service.dropComputeNodes(dropClause(false, 1)));
        Assertions.assertTrue(e.getMessage().contains("tablets not handed over to other nodes yet unknown,"
                + " running queries 0, running loads 0,"), e.getMessage());
        Assertions.assertSame(cn1, service.getComputeNode(1));

        service.dropComputeNodes(dropClause(true, 1));
        Assertions.assertNull(service.getComputeNode(1));
    }

    // A node without a StarMgr worker has no tablets to hand over, and the message does not mention them.
    @Test
    public void testDropDrainingComputeNodeWithoutWorker() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        addComputeNode(2);
        cn1.setStarletPort(0);
        cn1.setDecommissioned(true);
        report(cn1, usage(1, 0, 0, 0));

        DdlException e = Assertions.assertThrows(DdlException.class, () -> service.dropComputeNodes(dropClause(false, 1)));
        Assertions.assertTrue(e.getMessage().contains("still has work to finish: running queries 1, running loads 0,"),
                e.getMessage());
    }

    // A node that is not alive has nothing running that a drop could break.
    @Test
    public void testDropDeadDrainingComputeNode() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        addComputeNode(2);
        cn1.setDecommissioned(true);
        report(cn1, usage(5, 4, 3, 2));
        cn1.setAlive(false);
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());

        service.dropComputeNodes(dropClause(false, 1));

        Assertions.assertNull(service.getComputeNode(1));
    }

    // A node that is not being decommissioned is dropped as before, whatever it runs.
    @Test
    public void testDropComputeNodeThatIsNotDecommissioned() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        report(cn1, usage(5, 4, 3, 2));

        service.dropComputeNodes(dropClause(false, 1));
        Assertions.assertNull(service.getComputeNode(1));

        // unknown node: the guard lets it through to the usual error
        DdlException e = Assertions.assertThrows(DdlException.class, () -> service.dropComputeNodes(dropClause(false, 9)));
        Assertions.assertTrue(e.getMessage().contains("compute node does not exists"), e.getMessage());
    }

    // In shared-nothing the decommission mark of a compute node means nothing, and so does the guard.
    @Test
    public void testDropDecommissionedComputeNodeInSharedNothing() throws Exception {
        runMode = RunMode.SHARED_NOTHING;
        ComputeNode cn1 = addComputeNode(1);
        cn1.setDecommissioned(true);
        report(cn1, usage(5, 4, 3, 2));

        service.dropComputeNodes(dropClause(false, 1));

        Assertions.assertNull(service.getComputeNode(1));
    }

    // ==================== drain time limit ====================

    @Test
    public void testDropComputeNodePastTheDrainTimeLimit() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        addComputeNode(2);
        cn1.setDecommissioned(true);
        cn1.setDecommissionStartTimeMs(System.currentTimeMillis() - 200_000);
        Mockito.doReturn(drainStatus(12, "")).when(starOSAgent).getWorkerDrainStatus(workerAddr(1));
        report(cn1, usage(5, 4, 3, 2));

        // no limit
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        Assertions.assertThrows(DdlException.class, () -> service.dropComputeNodes(dropClause(false, 1)));

        // limit not reached
        Config.decommission_max_drain_time_sec = 300;
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        DdlException e = Assertions.assertThrows(DdlException.class, () -> service.dropComputeNodes(dropClause(false, 1)));
        Assertions.assertTrue(e.getMessage().contains("tablets not handed over to other nodes yet 12,"
                + " running queries 5, running loads 4,"), e.getMessage());
        Assertions.assertSame(cn1, service.getComputeNode(1));

        // limit reached: the node keeps reporting, and what it still has stays visible
        Config.decommission_max_drain_time_sec = 100;
        report(cn1, usage(5, 4, 3, 2));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT, cn1.getDecommissionStatus());
        Assertions.assertEquals(12, cn1.getPendingShards());
        Assertions.assertEquals(4, cn1.getNumRunningLoads());
        // nothing drops it or changes its mark
        Assertions.assertSame(cn1, service.getComputeNode(1));
        Assertions.assertTrue(cn1.isDecommissioned());
        verify(starOSAgent, never()).removeWorker(anyString(), anyLong());

        // the limit is taken away again
        Config.decommission_max_drain_time_sec = 0;
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINING, cn1.getDecommissionStatus());
        Assertions.assertThrows(DdlException.class, () -> service.dropComputeNodes(dropClause(false, 1)));

        // and set again: dropped without FORCE
        Config.decommission_max_drain_time_sec = 100;
        service.dropComputeNodes(dropClause(false, 1));
        Assertions.assertNull(service.getComputeNode(1));
        verify(starOSAgent).removeWorker(workerAddr(1), cn1.getWorkerGroupId());
    }

    @Test
    public void testDropBackendPastTheDrainTimeLimit() throws Exception {
        Backend be1 = addBackend(1);
        addBackend(2);
        be1.setDecommissioned(true);
        be1.setDecommissionStartTimeMs(System.currentTimeMillis() - 200_000);
        report(be1, usage(1, 0, 0, 0));

        Config.decommission_max_drain_time_sec = 300;
        Assertions.assertThrows(DdlException.class, () -> service.dropBackends(dropBackendClause(false, 1)));
        Assertions.assertSame(be1, service.getBackend(1));

        Config.decommission_max_drain_time_sec = 100;
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAIN_TIMEOUT, be1.getDecommissionStatus());
        service.dropBackends(dropBackendClause(false, 1));
        Assertions.assertNull(service.getBackend(1));
    }

    // In shared-nothing the limit means nothing: the node has no decommission status.
    @Test
    public void testDrainTimeLimitInSharedNothing() throws Exception {
        runMode = RunMode.SHARED_NOTHING;
        Config.decommission_max_drain_time_sec = 100;
        ComputeNode cn1 = addComputeNode(1);
        cn1.setDecommissioned(true);
        report(cn1, usage(5, 4, 3, 2));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.NOT_DECOMMISSIONED, cn1.getDecommissionStatus());

        service.dropComputeNodes(dropClause(false, 1));
        Assertions.assertNull(service.getComputeNode(1));
    }

    // ==================== DROP BACKEND ====================

    @Test
    public void testDropDrainingBackend() throws Exception {
        Backend be1 = addBackend(1);
        addBackend(2);
        be1.setDecommissioned(true);
        report(be1, usage(1, 0, 0, 0));

        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> service.dropBackends(dropBackendClause(false, 1)));
        Assertions.assertTrue(e.getMessage().contains("Node " + host(1) + ":" + HEARTBEAT_PORT
                + " is being decommissioned and still has work to finish:"
                + " tablets not handed over to other nodes yet unknown, running queries 1, running loads 0,"
                + " running background tasks 0, unfetched query results 0."), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("ALTER SYSTEM DROP BACKEND ... FORCE"), e.getMessage());
        Assertions.assertSame(be1, service.getBackend(1));
        verify(starOSAgent, never()).removeWorker(anyString(), anyLong());

        // FORCE
        service.dropBackends(dropBackendClause(true, 1));
        Assertions.assertNull(service.getBackend(1));
    }

    @Test
    public void testDropDrainedBackend() throws Exception {
        Backend be1 = addBackend(1);
        addBackend(2);
        be1.setDecommissioned(true);
        completeHandover(be1);
        report(be1, usage(0, 0, 0, 0));
        report(be1, usage(0, 0, 0, 0));
        Assertions.assertEquals(ComputeNode.DecommissionStatus.DRAINED, be1.getDecommissionStatus());

        service.dropBackends(dropBackendClause(false, 1));
        Assertions.assertNull(service.getBackend(1));

        // not decommissioned, busy
        Backend be2 = service.getBackend(2);
        report(be2, usage(5, 4, 3, 2));
        service.dropBackends(dropBackendClause(false, 2));
        Assertions.assertNull(service.getBackend(2));
    }

    @Test
    public void testRemainingWorkToString() {
        Assertions.assertEquals("not reported", SystemInfoService.remainingWorkToString(-1));
        Assertions.assertEquals("0", SystemInfoService.remainingWorkToString(0));
        Assertions.assertEquals("12", SystemInfoService.remainingWorkToString(12));
    }
}
