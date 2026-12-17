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

import com.starrocks.common.DdlException;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.leader.CheckpointController;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.UpdateBackendInfo;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.CancelAlterSystemStmt;
import com.starrocks.sql.ast.DecommissionBackendClause;
import com.starrocks.sql.ast.DecommissionComputeNodeClause;
import com.starrocks.sql.ast.HostPort;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.utframe.MockJournal;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * DECOMMISSION / CANCEL DECOMMISSION of the nodes of a shared-data cluster: the checks, the order in which the edit log
 * and StarMgr are written, the replay, and the capacity the query queue counts.
 */
public class SystemInfoServiceDecommissionComputeNodeTest {
    private static final long WH = WarehouseManager.DEFAULT_WAREHOUSE_ID;
    private static final int HEARTBEAT_PORT = 9050;
    private static final int STARLET_PORT = 9070;

    private SystemInfoService service;
    private SystemInfoService follower;
    private StarOSAgent starOSAgent;
    private EditLog editLog;
    private RunMode runMode = RunMode.SHARED_DATA;

    @BeforeEach
    public void setUp() throws Exception {
        UtFrameUtils.setUpForPersistTest();
        service = new SystemInfoService();
        follower = new SystemInfoService();

        GlobalStateMgr.getCurrentState().setHaProtocol(new MockJournal.MockProtocol());
        GlobalStateMgr.getCurrentState().setCheckpointController(new CheckpointController("controller", new MockJournal(), ""));
        GlobalStateMgr.getCurrentState().initDefaultWarehouse();

        editLog = spy(GlobalStateMgr.getCurrentState().getEditLog());
        GlobalStateMgr.getCurrentState().setEditLog(editLog);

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
        BackendResourceStat.getInstance().reset();
    }

    @AfterEach
    public void tearDown() {
        BackendResourceStat.getInstance().reset();
        UtFrameUtils.tearDownForPersisTest();
    }

    private static String host(long id) {
        return "192.168.7." + id;
    }

    private static String workerAddr(long id) {
        return host(id) + ":" + STARLET_PORT;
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

    private static DecommissionComputeNodeClause decommissionClause(long... ids) {
        List<String> hostPorts = new ArrayList<>();
        for (long id : ids) {
            hostPorts.add(host(id) + ":" + HEARTBEAT_PORT);
        }
        DecommissionComputeNodeClause clause = new DecommissionComputeNodeClause(hostPorts);
        for (long id : ids) {
            clause.getHostPortPairs().add(new HostPort(host(id), HEARTBEAT_PORT));
        }
        return clause;
    }

    private static DecommissionBackendClause decommissionBackendClause(long... ids) {
        List<String> hostPorts = new ArrayList<>();
        for (long id : ids) {
            hostPorts.add(host(id) + ":" + HEARTBEAT_PORT);
        }
        DecommissionBackendClause clause = new DecommissionBackendClause(hostPorts);
        for (long id : ids) {
            clause.getHostPortPairs().add(new HostPort(host(id), HEARTBEAT_PORT));
        }
        return clause;
    }

    private static CancelAlterSystemStmt cancelStmt(boolean computeNode, long... ids) {
        List<String> hostPorts = new ArrayList<>();
        for (long id : ids) {
            hostPorts.add(host(id) + ":" + HEARTBEAT_PORT);
        }
        CancelAlterSystemStmt stmt = new CancelAlterSystemStmt(hostPorts, computeNode, NodePosition.ZERO);
        for (long id : ids) {
            stmt.getHostPortPairs().add(new HostPort(host(id), HEARTBEAT_PORT));
        }
        return stmt;
    }

    private void verifyNoStateChangeLogged() {
        verify(editLog, never()).logBackendStateChange(any(UpdateBackendInfo.class), any());
    }

    private void verifyNoWorkerMarkChanged() throws DdlException {
        verify(starOSAgent, never()).setWorkerDraining(anyString(), anyLong(), anyBoolean());
        verify(starOSAgent, never()).setWorkerDraining(anyString(), anyLong(), anyList(), anyList());
    }

    private static List<String> hostPorts(long... ids) {
        List<String> hostPorts = new ArrayList<>();
        for (long id : ids) {
            hostPorts.add(host(id) + ":" + HEARTBEAT_PORT);
        }
        return hostPorts;
    }

    private static DecommissionComputeNodeClause decommissionClause(long[] ids, long[] targets, long[] excludes) {
        DecommissionComputeNodeClause clause = new DecommissionComputeNodeClause(hostPorts(ids), hostPorts(targets),
                hostPorts(excludes), NodePosition.ZERO);
        for (long id : ids) {
            clause.getHostPortPairs().add(new HostPort(host(id), HEARTBEAT_PORT));
        }
        for (long id : targets) {
            clause.getTargetHostPortPairs().add(new HostPort(host(id), HEARTBEAT_PORT));
        }
        for (long id : excludes) {
            clause.getExcludeHostPortPairs().add(new HostPort(host(id), HEARTBEAT_PORT));
        }
        return clause;
    }

    private static long[] ids(long... ids) {
        return ids;
    }

    // ==================== DECOMMISSION COMPUTE NODE ====================

    @Test
    public void testDecommissionComputeNodeInSharedNothing() throws Exception {
        runMode = RunMode.SHARED_NOTHING;
        ComputeNode cn1 = addComputeNode(1);
        addComputeNode(2);

        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(1)));
        Assertions.assertTrue(e.getMessage().contains("only supported in shared-data mode"), e.getMessage());
        Assertions.assertFalse(cn1.isDecommissioned());

        cn1.setDecommissioned(true);
        e = Assertions.assertThrows(DdlException.class, () -> service.cancelDecommissionBackend(cancelStmt(true, 1)));
        Assertions.assertTrue(e.getMessage().contains("only supported in shared-data mode"), e.getMessage());
        Assertions.assertTrue(cn1.isDecommissioned());

        verifyNoStateChangeLogged();
        verifyNoWorkerMarkChanged();
    }

    @Test
    public void testDecommissionUnknownComputeNode() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        addComputeNode(2);
        // a backend is not a compute node
        addBackend(3);

        for (long unknown : new long[] {3, 9}) {
            DdlException e = Assertions.assertThrows(DdlException.class,
                    () -> service.decommissionComputeNodes(decommissionClause(1, unknown)));
            Assertions.assertTrue(e.getMessage().contains("compute node does not exists[" + host(unknown) + ":"
                    + HEARTBEAT_PORT + "]"), e.getMessage());
        }
        // The statement is checked as a whole: the node listed before the unknown one is left alone.
        Assertions.assertFalse(cn1.isDecommissioned());
        verifyNoStateChangeLogged();
        verifyNoWorkerMarkChanged();
    }

    @Test
    public void testDecommissionComputeNodeWritesEditLogThenStarMgr() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        ComputeNode cn2 = addComputeNode(2);
        ComputeNode cn3 = addComputeNode(3);

        service.decommissionComputeNodes(decommissionClause(1, 2));

        Assertions.assertTrue(cn1.isDecommissioned());
        Assertions.assertTrue(cn2.isDecommissioned());
        Assertions.assertFalse(cn3.isDecommissioned());
        // the node is not dropped, it only stops being available
        Assertions.assertSame(cn1, service.getComputeNode(1));
        Assertions.assertTrue(cn1.isAlive());
        Assertions.assertFalse(cn1.isAvailable());
        Assertions.assertEquals(List.of(cn3), service.getAvailableComputeNodes());

        InOrder inOrder = Mockito.inOrder(editLog, starOSAgent);
        inOrder.verify(editLog).logBackendStateChange(any(UpdateBackendInfo.class), any());
        inOrder.verify(starOSAgent).setWorkerDraining(workerAddr(1), 0L, true);
        inOrder.verify(editLog).logBackendStateChange(any(UpdateBackendInfo.class), any());
        inOrder.verify(starOSAgent).setWorkerDraining(workerAddr(2), 0L, true);
        inOrder.verifyNoMoreInteractions();

        // follower replay
        for (long id = 1; id <= 3; id++) {
            follower.replayAddComputeNode(new ComputeNode(id, host(id), HEARTBEAT_PORT));
        }
        for (long id = 1; id <= 2; id++) {
            UpdateBackendInfo info = (UpdateBackendInfo) UtFrameUtils.PseudoJournalReplayer
                    .replayNextJournal(OperationType.OP_BACKEND_STATE_CHANGE_V2);
            Assertions.assertEquals(id, info.getId());
            Assertions.assertEquals(Boolean.TRUE, info.getDecommissioned());
            follower.replayBackendStateChange(info);
        }
        Assertions.assertTrue(follower.getComputeNode(1).isDecommissioned());
        Assertions.assertTrue(follower.getComputeNode(2).isDecommissioned());
        Assertions.assertFalse(follower.getComputeNode(3).isDecommissioned());
    }

    @Test
    public void testDecommissionAlreadyDecommissionedComputeNodeIsIgnored() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        cn1.setDecommissioned(true);

        // cn1 is the only node: the statement would be refused if cn1 were not skipped
        service.decommissionComputeNodes(decommissionClause(1));

        Assertions.assertTrue(cn1.isDecommissioned());
        verifyNoStateChangeLogged();
        verifyNoWorkerMarkChanged();
    }

    @Test
    public void testDecommissionRefusedWhenNoOtherNodeCanTakeOver() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        String expected = "Cannot decommission " + host(1) + ":" + HEARTBEAT_PORT
                + ": no other alive node that is not decommissioned is left in its warehouse node group";

        // 1. the only node
        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(1)));
        Assertions.assertTrue(e.getMessage().contains(expected), e.getMessage());

        // 2. the other node is dead
        ComputeNode cn2 = addComputeNode(2);
        cn2.setAlive(false);
        e = Assertions.assertThrows(DdlException.class, () -> service.decommissionComputeNodes(decommissionClause(1)));
        Assertions.assertTrue(e.getMessage().contains(expected), e.getMessage());

        // 3. the other node is already decommissioned
        cn2.setAlive(true);
        cn2.setDecommissioned(true);
        e = Assertions.assertThrows(DdlException.class, () -> service.decommissionComputeNodes(decommissionClause(1)));
        Assertions.assertTrue(e.getMessage().contains(expected), e.getMessage());

        // 4. the other node is in the same statement
        cn2.setDecommissioned(false);
        e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(1, 2)));
        Assertions.assertTrue(e.getMessage().contains("Cannot decommission"), e.getMessage());

        // 5. the other node belongs to another warehouse
        cn2.setWarehouseId(WH + 1);
        e = Assertions.assertThrows(DdlException.class, () -> service.decommissionComputeNodes(decommissionClause(1)));
        Assertions.assertTrue(e.getMessage().contains(expected), e.getMessage());

        // 6. the other node belongs to another node group of the same warehouse
        cn2.setWarehouseId(WH);
        cn2.setWorkerGroupId(cn1.getWorkerGroupId() + 1);
        e = Assertions.assertThrows(DdlException.class, () -> service.decommissionComputeNodes(decommissionClause(1)));
        Assertions.assertTrue(e.getMessage().contains(expected), e.getMessage());

        Assertions.assertFalse(cn1.isDecommissioned());
        Assertions.assertFalse(cn2.isDecommissioned());
        verifyNoStateChangeLogged();
        verifyNoWorkerMarkChanged();

        // 7. a backend of the same warehouse node group can take over
        addBackend(3);
        service.decommissionComputeNodes(decommissionClause(1));
        Assertions.assertTrue(cn1.isDecommissioned());
    }

    @Test
    public void testDecommissionSucceedsWhenStarMgrFails() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        ComputeNode cn2 = addComputeNode(2);
        addComputeNode(3);
        doThrow(new DdlException("starmgr is down")).when(starOSAgent)
                .setWorkerDraining(anyString(), anyLong(), anyBoolean());

        service.decommissionComputeNodes(decommissionClause(1, 2));

        // The FE mark decides. Both nodes are marked, the failure on the first does not stop the second.
        Assertions.assertTrue(cn1.isDecommissioned());
        Assertions.assertTrue(cn2.isDecommissioned());
        verify(editLog, times(2)).logBackendStateChange(any(UpdateBackendInfo.class), any());
        verify(starOSAgent).setWorkerDraining(workerAddr(1), 0L, true);
        verify(starOSAgent).setWorkerDraining(workerAddr(2), 0L, true);
    }

    @Test
    public void testDecommissionNodeWithoutStarletPortSkipsStarMgr() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        cn1.setStarletPort(0);
        addComputeNode(2);

        service.decommissionComputeNodes(decommissionClause(1));

        Assertions.assertTrue(cn1.isDecommissioned());
        verify(editLog).logBackendStateChange(any(UpdateBackendInfo.class), any());
        verifyNoWorkerMarkChanged();

        // and so does the cancel
        service.cancelDecommissionBackend(cancelStmt(true, 1));
        Assertions.assertFalse(cn1.isDecommissioned());
        verify(editLog, times(2)).logBackendStateChange(any(UpdateBackendInfo.class), any());
        verifyNoWorkerMarkChanged();
    }

    @Test
    public void testEditLogFailureLeavesComputeNodeUnmarked() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        addComputeNode(2);
        doThrow(new RuntimeException("EditLog write failed"))
                .when(editLog).logBackendStateChange(any(UpdateBackendInfo.class), any());

        RuntimeException e = Assertions.assertThrows(RuntimeException.class,
                () -> service.decommissionComputeNodes(decommissionClause(1)));
        Assertions.assertEquals("EditLog write failed", e.getMessage());
        Assertions.assertFalse(cn1.isDecommissioned());
        // StarMgr is told only after the mark is durable
        verifyNoWorkerMarkChanged();
    }

    // ==================== DECOMMISSION BACKEND in shared-data ====================

    @Test
    public void testDecommissionBackendInSharedDataTakesTheComputeNodePath() throws Exception {
        // No disk, no capacity, no tablet: the shared-nothing checks are not what decides here.
        Backend be1 = addBackend(1);

        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionBackend(decommissionBackendClause(1)));
        Assertions.assertTrue(e.getMessage().contains("no other alive node that is not decommissioned"),
                e.getMessage());
        Assertions.assertFalse(be1.isDecommissioned());
        verifyNoStateChangeLogged();

        // a compute node of the same node group can take over
        addComputeNode(2);
        service.decommissionBackend(decommissionBackendClause(1));

        Assertions.assertTrue(be1.isDecommissioned());
        // no auto drop
        Assertions.assertSame(be1, service.getBackend(1));
        InOrder inOrder = Mockito.inOrder(editLog, starOSAgent);
        inOrder.verify(editLog).logBackendStateChange(any(UpdateBackendInfo.class), any());
        inOrder.verify(starOSAgent).setWorkerDraining(workerAddr(1), 0L, true);
        inOrder.verifyNoMoreInteractions();

        // a StarMgr failure does not fail the statement either
        Backend be3 = addBackend(3);
        doThrow(new DdlException("starmgr is down")).when(starOSAgent).setWorkerDraining(anyString(), anyLong(), anyBoolean());
        service.decommissionBackend(decommissionBackendClause(3));
        Assertions.assertTrue(be3.isDecommissioned());
    }

    // ==================== DECOMMISSION COMPUTE NODE ... TO ... EXCLUDE ... ====================

    @Test
    public void testDecommissionWithHandoverListsCallsStarMgrThenWritesEditLog() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        addComputeNode(2);
        addComputeNode(3);
        addComputeNode(4);

        service.decommissionComputeNodes(decommissionClause(ids(1), ids(2, 3), ids(4)));

        Assertions.assertTrue(cn1.isDecommissioned());
        InOrder inOrder = Mockito.inOrder(editLog, starOSAgent);
        inOrder.verify(starOSAgent).setWorkerDraining(workerAddr(1), 0L, List.of(workerAddr(2), workerAddr(3)),
                List.of(workerAddr(4)));
        inOrder.verify(editLog).logBackendStateChange(any(UpdateBackendInfo.class), any());
        verify(editLog, times(1)).logBackendStateChange(any(UpdateBackendInfo.class), any());
        verify(starOSAgent, never()).setWorkerDraining(anyString(), anyLong(), anyBoolean());
    }

    @Test
    public void testDecommissionWithOnlyToOrOnlyExclude() throws Exception {
        addComputeNode(1);
        addComputeNode(2);
        addComputeNode(3);

        service.decommissionComputeNodes(decommissionClause(ids(1), ids(3), ids()));
        verify(starOSAgent).setWorkerDraining(workerAddr(1), 0L, List.of(workerAddr(3)), List.of());

        service.decommissionComputeNodes(decommissionClause(ids(2), ids(), ids(1)));
        verify(starOSAgent).setWorkerDraining(workerAddr(2), 0L, List.of(), List.of(workerAddr(1)));
    }

    @Test
    public void testDecommissionWithHandoverListsFailsWhenStarMgrFails() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        ComputeNode cn2 = addComputeNode(2);
        addComputeNode(3);
        doThrow(new DdlException("starmgr is down")).when(starOSAgent)
                .setWorkerDraining(anyString(), anyLong(), anyList(), anyList());

        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(ids(1, 2), ids(3), ids())));
        Assertions.assertTrue(e.getMessage().contains("starmgr is down"), e.getMessage());

        // The lists could not be set, so no node is marked: a mark alone would later be sent to StarMgr without them.
        Assertions.assertFalse(cn1.isDecommissioned());
        Assertions.assertFalse(cn2.isDecommissioned());
        verifyNoStateChangeLogged();
        verify(starOSAgent, times(1)).setWorkerDraining(anyString(), anyLong(), anyList(), anyList());
    }

    @Test
    public void testDecommissionWithHandoverListsFailsWithoutStarletPort() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        cn1.setStarletPort(0);
        addComputeNode(2);

        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(ids(1), ids(2), ids())));
        Assertions.assertTrue(e.getMessage().contains("has not reported its starlet port yet"), e.getMessage());
        Assertions.assertFalse(cn1.isDecommissioned());
        verifyNoStateChangeLogged();
        verifyNoWorkerMarkChanged();
    }

    @Test
    public void testDecommissionAgainWithHandoverListsReplacesThem() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        addComputeNode(2);
        addComputeNode(3);
        cn1.setDecommissioned(true);

        service.decommissionComputeNodes(decommissionClause(ids(1), ids(2), ids(3)));

        // The lists are sent again, the mark the node already has is not logged again.
        Assertions.assertTrue(cn1.isDecommissioned());
        verify(starOSAgent).setWorkerDraining(workerAddr(1), 0L, List.of(workerAddr(2)), List.of(workerAddr(3)));
        verifyNoStateChangeLogged();
    }

    @Test
    public void testDecommissionWithInvalidHandoverLists() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        ComputeNode cn2 = addComputeNode(2);
        ComputeNode cn3 = addComputeNode(3);
        String addr2 = host(2) + ":" + HEARTBEAT_PORT;

        // an unknown node
        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(ids(1), ids(9), ids())));
        Assertions.assertTrue(e.getMessage().contains("compute node does not exists[" + host(9)), e.getMessage());
        e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(ids(1), ids(), ids(9))));
        Assertions.assertTrue(e.getMessage().contains("compute node does not exists[" + host(9)), e.getMessage());

        // a node in both lists
        e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(ids(1), ids(2), ids(2))));
        Assertions.assertTrue(e.getMessage().contains("Node " + addr2 + " is in both TO and EXCLUDE"), e.getMessage());

        // a node that the statement decommissions
        e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(ids(1, 2), ids(2, 3), ids())));
        Assertions.assertTrue(e.getMessage().contains("Node " + addr2 + " is being decommissioned by this statement"),
                e.getMessage());
        e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(ids(1, 2), ids(), ids(2))));
        Assertions.assertTrue(e.getMessage().contains("Node " + addr2 + " is being decommissioned by this statement"),
                e.getMessage());

        // a TO node that is dead or decommissioned
        String notUsable = "Node " + addr2 + " cannot be used in TO: it must be alive and not decommissioned";
        cn2.setAlive(false);
        e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(ids(1), ids(2, 3), ids())));
        Assertions.assertTrue(e.getMessage().contains(notUsable), e.getMessage());
        cn2.setAlive(true);
        cn2.setDecommissioned(true);
        e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(ids(1), ids(2, 3), ids())));
        Assertions.assertTrue(e.getMessage().contains(notUsable), e.getMessage());
        // such a node is fine in EXCLUDE
        service.decommissionComputeNodes(decommissionClause(ids(1), ids(), ids(2)));
        Assertions.assertTrue(cn1.isDecommissioned());
        cn1.setDecommissioned(false);
        cn2.setDecommissioned(false);
        Mockito.clearInvocations(starOSAgent, editLog);

        // a node of another warehouse, or of another node group of the same warehouse
        String otherGroup = "Node " + addr2 + " cannot be used in TO or EXCLUDE: it is not in the warehouse node group"
                + " of " + host(1) + ":" + HEARTBEAT_PORT;
        cn2.setWarehouseId(WH + 1);
        e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(ids(1), ids(2), ids())));
        Assertions.assertTrue(e.getMessage().contains(otherGroup), e.getMessage());
        cn2.setWarehouseId(WH);
        cn2.setWorkerGroupId(cn1.getWorkerGroupId() + 1);
        e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(ids(1), ids(), ids(2))));
        Assertions.assertTrue(e.getMessage().contains(otherGroup), e.getMessage());
        cn2.setWorkerGroupId(cn1.getWorkerGroupId());

        // EXCLUDE leaves no node to take over
        e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(ids(1), ids(), ids(2, 3))));
        Assertions.assertTrue(e.getMessage().contains("Cannot decommission " + host(1) + ":" + HEARTBEAT_PORT
                + ": no other alive node that is not decommissioned, and that EXCLUDE allows,"
                + " is left in its warehouse node group"), e.getMessage());

        // a backend is not a compute node
        addBackend(8);
        e = Assertions.assertThrows(DdlException.class,
                () -> service.decommissionComputeNodes(decommissionClause(ids(1), ids(8), ids())));
        Assertions.assertTrue(e.getMessage().contains("compute node does not exists[" + host(8)), e.getMessage());

        Assertions.assertFalse(cn1.isDecommissioned());
        Assertions.assertFalse(cn3.isDecommissioned());
        verifyNoStateChangeLogged();
        verifyNoWorkerMarkChanged();
    }

    // ==================== decommission start time ====================

    private UpdateBackendInfo replayNextStateChange() throws Exception {
        UpdateBackendInfo info = (UpdateBackendInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_BACKEND_STATE_CHANGE_V2);
        follower.replayBackendStateChange(info);
        return info;
    }

    @Test
    public void testDecommissionRecordsTheStartTime() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        Backend be2 = addBackend(2);
        addComputeNode(3);
        follower.replayAddComputeNode(new ComputeNode(1, host(1), HEARTBEAT_PORT));
        follower.replayAddBackend(new Backend(2, host(2), HEARTBEAT_PORT));
        Assertions.assertEquals(0, cn1.getDecommissionStartTimeMs());

        long before = System.currentTimeMillis();
        service.decommissionComputeNodes(decommissionClause(1));
        service.decommissionBackend(decommissionBackendClause(2));
        long after = System.currentTimeMillis();

        for (ComputeNode node : List.of(cn1, be2)) {
            Assertions.assertTrue(node.isDecommissioned());
            Assertions.assertTrue(node.getDecommissionStartTimeMs() >= before
                    && node.getDecommissionStartTimeMs() <= after, String.valueOf(node.getDecommissionStartTimeMs()));
        }

        // the follower has the time the leader recorded, not the time of the replay
        UpdateBackendInfo info1 = replayNextStateChange();
        Assertions.assertEquals(cn1.getDecommissionStartTimeMs(), info1.getDecommissionStartTimeMs());
        Assertions.assertEquals(cn1.getDecommissionStartTimeMs(),
                follower.getComputeNode(1).getDecommissionStartTimeMs());
        replayNextStateChange();
        Assertions.assertEquals(be2.getDecommissionStartTimeMs(), follower.getBackend(2).getDecommissionStartTimeMs());

        // decommissioning a node again, as with new TO and EXCLUDE lists, keeps the start time
        long start = cn1.getDecommissionStartTimeMs();
        service.decommissionComputeNodes(decommissionClause(1));
        Assertions.assertEquals(start, cn1.getDecommissionStartTimeMs());

        // cancel clears it, on the leader and on the follower
        service.cancelDecommissionBackend(cancelStmt(true, 1));
        Assertions.assertFalse(cn1.isDecommissioned());
        Assertions.assertEquals(0, cn1.getDecommissionStartTimeMs());
        UpdateBackendInfo cancelInfo = replayNextStateChange();
        Assertions.assertNull(cancelInfo.getDecommissionStartTimeMs());
        Assertions.assertFalse(follower.getComputeNode(1).isDecommissioned());
        Assertions.assertEquals(0, follower.getComputeNode(1).getDecommissionStartTimeMs());

        // and a later decommission starts again
        before = System.currentTimeMillis();
        service.decommissionComputeNodes(decommissionClause(1));
        Assertions.assertTrue(cn1.getDecommissionStartTimeMs() >= before);
        replayNextStateChange();
        Assertions.assertEquals(cn1.getDecommissionStartTimeMs(),
                follower.getComputeNode(1).getDecommissionStartTimeMs());
    }

    // A journal entry written before the start time existed marks the node and leaves it without a start time.
    @Test
    public void testReplayDecommissionWithoutStartTime() {
        ComputeNode cn1 = addComputeNode(1);
        Backend be2 = addBackend(2);
        for (ComputeNode node : List.of(cn1, be2)) {
            UpdateBackendInfo oldInfo = GsonUtils.GSON.fromJson(
                    "{\"id\":" + node.getId() + ",\"isDecommissioned\":true}", UpdateBackendInfo.class);
            Assertions.assertNull(oldInfo.getDecommissionStartTimeMs());
            service.replayBackendStateChange(oldInfo);
            Assertions.assertTrue(node.isDecommissioned());
            Assertions.assertEquals(0, node.getDecommissionStartTimeMs());

            // an entry that does not touch the mark leaves the start time alone
            node.setDecommissionStartTimeMs(1234);
            UpdateBackendInfo other = new UpdateBackendInfo(node.getId());
            other.setHost(node.getHost());
            service.replayBackendStateChange(other);
            Assertions.assertEquals(1234, node.getDecommissionStartTimeMs());

            UpdateBackendInfo withTime = new UpdateBackendInfo(node.getId());
            withTime.setDecommissioned(true);
            withTime.setDecommissionStartTimeMs(5678L);
            UpdateBackendInfo read = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(withTime), UpdateBackendInfo.class);
            Assertions.assertEquals(5678L, read.getDecommissionStartTimeMs());
            service.replayBackendStateChange(read);
            Assertions.assertEquals(5678, node.getDecommissionStartTimeMs());

            UpdateBackendInfo cancel = new UpdateBackendInfo(node.getId());
            cancel.setDecommissioned(false);
            service.replayBackendStateChange(cancel);
            Assertions.assertEquals(0, node.getDecommissionStartTimeMs());
        }
    }

    // ==================== CANCEL DECOMMISSION ====================

    @Test
    public void testCancelDecommissionComputeNodeClearsStarMgrThenWritesEditLog() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        ComputeNode cn2 = addComputeNode(2);
        cn1.setDecommissioned(true);
        follower.replayAddComputeNode(new ComputeNode(1, host(1), HEARTBEAT_PORT));
        follower.getComputeNode(1).setDecommissioned(true);

        // cn2 is not decommissioned: it is skipped
        service.cancelDecommissionBackend(cancelStmt(true, 1, 2));

        Assertions.assertFalse(cn1.isDecommissioned());
        Assertions.assertFalse(cn2.isDecommissioned());
        Assertions.assertTrue(cn1.isAvailable());
        InOrder inOrder = Mockito.inOrder(editLog, starOSAgent);
        inOrder.verify(starOSAgent).setWorkerDraining(workerAddr(1), 0L, false);
        inOrder.verify(editLog).logBackendStateChange(any(UpdateBackendInfo.class), any());
        Mockito.verify(starOSAgent, Mockito.times(1)).setWorkerDraining(anyString(), anyLong(), anyBoolean());
        Mockito.verify(editLog, Mockito.times(1)).logBackendStateChange(any(UpdateBackendInfo.class), any());

        UpdateBackendInfo info = (UpdateBackendInfo) UtFrameUtils.PseudoJournalReplayer
                .replayNextJournal(OperationType.OP_BACKEND_STATE_CHANGE_V2);
        Assertions.assertEquals(1, info.getId());
        Assertions.assertEquals(Boolean.FALSE, info.getDecommissioned());
        follower.replayBackendStateChange(info);
        Assertions.assertFalse(follower.getComputeNode(1).isDecommissioned());
    }

    @Test
    public void testCancelDecommissionComputeNodeFailsWhenStarMgrFails() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        addComputeNode(2);
        cn1.setDecommissioned(true);
        doThrow(new DdlException("starmgr is down")).when(starOSAgent).setWorkerDraining(workerAddr(1), 0L, false);

        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> service.cancelDecommissionBackend(cancelStmt(true, 1)));
        Assertions.assertTrue(e.getMessage().contains("starmgr is down"), e.getMessage());

        // The node must not get work while StarMgr still leaves its replicas out.
        Assertions.assertTrue(cn1.isDecommissioned());
        Assertions.assertFalse(cn1.isAvailable());
        verifyNoStateChangeLogged();
    }

    @Test
    public void testCancelDecommissionUnknownComputeNode() throws Exception {
        ComputeNode cn1 = addComputeNode(1);
        cn1.setDecommissioned(true);
        // CANCEL DECOMMISSION COMPUTE NODE does not find a backend, and the reverse
        Backend be3 = addBackend(3);
        be3.setDecommissioned(true);

        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> service.cancelDecommissionBackend(cancelStmt(true, 1, 3)));
        Assertions.assertTrue(e.getMessage().contains("compute node does not exists"), e.getMessage());
        e = Assertions.assertThrows(DdlException.class, () -> service.cancelDecommissionBackend(cancelStmt(false, 1)));
        Assertions.assertTrue(e.getMessage().contains("Backend does not exist"), e.getMessage());

        Assertions.assertTrue(cn1.isDecommissioned());
        Assertions.assertTrue(be3.isDecommissioned());
        verifyNoStateChangeLogged();
        verifyNoWorkerMarkChanged();
    }

    @Test
    public void testCancelDecommissionBackendInSharedData() throws Exception {
        Backend be1 = addBackend(1);
        Backend be2 = addBackend(2);
        be1.setDecommissioned(true);
        be2.setDecommissioned(true);

        // StarMgr fails: the statement fails and nothing is logged
        doThrow(new DdlException("starmgr is down")).when(starOSAgent).setWorkerDraining(workerAddr(1), 0L, false);
        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> service.cancelDecommissionBackend(cancelStmt(false, 1)));
        Assertions.assertTrue(e.getMessage().contains("starmgr is down"), e.getMessage());
        Assertions.assertTrue(be1.isDecommissioned());
        verifyNoStateChangeLogged();

        // StarMgr works: worker mark first, then the edit log
        service.cancelDecommissionBackend(cancelStmt(false, 2));
        Assertions.assertFalse(be2.isDecommissioned());
        InOrder inOrder = Mockito.inOrder(editLog, starOSAgent);
        inOrder.verify(starOSAgent).setWorkerDraining(workerAddr(1), 0L, false);
        inOrder.verify(starOSAgent).setWorkerDraining(workerAddr(2), 0L, false);
        inOrder.verify(editLog).logBackendStateChange(any(UpdateBackendInfo.class), any());
        Mockito.verify(starOSAgent, Mockito.times(2)).setWorkerDraining(anyString(), anyLong(), anyBoolean());
        Mockito.verify(editLog, Mockito.times(1)).logBackendStateChange(any(UpdateBackendInfo.class), any());
    }

    @Test
    public void testCancelDecommissionBackendInSharedNothingDoesNotCallStarMgr() throws Exception {
        runMode = RunMode.SHARED_NOTHING;
        Backend be1 = addBackend(1);
        be1.setDecommissioned(true);

        CancelAlterSystemStmt stmt = cancelStmt(false, 1);
        Assertions.assertFalse(stmt.isComputeNode());
        service.cancelDecommissionBackend(stmt);

        Assertions.assertFalse(be1.isDecommissioned());
        verify(editLog).logBackendStateChange(any(UpdateBackendInfo.class), any());
        verifyNoWorkerMarkChanged();
    }

    // ==================== replay ====================

    @Test
    public void testReplayBackendStateChangeOnComputeNode() {
        ComputeNode cn1 = addComputeNode(1);

        UpdateBackendInfo info = new UpdateBackendInfo(1);
        info.setDecommissioned(true);
        service.replayBackendStateChange(info);
        Assertions.assertTrue(cn1.isDecommissioned());

        // a log that does not carry the mark leaves it as it is
        service.replayBackendStateChange(new UpdateBackendInfo(1));
        Assertions.assertTrue(cn1.isDecommissioned());

        info = new UpdateBackendInfo(1);
        info.setDecommissioned(false);
        service.replayBackendStateChange(info);
        Assertions.assertFalse(cn1.isDecommissioned());

        // the node was dropped in the meantime
        UpdateBackendInfo unknown = new UpdateBackendInfo(99);
        unknown.setDecommissioned(true);
        Assertions.assertDoesNotThrow(() -> service.replayBackendStateChange(unknown));
    }

    // ==================== query queue capacity ====================

    private static void heartbeat(ComputeNode node, int cpuCores, long memLimitBytes) {
        BackendHbResponse response = new BackendHbResponse(node.getId(), node.getBePort(), node.getHttpPort(),
                node.getBrpcPort(), node.getStarletPort(), System.currentTimeMillis(), "v1", cpuCores, memLimitBytes);
        node.handleHbResponse(response, false);
    }

    @Test
    public void testIsExcludedFromNewWork() {
        ComputeNode cn = new ComputeNode(1, host(1), HEARTBEAT_PORT);
        Backend be = new Backend(2, host(2), HEARTBEAT_PORT);
        Assertions.assertFalse(cn.isExcludedFromNewWork());
        cn.setDecommissioned(true);
        be.setDecommissioned(true);
        Assertions.assertTrue(cn.isExcludedFromNewWork());
        Assertions.assertTrue(be.isExcludedFromNewWork());

        // A decommissioned backend of a shared-nothing cluster keeps serving queries until its tablets have moved.
        runMode = RunMode.SHARED_NOTHING;
        Assertions.assertFalse(cn.isExcludedFromNewWork());
        Assertions.assertFalse(be.isExcludedFromNewWork());
    }

    @Test
    public void testDecommissionedNodeLeavesBackendResourceStat() throws Exception {
        BackendResourceStat stat = BackendResourceStat.getInstance();
        ComputeNode cn1 = addComputeNode(1);
        ComputeNode cn2 = addComputeNode(2);
        Backend be3 = addBackend(3);
        heartbeat(cn1, 8, 800);
        heartbeat(cn2, 16, 1600);
        heartbeat(be3, 32, 3200);
        Assertions.assertEquals(3, stat.getNumBes(WH));
        Assertions.assertEquals((8 + 16 + 32) / 3, stat.getAvgNumCoresOfBe(WH));

        // decommission a compute node and a backend
        service.decommissionComputeNodes(decommissionClause(1));
        service.decommissionBackend(decommissionBackendClause(3));
        Assertions.assertEquals(1, stat.getNumBes(WH));
        Assertions.assertEquals(16, stat.getAvgNumCoresOfBe(WH));
        Assertions.assertEquals(16, stat.getMinNumCoresOfBe(WH));
        Assertions.assertEquals(1600, stat.getAvgMemLimitBytes(WH));

        // a heartbeat that reports other values does not bring the nodes back
        heartbeat(cn1, 4, 400);
        heartbeat(be3, 64, 6400);
        Assertions.assertEquals(4, cn1.getCpuCores());
        Assertions.assertEquals(1, stat.getNumBes(WH));
        Assertions.assertEquals(16, stat.getAvgNumCoresOfBe(WH));
        Assertions.assertEquals(1600, stat.getAvgMemLimitBytes(WH));

        // cancel: the nodes are counted again, with what they reported last
        service.cancelDecommissionBackend(cancelStmt(true, 1));
        Assertions.assertEquals(2, stat.getNumBes(WH));
        Assertions.assertEquals((4 + 16) / 2, stat.getAvgNumCoresOfBe(WH));
        Assertions.assertEquals(4, stat.getMinNumCoresOfBe(WH));
        Assertions.assertEquals((400 + 1600) / 2, stat.getAvgMemLimitBytes(WH));
        service.cancelDecommissionBackend(cancelStmt(false, 3));
        Assertions.assertEquals(3, stat.getNumBes(WH));
        Assertions.assertEquals((4 + 16 + 64) / 3, stat.getAvgNumCoresOfBe(WH));
        Assertions.assertEquals((400 + 1600 + 6400) / 3, stat.getAvgMemLimitBytes(WH));

        // and a heartbeat is counted again
        heartbeat(cn1, 10, 1000);
        Assertions.assertEquals((10 + 16 + 64) / 3, stat.getAvgNumCoresOfBe(WH));
    }

    @Test
    public void testReplayKeepsBackendResourceStatInStep() {
        BackendResourceStat stat = BackendResourceStat.getInstance();
        ComputeNode cn1 = addComputeNode(1);
        ComputeNode cn2 = addComputeNode(2);
        heartbeat(cn1, 8, 800);
        heartbeat(cn2, 16, 1600);
        Assertions.assertEquals(2, stat.getNumBes(WH));

        UpdateBackendInfo info = new UpdateBackendInfo(1);
        info.setDecommissioned(true);
        service.replayBackendStateChange(info);
        Assertions.assertEquals(1, stat.getNumBes(WH));
        Assertions.assertEquals(16, stat.getAvgNumCoresOfBe(WH));

        // replaying the same log again changes nothing
        service.replayBackendStateChange(info);
        Assertions.assertEquals(1, stat.getNumBes(WH));

        info = new UpdateBackendInfo(1);
        info.setDecommissioned(false);
        service.replayBackendStateChange(info);
        Assertions.assertEquals(2, stat.getNumBes(WH));
        Assertions.assertEquals(12, stat.getAvgNumCoresOfBe(WH));
    }

    @Test
    public void testSyncBackendResourceStat() {
        BackendResourceStat stat = BackendResourceStat.getInstance();
        ComputeNode cn1 = new ComputeNode(1, host(1), HEARTBEAT_PORT);
        cn1.setCpuCores(8);
        cn1.setMemLimitBytes(800);
        ComputeNode cn2 = new ComputeNode(2, host(2), HEARTBEAT_PORT);
        cn2.setCpuCores(16);
        cn2.setMemLimitBytes(1600);
        cn2.setDecommissioned(true);

        // what the load of an image does for every node
        for (ComputeNode node : Arrays.asList(cn1, cn2)) {
            node.syncBackendResourceStat();
        }
        Assertions.assertEquals(1, stat.getNumBes(WH));
        Assertions.assertEquals(8, stat.getAvgNumCoresOfBe(WH));
        Assertions.assertEquals(800, stat.getAvgMemLimitBytes(WH));

        // In shared-nothing a decommissioned backend still serves queries and is counted.
        runMode = RunMode.SHARED_NOTHING;
        cn2.syncBackendResourceStat();
        Assertions.assertEquals(2, stat.getNumBes(WH));
        Assertions.assertEquals(12, stat.getAvgNumCoresOfBe(WH));
    }

    @Test
    public void testDecommissionedBackendInSharedNothingStaysInBackendResourceStat() {
        runMode = RunMode.SHARED_NOTHING;
        BackendResourceStat stat = BackendResourceStat.getInstance();
        Backend be1 = addBackend(1);
        heartbeat(be1, 8, 800);
        Assertions.assertEquals(1, stat.getNumBes(WH));

        UpdateBackendInfo info = new UpdateBackendInfo(1);
        info.setDecommissioned(true);
        service.replayBackendStateChange(info);
        Assertions.assertTrue(be1.isDecommissioned());
        Assertions.assertEquals(1, stat.getNumBes(WH));

        heartbeat(be1, 16, 1600);
        Assertions.assertEquals(16, stat.getAvgNumCoresOfBe(WH));
        Assertions.assertEquals(1600, stat.getAvgMemLimitBytes(WH));
    }
}
