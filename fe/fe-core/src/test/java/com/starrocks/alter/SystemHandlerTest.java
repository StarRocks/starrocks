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


package com.starrocks.alter;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.DiskInfo;
import com.starrocks.catalog.FakeEditLog;
import com.starrocks.catalog.FakeGlobalStateMgr;
import com.starrocks.catalog.GlobalStateMgrTestUtil;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.StarRocksException;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.ast.AddBackendClause;
import com.starrocks.sql.ast.AddComputeNodeClause;
import com.starrocks.sql.ast.AlterClause;
import com.starrocks.sql.ast.AlterSystemStmt;
import com.starrocks.sql.ast.CancelAlterSystemStmt;
import com.starrocks.sql.ast.DecommissionBackendClause;
import com.starrocks.sql.ast.DecommissionComputeNodeClause;
import com.starrocks.sql.ast.DropBackendClause;
import com.starrocks.sql.ast.DropComputeNodeClause;
import com.starrocks.sql.ast.ModifyBackendClause;
import com.starrocks.sql.ast.ModifyFrontendAddressClause;
import com.starrocks.sql.ast.TransferLeaderClause;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.warehouse.Warehouse;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class SystemHandlerTest {

    private SystemHandler systemHandler;
    private GlobalStateMgr globalStateMgr;
    private static FakeEditLog fakeEditLog;
    private static FakeGlobalStateMgr fakeGlobalStateMgr;

    @BeforeEach
    public void setUp() throws Exception {
        fakeEditLog = new FakeEditLog();
        fakeGlobalStateMgr = new FakeGlobalStateMgr();
        globalStateMgr = GlobalStateMgrTestUtil.createTestState();
        globalStateMgr.getWarehouseMgr().initDefaultWarehouse();
        FakeGlobalStateMgr.setGlobalStateMgr(globalStateMgr);
        systemHandler = new SystemHandler();
    }

    @Test
    public void testTransferLeaderRejectedInSharedDataMode() {
        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return true;
            }
        };
        // The guard runs before the host/port are even read, so an un-analyzed clause suffices.
        TransferLeaderClause clause = new TransferLeaderClause("127.0.0.1:9010", false);
        List<AlterClause> clauses = new ArrayList<>();
        clauses.add(clause);
        RuntimeException e = assertThrows(RuntimeException.class,
                () -> systemHandler.process(clauses, null, null));
        assertThat(e.getMessage(), containsString("not supported in shared-data mode"));
        assertThat(e.getMessage(), containsString("restart the current leader FE"));
    }

    @Test
    public void testTransferLeaderRejectedWhenNoLongerLeader() {
        // A queued TRANSFER LEADER dequeues from process()'s monitor only after a concurrent transfer
        // finished - possibly having already moved leadership away. It must fail here instead of
        // driving a second transfer through the JE admin from a non-leader node.
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean isLeader() {
                return false;
            }
        };
        TransferLeaderClause clause = new TransferLeaderClause("127.0.0.1:9010", false);
        List<AlterClause> clauses = new ArrayList<>();
        clauses.add(clause);
        RuntimeException e = assertThrows(RuntimeException.class,
                () -> systemHandler.process(clauses, null, null));
        assertThat(e.getMessage(), containsString("no longer the leader"));
    }

    @Test
    public void testModifyBackendAddressLogic() {
        assertThrows(RuntimeException.class, () -> {
            ModifyBackendClause clause = new ModifyBackendClause("127.0.0.1", "sandbox-fqdn");
            List<AlterClause> clauses = new ArrayList<>();
            clauses.add(clause);
            systemHandler.process(clauses, null, null);
        });
    }

    @Test
    public void testModifyFrontendAddressLogic() {
        assertThrows(NullPointerException.class, () -> {
            ModifyFrontendAddressClause clause = new ModifyFrontendAddressClause("127.0.0.1", "sandbox-fqdn");
            List<AlterClause> clauses = new ArrayList<>();
            clauses.add(clause);
            systemHandler.process(clauses, null, null);
        });
    }

    @Test
    public void testDecommissionInvalidBackend() {
        List<String> hostAndPorts = Lists.newArrayList("192.168.1.11:1234");
        DecommissionBackendClause decommissionBackendClause = new DecommissionBackendClause(hostAndPorts);
        Analyzer.analyze(new AlterSystemStmt(decommissionBackendClause), new ConnectContext());

        Throwable exception = assertThrows(RuntimeException.class, () -> {
            systemHandler.process(Lists.newArrayList(decommissionBackendClause), null, null);
        });
        assertThat(exception.getMessage(), containsString("Backend does not exist"));
    }

    @Test
    public void testDecommissionBackendsReplicasRequirement() {
        List<String> hostAndPorts = Lists.newArrayList("host1:123");
        DecommissionBackendClause decommissionBackendClause = new DecommissionBackendClause(hostAndPorts);
        Analyzer.analyze(new AlterSystemStmt(decommissionBackendClause), new ConnectContext());

        Throwable exception = assertThrows(RuntimeException.class, () -> {
            systemHandler.process(Lists.newArrayList(decommissionBackendClause), null, null);
        });
        assertThat(exception.getMessage(), containsString("It will cause insufficient BE number"));
    }

    @Test
    public void testDecommissionBackendsSpaceRequirement() {
        List<String> hostAndPorts = Lists.newArrayList("host1:123");
        DecommissionBackendClause decommissionBackendClause = new DecommissionBackendClause(hostAndPorts);
        Analyzer.analyze(new AlterSystemStmt(decommissionBackendClause), new ConnectContext());

        DiskInfo diskInfo = new DiskInfo("/data");
        diskInfo.setAvailableCapacityB(100);
        diskInfo.setDataUsedCapacityB(900);
        diskInfo.setTotalCapacityB(1000);
        Map<String, DiskInfo> diskInfoMap = Maps.newHashMap();
        diskInfoMap.put("/data", diskInfo);

        for (Backend backend : GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackends()) {
            backend.setDisks(ImmutableMap.copyOf(diskInfoMap));
        }

        Throwable exception = assertThrows(RuntimeException.class, () -> {
            systemHandler.process(Lists.newArrayList(decommissionBackendClause), null, null);
        });
        assertThat(exception.getMessage(), containsString("It will cause insufficient disk space"));
    }

    @Test
    public void testDecommissionBackends() throws StarRocksException {
        List<String> hostAndPorts = Lists.newArrayList("host1:123");
        DecommissionBackendClause decommissionBackendClause = new DecommissionBackendClause(hostAndPorts);
        Analyzer.analyze(new AlterSystemStmt(decommissionBackendClause), new ConnectContext());

        Backend backend4 = new Backend(100, "host4", 123);
        backend4.setAlive(true);
        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().addBackend(backend4);

        DiskInfo diskInfo = new DiskInfo("/data");
        diskInfo.setAvailableCapacityB(900);
        diskInfo.setDataUsedCapacityB(100);
        diskInfo.setTotalCapacityB(1000);
        Map<String, DiskInfo> diskInfoMap = Maps.newHashMap();
        diskInfoMap.put("/data", diskInfo);

        for (Backend backend : GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackends()) {
            backend.setDisks(ImmutableMap.copyOf(diskInfoMap));
        }

        systemHandler.process(Lists.newArrayList(decommissionBackendClause), null, null);
    }

    void skipIfNotTheDefaultWarehouseManagerImplementation() {
        WarehouseManager mgr = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        Assumptions.assumeTrue(WarehouseManager.class.getName().equals(mgr.getClass().getName()));
    }

    @Test
    public void testAddBackendIntoCNGroup() throws StarRocksException {
        String warehouseName = WarehouseManager.DEFAULT_WAREHOUSE_NAME;
        ConnectContext connectContext = new ConnectContext();
        connectContext.setThreadLocalInfo();
        {
            List<String> hostAndPorts = Lists.newArrayList("127.0.0.1:13567");
            AddBackendClause clause = new AddBackendClause(hostAndPorts, warehouseName, "", NodePosition.ZERO);
            Analyzer.analyze(new AlterSystemStmt(clause), new ConnectContext());
            systemHandler.process(Lists.newArrayList(clause), null, null);
            Backend node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                    .getBackendWithHeartbeatPort("127.0.0.1", 13567);
            Assertions.assertNotNull(node);
            Warehouse warehouse =
                    GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouseAllowNull(warehouseName);
            Assertions.assertEquals(warehouse.getId(), node.getWarehouseId());
            Assertions.assertEquals(node.getWorkerGroupId(), (long) warehouse.getWorkerGroupIds().get(0));
        }

        // The following code is only true for the open source WarehouseManager implementation.
        skipIfNotTheDefaultWarehouseManagerImplementation();
        {
            List<String> hostAndPorts = Lists.newArrayList("127.0.0.1:1234");
            AddBackendClause clause = new AddBackendClause(hostAndPorts, warehouseName, "cngroup1", NodePosition.ZERO);
            Analyzer.analyze(new AlterSystemStmt(clause), new ConnectContext());
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> systemHandler.process(Lists.newArrayList(clause), null, null));
            Assertions.assertTrue(exception.getMessage().contains(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED.formatErrorMsg()));
            ConnectContext connCtx = ConnectContext.get();
            Assertions.assertEquals(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED, connCtx.getState().getErrorCode());
        }
    }

    @Test
    public void testAddComputeNodeIntoCNGroup() throws StarRocksException {
        String warehouseName = WarehouseManager.DEFAULT_WAREHOUSE_NAME;
        ConnectContext connectContext = new ConnectContext();
        connectContext.setThreadLocalInfo();
        {
            List<String> hostAndPorts = Lists.newArrayList("127.0.0.1:13567");
            AddComputeNodeClause clause = new AddComputeNodeClause(hostAndPorts, warehouseName, "", NodePosition.ZERO);
            Analyzer.analyze(new AlterSystemStmt(clause), new ConnectContext());
            systemHandler.process(Lists.newArrayList(clause), null, null);
            ComputeNode node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                    .getComputeNodeWithHeartbeatPort("127.0.0.1", 13567);
            Assertions.assertNotNull(node);
            Warehouse warehouse =
                    GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouseAllowNull(warehouseName);
            Assertions.assertEquals(warehouse.getId(), node.getWarehouseId());
            Assertions.assertEquals(node.getWorkerGroupId(), (long) warehouse.getWorkerGroupIds().get(0));
        }

        // The following code is only true for the open source WarehouseManager implementation.
        skipIfNotTheDefaultWarehouseManagerImplementation();
        {
            List<String> hostAndPorts = Lists.newArrayList("127.0.0.1:1234");
            AddComputeNodeClause clause = new AddComputeNodeClause(hostAndPorts, warehouseName, "cngroup1", NodePosition.ZERO);
            Analyzer.analyze(new AlterSystemStmt(clause), new ConnectContext());
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> systemHandler.process(Lists.newArrayList(clause), null, null));
            Assertions.assertTrue(exception.getMessage().contains(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED.formatErrorMsg()));
            ConnectContext connCtx = ConnectContext.get();
            Assertions.assertEquals(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED, connCtx.getState().getErrorCode());
        }
    }

    @Test
    public void testDropBackendFromCNGroup() throws StarRocksException {
        String warehouseName = WarehouseManager.DEFAULT_WAREHOUSE_NAME;
        ConnectContext connectContext = new ConnectContext();
        connectContext.setThreadLocalInfo();

        SystemInfoService sysInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();

        long nodeId = 10086;
        Backend backend = new Backend(nodeId, "127.0.0.1", 10086);
        String hostPort = String.format("%s:%d", backend.getHost(), backend.getHeartbeatPort());
        {
            ExceptionChecker.expectThrowsNoException(() -> sysInfo.addBackend(backend));

            List<String> hostAndPorts = Lists.newArrayList(hostPort);
            DropBackendClause clause = new DropBackendClause(hostAndPorts, false, warehouseName, "", NodePosition.ZERO);
            Analyzer.analyze(new AlterSystemStmt(clause), new ConnectContext());
            systemHandler.process(Lists.newArrayList(clause), null, null);

            Backend node = sysInfo.getBackend(nodeId);
            // removed successfully
            Assertions.assertNull(node);
        }

        // The following code is only true for the open source WarehouseManager implementation.
        skipIfNotTheDefaultWarehouseManagerImplementation();
        {
            ExceptionChecker.expectThrowsNoException(() -> sysInfo.addBackend(backend));
            List<String> hostAndPorts = Lists.newArrayList(hostPort);
            DropBackendClause clause = new DropBackendClause(hostAndPorts, false, warehouseName, "cngroup1", NodePosition.ZERO);
            Analyzer.analyze(new AlterSystemStmt(clause), new ConnectContext());
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> systemHandler.process(Lists.newArrayList(clause), null, null));
            Assertions.assertTrue(exception.getMessage().contains(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED.formatErrorMsg()));
            ConnectContext connCtx = ConnectContext.get();
            Assertions.assertEquals(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED, connCtx.getState().getErrorCode());

            Backend node = sysInfo.getBackend(nodeId);
            // The node is still there not removed
            Assertions.assertNotNull(node);
        }
    }

    @Test
    public void testDropComputeNodeFromCNGroup() throws StarRocksException {
        String warehouseName = WarehouseManager.DEFAULT_WAREHOUSE_NAME;
        ConnectContext connectContext = new ConnectContext();
        connectContext.setThreadLocalInfo();

        SystemInfoService sysInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();

        long nodeId = 10086;
        ComputeNode cnNode = new ComputeNode(nodeId, "127.0.0.1", 10086);
        String hostPort = String.format("%s:%d", cnNode.getHost(), cnNode.getHeartbeatPort());
        {
            ExceptionChecker.expectThrowsNoException(() -> sysInfo.addComputeNode(cnNode));

            List<String> hostAndPorts = Lists.newArrayList(hostPort);
            DropComputeNodeClause clause = new DropComputeNodeClause(hostAndPorts, warehouseName, "", NodePosition.ZERO);
            Analyzer.analyze(new AlterSystemStmt(clause), new ConnectContext());
            systemHandler.process(Lists.newArrayList(clause), null, null);

            ComputeNode node = sysInfo.getComputeNode(nodeId);
            // removed successfully
            Assertions.assertNull(node);
        }

        // The following code is only true for the open source WarehouseManager implementation.
        skipIfNotTheDefaultWarehouseManagerImplementation();
        {
            ExceptionChecker.expectThrowsNoException(() -> sysInfo.addComputeNode(cnNode));

            List<String> hostAndPorts = Lists.newArrayList(hostPort);
            DropComputeNodeClause clause = new DropComputeNodeClause(hostAndPorts, warehouseName, "cngroup1", NodePosition.ZERO);
            Analyzer.analyze(new AlterSystemStmt(clause), new ConnectContext());
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> systemHandler.process(Lists.newArrayList(clause), null, null));
            Assertions.assertTrue(exception.getMessage().contains(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED.formatErrorMsg()));
            ConnectContext connCtx = ConnectContext.get();
            Assertions.assertEquals(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED, connCtx.getState().getErrorCode());

            ComputeNode node = sysInfo.getComputeNode(nodeId);
            // The node is still there not removed
            Assertions.assertNotNull(node);
        }
    }

    // ==================== CN decommission in shared-data ====================

    private void mockSharedDataMode() {
        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };
    }

    private StarOSAgent mockStarOSAgent() {
        StarOSAgent starOSAgent = Mockito.mock(StarOSAgent.class);
        new MockUp<GlobalStateMgr>() {
            @Mock
            public StarOSAgent getStarOSAgent() {
                return starOSAgent;
            }
        };
        return starOSAgent;
    }

    private static ComputeNode newAliveComputeNode(long id, String host, int starletPort) {
        ComputeNode node = new ComputeNode(id, host, 9050);
        node.setStarletPort(starletPort);
        node.setAlive(true);
        return node;
    }

    @Test
    public void testDecommissionComputeNodeInSharedNothing() {
        SystemInfoService sysInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        ComputeNode cn1 = newAliveComputeNode(20001, "192.168.9.1", 9070);
        sysInfo.addComputeNode(cn1);
        sysInfo.addComputeNode(newAliveComputeNode(20002, "192.168.9.2", 9070));

        DecommissionComputeNodeClause clause =
                new DecommissionComputeNodeClause(Lists.newArrayList("192.168.9.1:9050"));
        Analyzer.analyze(new AlterSystemStmt(clause), new ConnectContext());
        RuntimeException e = assertThrows(RuntimeException.class,
                () -> systemHandler.process(Lists.newArrayList(clause), null, null));
        assertThat(e.getMessage(), containsString("only supported in shared-data mode"));
        Assertions.assertFalse(cn1.isDecommissioned());
    }

    @Test
    public void testDecommissionAndCancelComputeNode() throws Exception {
        mockSharedDataMode();
        StarOSAgent starOSAgent = mockStarOSAgent();
        SystemInfoService sysInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        ComputeNode cn1 = newAliveComputeNode(20001, "192.168.9.1", 9070);
        ComputeNode cn2 = newAliveComputeNode(20002, "192.168.9.2", 9070);
        sysInfo.addComputeNode(cn1);
        sysInfo.addComputeNode(cn2);

        // unknown node
        DecommissionComputeNodeClause unknown =
                new DecommissionComputeNodeClause(Lists.newArrayList("192.168.9.9:9050"));
        Analyzer.analyze(new AlterSystemStmt(unknown), new ConnectContext());
        RuntimeException e = assertThrows(RuntimeException.class,
                () -> systemHandler.process(Lists.newArrayList(unknown), null, null));
        assertThat(e.getMessage(), containsString("compute node does not exists"));

        // ALTER SYSTEM DECOMMISSION COMPUTE NODE
        DecommissionComputeNodeClause clause =
                new DecommissionComputeNodeClause(Lists.newArrayList("192.168.9.1:9050"));
        Analyzer.analyze(new AlterSystemStmt(clause), new ConnectContext());
        systemHandler.process(Lists.newArrayList(clause), null, null);
        Assertions.assertTrue(cn1.isDecommissioned());
        Assertions.assertFalse(cn2.isDecommissioned());
        Mockito.verify(starOSAgent).setWorkerDraining("192.168.9.1:9070", 0L, true);

        // CANCEL DECOMMISSION COMPUTE NODE
        CancelAlterSystemStmt cancel =
                new CancelAlterSystemStmt(Lists.newArrayList("192.168.9.1:9050"), true, NodePosition.ZERO);
        Analyzer.analyze(cancel, new ConnectContext());
        systemHandler.cancel(cancel);
        Assertions.assertFalse(cn1.isDecommissioned());
        Mockito.verify(starOSAgent).setWorkerDraining("192.168.9.1:9070", 0L, false);
    }

    // In shared-data nothing drops a decommissioned node but the operator, even with
    // drop_backend_after_decommission set.
    @Test
    public void testDecommissionedNodeIsNotDroppedInSharedData() throws Exception {
        boolean oldValue = Config.drop_backend_after_decommission;
        Config.drop_backend_after_decommission = true;
        try {
            SystemInfoService sysInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
            Backend backend = sysInfo.getBackendWithHeartbeatPort("host1", 123);
            Assertions.assertNotNull(backend);
            long backendId = backend.getId();
            backend.setDecommissioned(true);
            ComputeNode cn1 = newAliveComputeNode(20001, "192.168.9.1", 9070);
            cn1.setDecommissioned(true);
            sysInfo.addComputeNode(cn1);

            new MockUp<RunMode>() {
                @Mock
                public RunMode getCurrentRunMode() {
                    return sharedData ? RunMode.SHARED_DATA : RunMode.SHARED_NOTHING;
                }
            };
            StarOSAgent starOSAgent = mockStarOSAgent();
            Mockito.when(starOSAgent.isWorkerDraining(Mockito.anyString())).thenReturn(true);

            sharedData = true;
            for (int i = 0; i < 3; i++) {
                systemHandler.runAfterLeaseValid();
            }
            Assertions.assertSame(backend, sysInfo.getBackend(backendId));
            Assertions.assertSame(cn1, sysInfo.getComputeNode(20001));
            Assertions.assertTrue(backend.isDecommissioned());
            Mockito.verify(starOSAgent, Mockito.never()).removeWorker(Mockito.anyString(), Mockito.anyLong());
        } finally {
            Config.drop_backend_after_decommission = oldValue;
        }
    }

    private boolean sharedData = true;

    @Test
    public void testSyncWorkerDecommission() throws Exception {
        mockSharedDataMode();
        StarOSAgent starOSAgent = mockStarOSAgent();
        SystemInfoService sysInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();

        // the worker has no mark: the call of the statement failed, or the worker was replaced
        ComputeNode unmarked = newAliveComputeNode(20001, "192.168.9.1", 9070);
        // the worker already has the mark
        ComputeNode marked = newAliveComputeNode(20002, "192.168.9.2", 9070);
        // no worker
        ComputeNode noWorker = newAliveComputeNode(20003, "192.168.9.3", 9070);
        // the node has not reported its starlet port
        ComputeNode noStarletPort = newAliveComputeNode(20004, "192.168.9.4", 0);
        // not decommissioned
        ComputeNode normal = newAliveComputeNode(20005, "192.168.9.5", 9070);
        // StarMgr fails to answer for this one
        ComputeNode getFails = newAliveComputeNode(20006, "192.168.9.6", 9070);
        // StarMgr fails to set the mark of this one
        ComputeNode setFails = newAliveComputeNode(20007, "192.168.9.7", 9070);
        // a backend of a shared-data cluster is handled like a compute node
        Backend unmarkedBackend = new Backend(20008, "192.168.9.8", 9050);
        unmarkedBackend.setStarletPort(9070);
        unmarkedBackend.setAlive(true);
        // a dead node keeps its mark in step too
        ComputeNode dead = newAliveComputeNode(20009, "192.168.9.9", 9070);
        dead.setAlive(false);

        for (ComputeNode node : Lists.newArrayList(unmarked, marked, noWorker, noStarletPort, normal, getFails,
                setFails, dead)) {
            sysInfo.addComputeNode(node);
            node.setDecommissioned(node != normal);
        }
        sysInfo.addBackend(unmarkedBackend);
        unmarkedBackend.setDecommissioned(true);

        Mockito.when(starOSAgent.isWorkerDraining(Mockito.anyString())).thenReturn(false);
        Mockito.when(starOSAgent.isWorkerDraining("192.168.9.2:9070")).thenReturn(true);
        Mockito.when(starOSAgent.isWorkerDraining("192.168.9.3:9070")).thenReturn(null);
        Mockito.when(starOSAgent.isWorkerDraining("192.168.9.6:9070"))
                .thenThrow(new DdlException("starmgr is down"));
        Mockito.doThrow(new DdlException("starmgr is down"))
                .when(starOSAgent).setWorkerDraining("192.168.9.7:9070", 0L, true);

        systemHandler.runAfterLeaseValid();

        Mockito.verify(starOSAgent).setWorkerDraining("192.168.9.1:9070", 0L, true);
        Mockito.verify(starOSAgent).setWorkerDraining("192.168.9.7:9070", 0L, true);
        Mockito.verify(starOSAgent).setWorkerDraining("192.168.9.8:9070", 0L, true);
        Mockito.verify(starOSAgent).setWorkerDraining("192.168.9.9:9070", 0L, true);
        // nothing else is set, and the mark is never cleared here
        Mockito.verify(starOSAgent, Mockito.times(4))
                .setWorkerDraining(Mockito.anyString(), Mockito.anyLong(), Mockito.anyBoolean());
        // the round never sends the TO and EXCLUDE nodes, which the FE does not keep
        Mockito.verify(starOSAgent, Mockito.never())
                .setWorkerDraining(Mockito.anyString(), Mockito.anyLong(), Mockito.anyList(), Mockito.anyList());
        Mockito.verify(starOSAgent, Mockito.never()).isWorkerDraining("192.168.9.4:0");
        Mockito.verify(starOSAgent, Mockito.never()).isWorkerDraining("192.168.9.5:9070");

        // nothing changed on the FE side
        Assertions.assertTrue(unmarked.isDecommissioned());
        Assertions.assertFalse(normal.isDecommissioned());

        // next round: the workers now carry the mark, so nothing is set again
        Mockito.clearInvocations(starOSAgent);
        Mockito.when(starOSAgent.isWorkerDraining(Mockito.anyString())).thenReturn(true);
        systemHandler.runAfterLeaseValid();
        Mockito.verify(starOSAgent, Mockito.never())
                .setWorkerDraining(Mockito.anyString(), Mockito.anyLong(), Mockito.anyBoolean());
    }

    // The reconcile is a shared-data thing: StarMgr is not asked anything in shared-nothing.
    @Test
    public void testNoWorkerSyncInSharedNothing() throws Exception {
        boolean oldValue = Config.drop_backend_after_decommission;
        Config.drop_backend_after_decommission = false;
        try {
            StarOSAgent starOSAgent = mockStarOSAgent();
            SystemInfoService sysInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
            Backend backend = sysInfo.getBackendWithHeartbeatPort("host1", 123);
            backend.setStarletPort(9070);
            backend.setDecommissioned(true);

            systemHandler.runAfterLeaseValid();

            Mockito.verifyNoInteractions(starOSAgent);
        } finally {
            Config.drop_backend_after_decommission = oldValue;
        }
    }
}
