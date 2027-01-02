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

package com.starrocks.planner;

import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.StarRocksException;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.lake.qe.scheduler.DefaultSharedDataWorkerProvider;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariableConstants.ComputationFragmentSchedulingPolicy;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.service.FrontendServiceImpl;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TCreatePartitionRequest;
import com.starrocks.thrift.TCreatePartitionResult;
import com.starrocks.thrift.TImmutablePartitionRequest;
import com.starrocks.thrift.TImmutablePartitionResult;
import com.starrocks.thrift.TNodeInfo;
import com.starrocks.thrift.TOlapTablePartition;
import com.starrocks.thrift.TOlapTablePartitionParam;
import com.starrocks.thrift.TOlapTableSink;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TTabletLocation;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TransactionState;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.thrift.TException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * FE and StarOS check the compute nodes separately. For a few seconds after a node goes down or comes back, StarOS
 * assigns tablets to a node that FE sees as dead. A load has to write these tablets through another node, not fail.
 *
 * <p>Only two things are scripted here: which nodes StarOS assigns the tablets to, and which nodes FE sees as dead.
 */
public class DeadTabletOwnerLoadTest {
    private static final String DB = "dead_tablet_owner_test";

    // StarOS assigns every tablet to OWNER unless a test says otherwise.
    private static final long OWNER = 50001L;
    private static final long SECOND = 50002L;
    private static final long THIRD = 50003L;
    private static final List<Long> NODES = List.of(OWNER, SECOND, THIRD);
    // Neither FE nor the worker group has this node.
    private static final long UNKNOWN = 59999L;

    @Mocked
    private ExecuteEnv executeEnv;

    private static ConnectContext connectContext;

    private final Set<Long> deadNodes = ConcurrentHashMap.newKeySet();
    // What StarOS answers when it is asked for one tablet, and for a batch. Null fails the batch.
    private List<Long> assignedNodes = List.of(OWNER);
    private List<Long> batchAssignedNodes = List.of(OWNER);
    private int tabletLookups;
    private int workerGroupLookups;
    private TransactionState txnState = new TransactionState();

    @BeforeAll
    public static void beforeClass() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.enable_strict_storage_medium_check = false;
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        for (long node : NODES) {
            UtFrameUtils.addMockComputeNode((int) node);
        }
        connectContext = UtFrameUtils.createDefaultCtx();
        new StarRocksAssert(connectContext).withDatabase(DB).useDatabase(DB)
                .withTable("CREATE TABLE by_hash (k INT, v INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 8")
                .withTable("CREATE TABLE one_bucket (k INT, v INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1")
                .withTable("CREATE TABLE by_day (dt DATE, v INT) DUPLICATE KEY(dt) PARTITION BY date_trunc('day', dt) " +
                        "DISTRIBUTED BY RANDOM BUCKETS 8")
                .withTable("CREATE TABLE by_day_one_bucket (dt DATE, v INT) DUPLICATE KEY(dt) " +
                        "PARTITION BY date_trunc('day', dt) DISTRIBUTED BY RANDOM BUCKETS 1");
    }

    @BeforeEach
    public void setUp() {
        // Daemons look up tablets and nodes too. Count only what the test itself asks for.
        Thread testThread = Thread.currentThread();
        new MockUp<StarOSAgent>() {
            @Mock
            public List<Long> getAllNodeIdsByShard(long shardId, long workerGroupId) {
                if (Thread.currentThread() == testThread) {
                    ++tabletLookups;
                }
                return assignedNodes;
            }

            @Mock
            public Map<Long, List<Long>> getAllNodeIdsByShards(List<Long> shardIds, long workerGroupId)
                    throws StarRocksException {
                if (batchAssignedNodes == null) {
                    throw new StarRocksException("injected batch lookup failure");
                }
                return shardIds.stream().collect(Collectors.toMap(id -> id, id -> batchAssignedNodes));
            }

            @Mock
            public List<Long> getWorkersByWorkerGroup(long workerGroupId) {
                if (Thread.currentThread() == testThread) {
                    ++workerGroupLookups;
                }
                return NODES;
            }
        };
        // Not setAlive(false): the next heartbeat would bring the node back.
        new MockUp<ComputeNode>() {
            @Mock
            public boolean isAlive(Invocation inv) {
                ComputeNode node = inv.getInvokedInstance();
                return !deadNodes.contains(node.getId()) && inv.<Boolean>proceed();
            }
        };
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return txnState;
            }
        };
    }

    @Test
    public void testPlanKeepsAliveOwner() throws Exception {
        assertWrittenBy(OWNER, planLoad("by_hash"));
        Assertions.assertEquals(0, tabletLookups);
    }

    @Test
    public void testPlanReplacesDeadOwner() throws Exception {
        planLoad("by_hash");
        int normalLookups = workerGroupLookups;

        deadNodes.add(OWNER);
        workerGroupLookups = 0;
        List<TTabletLocation> locations = planLoad("by_hash");
        // The batch lookup already told who the dead owner is, and one look at the worker group serves all the tablets.
        Assertions.assertEquals(0, tabletLookups);
        Assertions.assertEquals(normalLookups + 1, workerGroupLookups);
        assertWrittenByBackups(locations);
    }

    @Test
    public void testPlanDoesNotUseDeadBackup() throws Exception {
        deadNodes.addAll(List.of(OWNER, SECOND));
        assertWrittenBy(THIRD, planLoad("by_hash"));
    }

    @Test
    public void testPlanPrefersAnotherAliveOwnerOverBackup() throws Exception {
        batchAssignedNodes = List.of(OWNER, THIRD);
        deadNodes.add(OWNER);
        assertWrittenBy(THIRD, planLoad("by_hash"));
    }

    @Test
    public void testPlanReplacesDeadOwnerWhenBatchLookupFails() throws Exception {
        batchAssignedNodes = null;
        assertWrittenBy(OWNER, planLoad("by_hash"));
        deadNodes.add(OWNER);
        assertWrittenByBackups(planLoad("by_hash"));
    }

    @Test
    public void testPlanLooksUpTabletAgainWhenOwnerLeftWorkerGroup() throws Exception {
        batchAssignedNodes = List.of(UNKNOWN);
        assignedNodes = List.of(THIRD);
        assertWrittenBy(THIRD, planLoad("by_hash"));

        assignedNodes = List.of(OWNER);
        deadNodes.add(OWNER);
        assertWrittenByBackups(planLoad("by_hash"));
    }

    // It must not become a StarRocksException: routine load would pause the job.
    @Test
    public void testPlanReportsNoNodesInWarehouse() {
        deadNodes.addAll(NODES);
        assertPlanFailsWithNoNodesInWarehouse();

        deadNodes.clear();
        for (List<Long> nodes : List.of(List.<Long>of(), List.of(UNKNOWN))) {
            batchAssignedNodes = nodes;
            assignedNodes = nodes;
            assertPlanFailsWithNoNodesInWarehouse();
        }
    }

    @Test
    public void testMultiNodeWritePlanReplacesDeadOwner() throws Exception {
        deadNodes.add(OWNER);
        assertSpreadOverAliveNodes(OlapTableSink.createLocation(table("one_bucket"), partitionParam("one_bucket"), false,
                WarehouseManager.DEFAULT_RESOURCE, txnState, NODES.size()).getTablets());
    }

    @Test
    public void testInsertReplacesDeadOwner() throws Exception {
        deadNodes.add(OWNER);
        connectContext.getState().reset();
        ExecPlan plan = UtFrameUtils.getPlanAndFragment(connectContext, "INSERT INTO by_hash VALUES (1, 1)").second;
        TOlapTableSink sink = plan.getFragments().stream()
                .map(PlanFragment::getSink)
                .filter(OlapTableSink.class::isInstance)
                .findFirst().orElseThrow()
                .toThrift().getOlap_table_sink();
        assertWrittenByBackups(sink.getLocation().getTablets());
        assertNodesInfoCovers(sink.getLocation().getTablets(), sink.getNodes_info().getNodes());
        // A lookup that failed on the way would have left its error in the session.
        Assertions.assertFalse(connectContext.getState().isError());
    }

    @Test
    public void testCreatePartitionReplacesDeadOwner() throws Exception {
        // Creating the partition looks up the worker group too, so count on a partition that exists.
        createPartition("by_day", "2026-01-01");
        txnState = new TransactionState();
        workerGroupLookups = 0;
        assertWrittenBy(OWNER, createPartition("by_day", "2026-01-01"));
        int normalLookups = workerGroupLookups;

        txnState = new TransactionState();
        deadNodes.add(OWNER);
        workerGroupLookups = 0;
        List<TTabletLocation> locations = createPartition("by_day", "2026-01-01");
        Assertions.assertEquals(normalLookups + 1, workerGroupLookups);
        assertWrittenByBackups(locations);
    }

    @Test
    public void testMultiNodeWriteCreatePartitionReplacesDeadOwner() throws Exception {
        txnState.setMultiNodeWriteWidth(table("by_day_one_bucket").getId(), NODES.size());
        deadNodes.add(OWNER);
        assertSpreadOverAliveNodes(createPartition("by_day_one_bucket", "2026-01-02"));
    }

    @Test
    public void testUpdateImmutablePartitionReplacesDeadOwner() throws Exception {
        assertWrittenBy(OWNER, createPartition("by_day", "2026-01-03"));
        deadNodes.add(OWNER);
        // The only sub-partition is full, so the load gets a new one.
        assertWrittenByBackups(updateImmutablePartition("by_day", "2026-01-03"));
    }

    @Test
    public void testMultiNodeWriteUpdateImmutablePartitionReplacesDeadOwner() throws Exception {
        txnState.setMultiNodeWriteWidth(table("by_day_one_bucket").getId(), NODES.size());
        createPartition("by_day_one_bucket", "2026-01-04");
        deadNodes.add(OWNER);
        assertSpreadOverAliveNodes(updateImmutablePartition("by_day_one_bucket", "2026-01-04"));
    }

    // Without multi-node write, a second node writing the same tablet in the same transaction overwrites the
    // transaction log of the first one, and its rows are lost. The sinks of a load ask one after another, so none of
    // them may get another node because the owner came back in between.
    @Test
    public void testAllSinksUseTheSameBackupWhenOwnerComesBack() throws Exception {
        deadNodes.add(OWNER);
        List<TTabletLocation> created = createPartition("by_day", "2026-01-05");
        assertWrittenByBackups(created);
        List<TTabletLocation> added = updateImmutablePartition("by_day", "2026-01-05");
        assertWrittenByBackups(added);

        deadNodes.clear();
        Assertions.assertEquals(created, createPartition("by_day", "2026-01-05"));
        Assertions.assertEquals(added, updateImmutablePartition("by_day", "2026-01-05"));

        // It only holds for that transaction.
        txnState = new TransactionState();
        assertWrittenBy(OWNER, createPartition("by_day", "2026-01-05"));
    }

    @Test
    public void testPartitionRequestsFailWhenNoNodeIsAssigned() throws Exception {
        createPartition("by_day", "2026-01-06");
        txnState = new TransactionState();
        for (List<Long> nodes : List.of(List.<Long>of(), List.of(UNKNOWN))) {
            assignedNodes = nodes;
            TStatus status = requestPartition("by_day", "2026-01-06").getStatus();
            Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, status.getStatus_code());
            Assertions.assertTrue(status.getError_msgs().get(0).contains("No alive compute node found for tablet"),
                    status::toString);
            txnState = new TransactionState();

            status = requestImmutablePartition("by_day", "2026-01-06").getStatus();
            Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, status.getStatus_code());
            Assertions.assertTrue(status.getError_msgs().get(0).contains("Check if any backend is down or not"),
                    status::toString);
        }
    }

    private static Database db() {
        return GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
    }

    private static OlapTable table(String name) {
        return (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(DB, name);
    }

    private static TOlapTablePartitionParam partitionParam(String table) {
        TOlapTablePartitionParam partitionParam = new TOlapTablePartitionParam();
        for (PhysicalPartition partition : table(table).getPhysicalPartitions()) {
            TOlapTablePartition tPartition = new TOlapTablePartition();
            tPartition.setId(partition.getId());
            partitionParam.addToPartitions(tPartition);
        }
        return partitionParam;
    }

    private List<TTabletLocation> planLoad(String table) throws StarRocksException {
        return OlapTableSink.createLocation(table(table), partitionParam(table), false, txnState).getTablets();
    }

    private void assertPlanFailsWithNoNodesInWarehouse() {
        ErrorReportException e = Assertions.assertThrows(ErrorReportException.class, () -> planLoad("by_hash"));
        Assertions.assertEquals(ErrorCode.ERR_NO_NODES_IN_WAREHOUSE, e.getErrorCode());
    }

    // What a sink asks when it meets a row of a partition it does not know.
    private TCreatePartitionResult requestPartition(String table, String day) throws TException {
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db().getId());
        request.setTable_id(table(table).getId());
        request.setPartition_values(List.of(List.of(day)));
        return new FrontendServiceImpl(executeEnv).createPartition(request);
    }

    private List<TTabletLocation> createPartition(String table, String day) throws TException {
        TCreatePartitionResult result = requestPartition(table, day);
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatus_code(), () -> result.getStatus().toString());
        assertNodesInfoCovers(result.getTablets(), result.getNodes());
        return result.getTablets();
    }

    // What a sink asks when the first sub-partition is full. The answer has the tablets of the other sub-partitions.
    private TImmutablePartitionResult requestImmutablePartition(String table, String day) throws TException {
        Partition partition = table(table).getPartition("p" + day.replace("-", ""));
        TImmutablePartitionRequest request = new TImmutablePartitionRequest();
        request.setDb_id(db().getId());
        request.setTable_id(table(table).getId());
        request.setPartition_ids(List.of(partition.getDefaultPhysicalPartition().getId()));
        return new FrontendServiceImpl(executeEnv).updateImmutablePartition(request);
    }

    private List<TTabletLocation> updateImmutablePartition(String table, String day) throws TException {
        TImmutablePartitionResult result = requestImmutablePartition(table, day);
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatus_code(), () -> result.getStatus().toString());
        assertNodesInfoCovers(result.getTablets(), result.getNodes());
        return result.getTablets();
    }

    private static void assertWrittenBy(long node, List<TTabletLocation> locations) {
        Assertions.assertFalse(locations.isEmpty());
        locations.forEach(location -> Assertions.assertEquals(List.of(node), location.getNode_ids(), location::toString));
    }

    // Queries read the tablets of a dead node through the same backups.
    private static void assertWrittenByBackups(List<TTabletLocation> locations) {
        Assertions.assertFalse(locations.isEmpty());
        DefaultSharedDataWorkerProvider workers = new DefaultSharedDataWorkerProvider.Factory().captureAvailableWorkers(
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo(), false, 0,
                ComputationFragmentSchedulingPolicy.ALL_NODES, WarehouseManager.DEFAULT_RESOURCE);
        for (TTabletLocation location : locations) {
            Assertions.assertEquals(List.of(workers.selectBackupWorker(OWNER, location.getTablet_id())),
                    location.getNode_ids(), location::toString);
        }
    }

    private static void assertSpreadOverAliveNodes(List<TTabletLocation> locations) {
        Assertions.assertFalse(locations.isEmpty());
        for (TTabletLocation location : locations) {
            Assertions.assertEquals(List.of(SECOND, THIRD), location.getNode_ids().stream().sorted().toList(),
                    location::toString);
        }
    }

    // BE fails the load with "Unknown node_id" when the node of a tablet is not in nodes_info.
    private static void assertNodesInfoCovers(List<TTabletLocation> locations, List<TNodeInfo> nodesInfo) {
        Set<Long> known = nodesInfo.stream().map(TNodeInfo::getId).collect(Collectors.toSet());
        locations.forEach(location -> Assertions.assertTrue(known.containsAll(location.getNode_ids()), location::toString));
    }
}
