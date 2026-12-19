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

package com.starrocks.load.batchwrite;

import com.google.common.collect.ImmutableMap;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.Replica;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.load.loadv2.LoadJob;
import com.starrocks.load.streamload.AbstractStreamLoadTask;
import com.starrocks.load.streamload.StreamLoadHttpHeader;
import com.starrocks.load.streamload.StreamLoadInfo;
import com.starrocks.load.streamload.StreamLoadKvParams;
import com.starrocks.load.streamload.StreamLoadMgr;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.schema.MTable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.ComputeNode;
import com.starrocks.task.LoadEtlTask;
import com.starrocks.thrift.FrontendServiceVersion;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TReportExecStatusParams;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TTabletFailInfo;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.transaction.TxnStateCallbackFactory;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import mockit.Expectations;
import mockit.Mocked;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class MergeCommitJobTest extends BatchWriteTestBase {

    @Mocked
    private CoordinatorBackendAssigner assigner;
    private TestThreadPoolExecutor executor;
    private TxnStateDispatcher txnStateDispatcher;
    private int parallel;

    private MergeCommitJob load;

    @BeforeEach
    public void setup() throws Exception {
        executor = new TestThreadPoolExecutor();
        txnStateDispatcher = new TxnStateDispatcher(executor);
        parallel = 4;
        assertTrue(parallel < allNodes.size(), "Number nodes " + allNodes.size());
        Map<String, String> map = new HashMap<>();
        map.put(StreamLoadHttpHeader.HTTP_FORMAT, "json");
        map.put(StreamLoadHttpHeader.HTTP_ENABLE_BATCH_WRITE, "true");
        map.put(StreamLoadHttpHeader.HTTP_BATCH_WRITE_ASYNC, "false");
        StreamLoadKvParams params = new StreamLoadKvParams(map);
        StreamLoadInfo streamLoadInfo =
                StreamLoadInfo.fromHttpStreamLoadRequest(null, -1, Optional.empty(), params,
                        CRAcquireContext.of(WarehouseManager.DEFAULT_WAREHOUSE_NAME));
        load = new MergeCommitJob(
                1,
                new TableId(DB_NAME_1, TABLE_NAME_1_1),
                WarehouseManager.DEFAULT_WAREHOUSE_NAME,
                streamLoadInfo,
                1000,
                parallel,
                params,
                assigner,
                executor,
                txnStateDispatcher);
    }

    @Test
    public void testRequestBackendsSuccess() {
        List<ComputeNode> nodes = allNodes.subList(0, parallel);
        new Expectations() {
            {
                assigner.getBackends(1);
                result = Optional.of(nodes);
            }
        };
        RequestCoordinatorBackendResult requestResult = load.requestCoordinatorBackends();
        assertTrue(requestResult.isOk());
        assertSame(nodes, requestResult.getValue());
    }

    @Test
    public void testRequestBackendsWithEmptyResult() {
        new Expectations() {
            {
                assigner.getBackends(1);
                result = Optional.of(Collections.emptyList());
            }
        };
        RequestCoordinatorBackendResult requestResult = load.requestCoordinatorBackends();
        assertFalse(requestResult.isOk());
        assertEquals(TStatusCode.SERVICE_UNAVAILABLE, requestResult.getStatus().getStatus_code());
    }

    @Test
    public void testRequestBackendsWithException() {
        new Expectations() {
            {
                assigner.getBackends(1);
                result = new Exception("artificial failure");
            }
        };
        RequestCoordinatorBackendResult requestResult = load.requestCoordinatorBackends();
        assertFalse(requestResult.isOk());
        assertEquals(TStatusCode.INTERNAL_ERROR, requestResult.getStatus().getStatus_code());
    }

    @Test
    public void testRequestLoadFromCoordinatorBackend() throws Exception {
        List<ComputeNode> nodes = allNodes.subList(0, parallel);
        new Expectations() {
            {
                assigner.getBackends(1);
                result = Optional.of(nodes);
            }
        };
        RequestLoadResult result1 = load.requestLoad("root", nodes.get(0).getId(), nodes.get(0).getHost());
        assertTrue(result1.isOk());
        String label = result1.getValue();
        assertNotNull(label);
        assertEquals(1, load.numRunningLoads());
        MergeCommitTask mergeCommitTask = load.getTask(label);
        assertNotNull(mergeCommitTask);
        assertEquals(nodes.stream().map(ComputeNode::getId).collect(Collectors.toSet()),
                mergeCommitTask.getBackendIds());

        StreamLoadMgr streamLoadMgr = GlobalStateMgr.getCurrentState().getStreamLoadMgr();
        AbstractStreamLoadTask streamLoadTask = streamLoadMgr.getTaskByLabel(label);
        assertSame(mergeCommitTask, streamLoadTask);

        List<AbstractStreamLoadTask> tasksByName = streamLoadMgr.getTaskByName(label);
        assertNotNull(tasksByName, "getTaskByName should return non-null list");
        assertEquals(1, tasksByName.size(), "Task list should not be empty");
        assertSame(mergeCommitTask, tasksByName.get(0));

        TxnStateCallbackFactory txnStateCallbackFactory =
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory();
        assertNull(txnStateCallbackFactory.getCallback(mergeCommitTask.getId()));

        RequestLoadResult result2 = load.requestLoad("root", nodes.get(1).getId(), nodes.get(1).getHost());
        assertTrue(result2.isOk());
        assertEquals(label, result2.getValue());

        executor.manualRun(mergeCommitTask);

        assertEquals(TransactionStatus.VISIBLE, getTxnStatus(label));
        assertNull(load.getTask(label));
        assertEquals(0, load.numRunningLoads());
        assertEquals(mergeCommitTask.getBackendIds().size(), txnStateDispatcher.getNumSubmittedTasks());
    }

    @Test
    public void testRequestLoadFromNoneCoordinatorBackend() throws Exception {
        List<ComputeNode> nodes = allNodes.subList(0, parallel);
        new Expectations() {
            {
                assigner.getBackends(1);
                result = Optional.of(nodes);
            }
        };

        // Request from coordinator backend
        RequestLoadResult result1 = load.requestLoad("root", nodes.get(0).getId(), nodes.get(0).getHost());
        assertTrue(result1.isOk());
        String label1 = result1.getValue();
        assertNotNull(label1);
        assertEquals(1, load.numRunningLoads());
        MergeCommitTask mergeCommitTask1 = load.getTask(label1);
        assertNotNull(mergeCommitTask1);
        assertEquals(nodes.stream().map(ComputeNode::getId).collect(Collectors.toSet()),
                mergeCommitTask1.getBackendIds());

        RequestLoadResult result2 = load.requestLoad("root", allNodes.get(parallel).getId(), allNodes.get(parallel).getHost());
        assertTrue(result2.isOk());
        String label2 = result2.getValue();
        assertNotNull(label2);
        assertEquals(2, load.numRunningLoads());
        assertNotEquals(label1, label2);
        MergeCommitTask mergeCommitTask2 = load.getTask(label2);
        assertNotNull(mergeCommitTask2);
        assertNotSame(mergeCommitTask1, mergeCommitTask2);
        Set<Long> expectNodeIds = nodes.stream().map(ComputeNode::getId).collect(Collectors.toSet());
        expectNodeIds.add(allNodes.get(parallel).getId());
        assertEquals(expectNodeIds, mergeCommitTask2.getBackendIds());

        executor.manualRun(mergeCommitTask1);
        assertEquals(TransactionStatus.VISIBLE, getTxnStatus(label1));
        assertEquals(mergeCommitTask1.getBackendIds().size(), txnStateDispatcher.getNumSubmittedTasks());

        executor.manualRun(mergeCommitTask2);
        assertEquals(TransactionStatus.VISIBLE, getTxnStatus(label2));
        assertEquals(mergeCommitTask1.getBackendIds().size() + mergeCommitTask2.getBackendIds().size(),
                txnStateDispatcher.getNumSubmittedTasks());

        assertEquals(0, load.numRunningLoads());
    }

    @Test
    public void testRequestLoadFromUnavailableBackend() {
        List<ComputeNode> nodes = allNodes.subList(0, parallel);
        new Expectations() {
            {
                assigner.getBackends(1);
                result = Optional.of(nodes);
            }
        };

        RequestLoadResult result = load.requestLoad("root", Integer.MAX_VALUE, "127.0.0.1");
        assertFalse(result.isOk());
        assertEquals(TStatusCode.SERVICE_UNAVAILABLE, result.getStatus().getStatus_code());
    }

    @Test
    public void testExecuteLoadFail() {
        List<ComputeNode> nodes = allNodes.subList(0, parallel);
        new Expectations() {
            {
                assigner.getBackends(1);
                result = Optional.of(nodes);
            }
        };

        executor.setThrowException(true);

        Map<String, MergeCommitTask> allTasksBefore = getTasksFromStreamLoadMgr(DB_NAME_1, TABLE_NAME_1_1);
        RequestLoadResult result = load.requestLoad("test_user", nodes.get(0).getId(), nodes.get(0).getHost());
        assertFalse(result.isOk(), "requestLoad should fail");
        assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatus_code(),
                "Status code should be INTERNAL_ERROR");
        assertNotNull(result.getStatus().getError_msgs(), "Error messages should not be null");
        assertFalse(result.getStatus().getError_msgs().isEmpty(), "Error messages should not be empty");
        String errorMsg = result.getStatus().getError_msgs().get(0);
        assertNotNull(errorMsg, "Error message should not be null");
        assertTrue(errorMsg.contains("artificial failure"), "Error message should contain exception info: " + errorMsg);
        assertEquals(0, load.numRunningLoads(), "Task should be removed from mergeCommitTasks");

        Map<String, MergeCommitTask> allTasksAfter = getTasksFromStreamLoadMgr(DB_NAME_1, TABLE_NAME_1_1);
        for (MergeCommitTask task : allTasksBefore.values()) {
            assertSame(task, allTasksAfter.remove(task.getLabel()));
        }
        assertEquals(1, allTasksAfter.size());
        MergeCommitTask failedTask = allTasksAfter.values().iterator().next();
        assertNotNull(failedTask);
        Pair<MergeCommitTask.TaskState, String> taskState = failedTask.getTaskState();
        assertEquals(MergeCommitTask.TaskState.CANCELLED, taskState.first);
        assertTrue(taskState.second.contains("artificial failure"));
    }

    @Test
    public void testDatabaseDoesNotExist() throws Exception {
        List<ComputeNode> nodes = allNodes.subList(0, parallel);
        new Expectations() {
            {
                assigner.getBackends(1);
                result = Optional.of(nodes);
            }
        };

        // Create a MergeCommitJob with a non-existent database name
        Map<String, String> map = new HashMap<>();
        map.put(StreamLoadHttpHeader.HTTP_FORMAT, "json");
        map.put(StreamLoadHttpHeader.HTTP_ENABLE_BATCH_WRITE, "true");
        map.put(StreamLoadHttpHeader.HTTP_BATCH_WRITE_ASYNC, "false");
        StreamLoadKvParams params = new StreamLoadKvParams(map);
        StreamLoadInfo streamLoadInfo =
                StreamLoadInfo.fromHttpStreamLoadRequest(null, -1, Optional.empty(), params,
                        CRAcquireContext.of(WarehouseManager.DEFAULT_WAREHOUSE_NAME));

        MergeCommitJob mergeCommitJob = new MergeCommitJob(
                1,
                new TableId("non_existent_db", TABLE_NAME_1_1),
                WarehouseManager.DEFAULT_WAREHOUSE_NAME,
                streamLoadInfo,
                1000,
                parallel,
                params,
                assigner,
                executor,
                txnStateDispatcher);
        RequestLoadResult result = mergeCommitJob.requestLoad("root", nodes.get(0).getId(), nodes.get(0).getHost());
        assertFalse(result.isOk());
        assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatus_code());
        assertTrue(result.getStatus().getError_msgs().get(0).contains("Database 'non_existent_db' does not exist"));
    }

    @Test
    public void testPlanningFailureIsReportedOnlyToRequestsRetryingTheTask() throws Exception {
        String table = "merge_commit_missing_columns";
        starRocksAssert.useDatabase(DB_NAME_1).withTable(new MTable(table, List.of(
                "product_id INT", "stuck_fr DECIMAL(7,4) NOT NULL", "chain_fr DECIMAL(7,4) NOT NULL")));
        List<ComputeNode> nodes = allNodes.subList(0, parallel);
        new Expectations() {
            {
                assigner.getBackends(1);
                result = Optional.of(nodes);
                times = 2;
            }
        };

        StreamLoadKvParams params = new StreamLoadKvParams(Map.of(
                StreamLoadHttpHeader.HTTP_FORMAT, "csv",
                StreamLoadHttpHeader.HTTP_COLUMNS, "product_id",
                StreamLoadHttpHeader.HTTP_ENABLE_BATCH_WRITE, "true"));
        String warehouse = WarehouseManager.DEFAULT_WAREHOUSE_NAME;
        StreamLoadInfo info = StreamLoadInfo.fromHttpStreamLoadRequest(null, -1, Optional.empty(), params,
                CRAcquireContext.of(warehouse));
        MergeCommitJob job = new MergeCommitJob(1, new TableId(DB_NAME_1, table), warehouse,
                info, 1000, parallel, params, assigner, executor, txnStateDispatcher);
        ComputeNode first = nodes.get(0);
        ComputeNode second = nodes.get(1);
        RequestLoadResult initial = job.requestLoad("root", first.getId(), first.getHost());
        assertTrue(initial.isOk());
        String label = initial.getValue();
        assertEquals(label, job.requestLoad("root", second.getId(), second.getHost()).getValue());
        assertEquals(label, job.requestLoad("root", first.getId(), first.getHost(), label).getValue());

        MergeCommitTask task = job.getTask(label);
        assertNotNull(task);
        task.setStateTransitionObserver((from, to, reason, hasCancelHandler) -> {
            if (to == MergeCommitTask.TaskState.ABORTED) {
                // Retries must see the failure before MergeCommitJob.finish runs.
                assertMissingColumn(job.requestLoad("root", first.getId(), first.getHost(), label));
            }
        });
        task.run();
        assertTrue(task.getTxnId() > 0);
        assertEquals(MergeCommitTask.TaskState.ABORTED, task.getTaskState().first);
        assertEquals(0, job.numRunningLoads());

        // A fresh request for the same job must not inherit the previous task's error.
        RequestLoadResult unrelated = job.requestLoad("root", first.getId(), first.getHost());
        assertTrue(unrelated.isOk());
        assertNotEquals(label, unrelated.getValue());
        assertEquals(1, job.numRunningLoads());

        // Both BEs can read the completed task's result, even after another task has been scheduled.
        assertMissingColumn(job.getPreviousTaskResult(label, first.getId(), true));
        assertMissingColumn(job.requestLoad("root", second.getId(), second.getHost(), label));
        assertMissingColumn(job.requestLoad("root", first.getId(), first.getHost(), label));
        assertNull(job.getPreviousTaskResult(label, allNodes.get(parallel).getId(), true));
        assertEquals(1, job.numRunningLoads());
    }

    @Test
    public void testPartialUpdateMissingPrimaryKeyStopsRetry() throws Exception {
        String table = "merge_commit_partial_update_missing_key";
        starRocksAssert.useDatabase(DB_NAME_1).withTable("""
                CREATE TABLE merge_commit_partial_update_missing_key (id INT NOT NULL, v INT)
                PRIMARY KEY (id) DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
                """);

        assertPlanningFailureStopsRetry(table, "v", true, "key column id not in partial update columns");
    }

    @Test
    public void testMappingWithUndeclaredSourceColumnStopsRetry() throws Exception {
        assertPlanningFailureStopsRetry(TABLE_NAME_1_1, "c0,c1=missing_input", false,
                "Referenced column 'missing_input' in expr '`missing_input`' can't be found in column list, "
                        + "derived column is 'c1'");
    }

    private void assertPlanningFailureStopsRetry(String table, String columns, boolean partialUpdate,
                                                 String expectedError) throws Exception {
        List<ComputeNode> nodes = allNodes.subList(0, parallel);
        new Expectations() {
            {
                assigner.getBackends(1);
                result = Optional.of(nodes);
                times = 1;
            }
        };
        StreamLoadKvParams params = new StreamLoadKvParams(Map.of(
                StreamLoadHttpHeader.HTTP_FORMAT, "csv",
                StreamLoadHttpHeader.HTTP_COLUMNS, columns,
                StreamLoadHttpHeader.HTTP_PARTIAL_UPDATE, Boolean.toString(partialUpdate),
                StreamLoadHttpHeader.HTTP_ENABLE_BATCH_WRITE, "true"));
        String warehouse = WarehouseManager.DEFAULT_WAREHOUSE_NAME;
        StreamLoadInfo info = StreamLoadInfo.fromHttpStreamLoadRequest(null, -1, Optional.empty(), params,
                CRAcquireContext.of(warehouse));
        MergeCommitJob job = new MergeCommitJob(1, new TableId(DB_NAME_1, table), warehouse,
                info, 1000, parallel, params, assigner, executor, txnStateDispatcher);
        ComputeNode backend = nodes.get(0);
        RequestLoadResult initial = job.requestLoad("root", backend.getId(), backend.getHost());
        assertTrue(initial.isOk());
        String label = initial.getValue();
        MergeCommitTask task = job.getTask(label);
        assertNotNull(task);
        task.run();
        assertTrue(task.getTxnId() > 0);
        assertEquals(MergeCommitTask.TaskState.ABORTED, task.getTaskState().first);

        RequestLoadResult retry = job.requestLoad("root", backend.getId(), backend.getHost(), label);
        assertEquals(TStatusCode.INTERNAL_ERROR, retry.getStatus().getStatus_code());
        assertEquals(List.of(expectedError), retry.getStatus().getError_msgs());
        assertNull(retry.getValue());
        assertEquals(0, job.numRunningLoads());
    }

    @Test
    public void testRequestLoadRetriesAfterTransactionQuotaIsReleased() throws Exception {
        List<ComputeNode> nodes = allNodes.subList(0, parallel);
        new Expectations() {
            {
                assigner.getBackends(1);
                result = Optional.of(nodes);
                times = 2;
            }
        };

        ComputeNode backend = nodes.get(0);
        GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        long dbId = DATABASE_1.getId();
        int oldLimit = Config.max_running_txn_num_per_db;
        long competingTxnId = -1;
        String failedLabel;
        try {
            Config.max_running_txn_num_per_db = 1;
            competingTxnId = txnMgr.beginTransaction(dbId, List.of(TABLE_1_1.getId()), "merge_commit_quota_holder",
                    TransactionState.TxnCoordinator.fromThisFE(), TransactionState.LoadJobSourceType.FRONTEND_STREAMING,
                    60);
            RequestLoadResult initial = load.requestLoad("root", backend.getId(), backend.getHost());
            assertTrue(initial.isOk());
            failedLabel = initial.getValue();
            MergeCommitTask failedTask = load.getTask(failedLabel);
            assertNotNull(failedTask);
            failedTask.run();
            assertEquals(MergeCommitTask.TaskState.ABORTED, failedTask.getTaskState().first);
            assertEquals(-1L, failedTask.getTxnId());
        } finally {
            Config.max_running_txn_num_per_db = oldLimit;
            if (competingTxnId > 0) {
                txnMgr.abortTransaction(dbId, competingTxnId, "Release the transaction quota");
            }
        }

        RequestLoadResult diagnostic = load.getPreviousTaskResult(failedLabel, backend.getId(), true);
        assertNotNull(diagnostic);
        assertEquals(TStatusCode.INTERNAL_ERROR, diagnostic.getStatus().getStatus_code());
        assertTrue(diagnostic.getStatus().getError_msgs().get(0).contains("larger than limit 1"));

        RequestLoadResult retry = load.requestLoad("root", backend.getId(), backend.getHost(), failedLabel);
        assertTrue(retry.isOk());
        assertNotEquals(failedLabel, retry.getValue());
        MergeCommitTask retryTask = load.getTask(retry.getValue());
        assertNotNull(retryTask);
        executor.manualRun(retryTask);
        assertEquals(TransactionStatus.VISIBLE, getTxnStatus(retry.getValue()));
    }

    @Test
    public void testRequestLoadRetriesAfterAssignedBackendRecovers() throws Exception {
        ComputeNode peer = allNodes.get(1);
        boolean wasDecommissioned = peer.isDecommissioned();
        assertRetryAfterPlanningFailure(() -> peer.setDecommissioned(true),
                () -> peer.setDecommissioned(wasDecommissioned),
                String.format("Batch write backend [%s] is not available", peer.getId()));
    }

    @Test
    public void testRequestLoadRetriesAfterReplicaQuorumRecovers() throws Exception {
        MaterializedIndex index = TABLE_1_1.getPartitions().iterator().next().getDefaultPhysicalPartition()
                .getLatestMaterializedIndices(MaterializedIndex.IndexExtState.ALL).get(0);
        LocalTablet tablet = (LocalTablet) index.getTablets().get(0);
        Replica replica = tablet.getImmutableReplicas().get(0);
        boolean wasBad = replica.isBad();
        assertRetryAfterPlanningFailure(() -> replica.setBad(true), () -> replica.setBad(wasBad),
                "Check quorum number failed");
    }

    private void assertRetryAfterPlanningFailure(Runnable makeUnavailable, Runnable restoreAvailability,
                                                 String expectedError) throws Exception {
        List<ComputeNode> nodes = allNodes.subList(0, parallel);
        new Expectations() {
            {
                assigner.getBackends(1);
                result = Optional.of(nodes);
                times = 2;
            }
        };

        ComputeNode requester = nodes.get(0);
        RequestLoadResult initial = load.requestLoad("root", requester.getId(), requester.getHost());
        assertTrue(initial.isOk());
        String failedLabel = initial.getValue();
        MergeCommitTask failedTask = load.getTask(failedLabel);
        assertNotNull(failedTask);
        try {
            makeUnavailable.run();
            failedTask.run();
        } finally {
            restoreAvailability.run();
        }

        assertTrue(failedTask.getTxnId() > 0);
        assertEquals(MergeCommitTask.TaskState.ABORTED, failedTask.getTaskState().first);
        RequestLoadResult diagnostic = load.getPreviousTaskResult(failedLabel, requester.getId(), true);
        assertNotNull(diagnostic);
        assertEquals(TStatusCode.INTERNAL_ERROR, diagnostic.getStatus().getStatus_code());
        assertTrue(diagnostic.getStatus().getError_msgs().get(0).contains(expectedError));

        RequestLoadResult retry = load.requestLoad("root", requester.getId(), requester.getHost(), failedLabel);
        assertTrue(retry.isOk());
        assertNotEquals(failedLabel, retry.getValue());
        MergeCommitTask retryTask = load.getTask(retry.getValue());
        assertNotNull(retryTask);
        executor.manualRun(retryTask);
        assertEquals(TransactionStatus.VISIBLE, getTxnStatus(retry.getValue()));
    }

    private static void assertMissingColumn(RequestLoadResult result) {
        assertNotNull(result);
        assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatus_code());
        assertEquals(List.of("Column has no default value. column: stuck_fr"), result.getStatus().getError_msgs());
    }

    @Test
    public void testStreamLoadMgrCleanTask() throws Exception {
        List<ComputeNode> nodes = allNodes.subList(0, parallel);
        new Expectations() {
            {
                assigner.getBackends(1);
                result = Optional.of(nodes);
            }
        };

        // Step 1: Create and complete a MergeCommitTask
        RequestLoadResult result = load.requestLoad("root", nodes.get(0).getId(), nodes.get(0).getHost());
        assertTrue(result.isOk());
        String label = result.getValue();
        assertNotNull(label);
        assertEquals(1, load.numRunningLoads());

        MergeCommitTask mergeCommitTask = load.getTask(label);
        assertNotNull(mergeCommitTask);

        // Execute the task to completion
        executor.manualRun(mergeCommitTask);

        // Verify task is in final state and has endTime set
        assertTrue(mergeCommitTask.isFinalState(), "Task should be in final state after completion");
        assertTrue(mergeCommitTask.endTimeMs() > 0, "Task should have endTime set after completion");
        assertEquals(TransactionStatus.VISIBLE, getTxnStatus(label));

        // Step 2: Verify task exists in StreamLoadMgr
        StreamLoadMgr streamLoadMgr = GlobalStateMgr.getCurrentState().getStreamLoadMgr();
        AbstractStreamLoadTask taskByLabel = streamLoadMgr.getTaskByLabel(label);
        assertNotNull(taskByLabel, "Task should exist in StreamLoadMgr before cleanup");
        assertSame(mergeCommitTask, taskByLabel);

        List<AbstractStreamLoadTask> allTasksBefore = streamLoadMgr.getAllTasks();
        assertTrue(allTasksBefore.contains(mergeCommitTask),
                "Task should be in getAllTasks() before cleanup");

        // Step 3: Call cleanOldStreamLoadTasks with force=true
        streamLoadMgr.cleanOldStreamLoadTasks(true);

        // Step 4: Verify task has been cleaned
        AbstractStreamLoadTask taskByLabelAfter = streamLoadMgr.getTaskByLabel(label);
        assertNull(taskByLabelAfter, "Task should be removed from StreamLoadMgr after cleanup");
    }

    private Map<String, MergeCommitTask> getTasksFromStreamLoadMgr(String db, String table) {
        return GlobalStateMgr.getCurrentState().getStreamLoadMgr().getAllTasks().stream()
                .filter(task -> task.getDBName().equals(db) && task.getTableName().equals(table))
                .map(task -> (MergeCommitTask) task)
                .collect(Collectors.toMap(AbstractStreamLoadTask::getLabel, Function.identity()));
    }

    private class TestThreadPoolExecutor implements Executor {

        private final Set<Runnable> pendingRunnable;
        private boolean throwException;

        public TestThreadPoolExecutor() {
            this.pendingRunnable = new HashSet<>();
            this.throwException = false;
        }

        public boolean isThrowException() {
            return throwException;
        }

        public void setThrowException(boolean throwException) {
            this.throwException = throwException;
        }

        @Override
        public void execute(@NotNull Runnable command) {
            if (throwException) {
                throw new RejectedExecutionException("artificial failure");
            }

            pendingRunnable.add(command);
        }

        public void manualRun(Runnable runnable) throws Exception {
            boolean exist = pendingRunnable.remove(runnable);
            if (!exist) {
                return;
            }

            if (!(runnable instanceof MergeCommitTask mergeCommitTask)) {
                runnable.run();
                return;
            }

            Thread thread = new Thread(mergeCommitTask);
            thread.start();
            
            long endTime = System.currentTimeMillis() + 120000;
            do {
                if (System.currentTimeMillis() > endTime) {
                    throw new Exception("Load executor execute plan timeout");
                }
                Thread.sleep(10);
            } while (!mergeCommitTask.isPlanDeployed());

            DefaultCoordinator coordinator =
                    (DefaultCoordinator) QeProcessorImpl.INSTANCE.getCoordinator(mergeCommitTask.getLoadId());
            assertNotNull(coordinator, "Coordinator should be registered");
            coordinator.getExecutionDAG().getExecutions().forEach(execution -> {
                int indexInJob = execution.getIndexInJob();
                TReportExecStatusParams request = new TReportExecStatusParams(FrontendServiceVersion.V1);
                request.setQuery_id(mergeCommitTask.getLoadId());
                request.setBackend_num(indexInJob)
                        .setDone(true)
                        .setStatus(new TStatus(TStatusCode.OK))
                        .setFragment_instance_id(execution.getInstanceId());
                request.setCommitInfos(buildCommitInfos());
                TTabletFailInfo failInfo = new TTabletFailInfo();
                request.setFailInfos(Collections.singletonList(failInfo));
                Map<String, String> currLoadCounters = ImmutableMap.of(
                        LoadEtlTask.DPP_NORMAL_ALL, String.valueOf(10),
                        LoadEtlTask.DPP_ABNORMAL_ALL, String.valueOf(0),
                        LoadJob.UNSELECTED_ROWS, String.valueOf(0),
                        LoadJob.LOADED_BYTES, String.valueOf(40)
                );
                request.setLoad_counters(currLoadCounters);
                TNetworkAddress beAddr = execution.getAddress();
                QeProcessorImpl.INSTANCE.reportExecStatus(request, beAddr);
            });
            thread.join();
        }
    }
}
