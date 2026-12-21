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

package com.starrocks.replication;

import com.google.gson.Gson;
import com.staros.proto.FilePathInfo;
import com.staros.proto.FileStoreType;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.common.DdlException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.io.DeepCopy;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.leader.LeaderImpl;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.SharedDataStorageVolumeMgr;
import com.starrocks.sql.analyzer.AnalyzeTestUtil;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.storagevolume.StorageVolume;
import com.starrocks.system.ComputeNode;
import com.starrocks.task.AgentBatchTask;
import com.starrocks.task.AgentTask;
import com.starrocks.task.AgentTaskExecutor;
import com.starrocks.task.AgentTaskQueue;
import com.starrocks.task.ReplicateSnapshotTask;
import com.starrocks.thrift.TBackend;
import com.starrocks.thrift.TFinishTaskRequest;
import com.starrocks.thrift.TReplicateSnapshotRequest;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.transaction.TransactionState;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class LakeReplicationJobTest {
    protected static StarRocksAssert starRocksAssert;

    protected static Database db;
    protected static OlapTable table;
    protected static OlapTable srcTable;
    protected static Partition partition;
    protected static Partition srcPartition;
    protected ReplicationJob job;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        AnalyzeTestUtil.init();
        starRocksAssert = new StarRocksAssert(AnalyzeTestUtil.getConnectContext());
        starRocksAssert.withDatabase("test").useDatabase("test");

        db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");

        String sql = "create table lake_single_partition_duplicate_key (key1 int, key2 varchar(10))\n" +
                "distributed by hash(key1) buckets 1\n" +
                "properties('replication_num' = '1'); ";
        CreateTableStmt createTableStmt = (CreateTableStmt) UtFrameUtils.parseStmtWithNewParser(sql,
                AnalyzeTestUtil.getConnectContext());
        StarRocksAssert.utCreateTableWithRetry(createTableStmt);
        table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "lake_single_partition_duplicate_key");
        srcTable = DeepCopy.copyWithGson(table, OlapTable.class);

        partition = table.getPartitions().iterator().next();
        srcPartition = srcTable.getPartitions().iterator().next();

        new MockUp<AgentTaskExecutor>() {
            @Mock
            public void submit(AgentBatchTask task) {

            }
        };
    }

    @BeforeEach
    public void setUp() throws Exception {
        partition.getDefaultPhysicalPartition().updateVersionForRestore(10);
        srcPartition.getDefaultPhysicalPartition().updateVersionForRestore(100);
        partition.getDefaultPhysicalPartition().setDataVersion(8);
        partition.getDefaultPhysicalPartition().setNextDataVersion(9);
        srcPartition.getDefaultPhysicalPartition().setDataVersion(98);
        srcPartition.getDefaultPhysicalPartition().setNextDataVersion(99);

        long virtualTabletId = 1000;
        long srcDatabaseId = 100;
        long srcTableId = 100;
        job = new LakeReplicationJob(null, virtualTabletId, srcDatabaseId, srcTableId, db.getId(), table, srcTable,
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo());
    }

    @AfterEach
    public void tearDown() throws InterruptedException {
        // A committed replication transaction is published asynchronously by PublishVersionDaemon, which sets
        // the data version of the shared partition. Wait for the publish to finish, otherwise it may overwrite
        // the versions set by the next test's setUp() and fail the "publish version not finished" check.
        // Wait on the visible latch instead of polling the status: the status becomes VISIBLE before
        // updateCatalogAfterVisible() updates the partition, while notifyVisible() is called after it.
        if (job == null || job.getState() != ReplicationJobState.COMMITTED) {
            return;
        }
        TransactionState txnState = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getTransactionState(db.getId(), job.getTransactionId());
        Assertions.assertNotNull(txnState, "Committed replication transaction " + job.getTransactionId()
                + " not found");
        Assertions.assertTrue(txnState.waitTransactionVisible(60, TimeUnit.SECONDS),
                "Replication transaction " + job.getTransactionId() + " is not visible in time");
    }

    private ReplicateSnapshotTask copyLakeTaskWithTabletId(ReplicateSnapshotTask task, long tabletId) {
        TReplicateSnapshotRequest request = task.toThrift();
        String srcPartitionFullPath = request.isSetSrc_partition_full_path()
                ? request.getSrc_partition_full_path() : null;
        return new ReplicateSnapshotTask(task.getBackendId(), task.getDbId(), task.getTableId(), task.getPartitionId(),
                task.getIndexId(), tabletId, request.getTablet_type(), request.getTransaction_id(),
                request.getSchema_hash(), request.getVisible_version(), request.getData_version(),
                request.getSrc_tablet_id(), request.getSrc_tablet_type(), request.getSrc_schema_hash(),
                request.getSrc_visible_version(), request.getEncryption_meta(), request.getVirtual_tablet_id(),
                request.getSrc_db_id(), request.getSrc_table_id(), request.getSrc_partition_id(), srcPartitionFullPath);
    }

    private TFinishTaskRequest buildFinishTaskRequest(TStatusCode statusCode, String errorMessage) {
        TStatus status = new TStatus(statusCode);
        if (errorMessage != null) {
            status.addToError_msgs(errorMessage);
        }
        TFinishTaskRequest request = new TFinishTaskRequest();
        request.setTask_status(status);
        return request;
    }

    @Test
    public void testNormal() throws Exception {
        Assertions.assertFalse(ReplicationJobState.INITIALIZING.equals(job));
        Assertions.assertEquals(ReplicationJobState.INITIALIZING, job.getState());
        Assertions.assertEquals(ReplicationJobState.INITIALIZING.name(), job.getState().name());
        Assertions.assertEquals(ReplicationJobState.INITIALIZING.toString(), job.getState().toString());
        Assertions.assertEquals(ReplicationJobState.INITIALIZING.hashCode(), job.getState().hashCode());

        Map<AgentTask, AgentTask> runningTasks = Deencapsulation.getField(job, "runningTasks");

        job.run();
        Assertions.assertEquals(ReplicationJobState.REPLICATING, job.getState());

        for (AgentTask task : runningTasks.values()) {
            TFinishTaskRequest request = new TFinishTaskRequest();
            request.setTask_status(new TStatus(TStatusCode.OK));
            job.finishReplicateSnapshotTask((ReplicateSnapshotTask) task, request);

            Deencapsulation.invoke(new LeaderImpl(), "finishReplicateSnapshotTask",
                    (ReplicateSnapshotTask) task, request);
            ((ReplicateSnapshotTask) task).toThrift();
            task.toString();
        }

        job.run();
        Assertions.assertEquals(ReplicationJobState.COMMITTED, job.getState());

        Assertions.assertEquals(partition.getDefaultPhysicalPartition().getCommittedVersion(),
                srcPartition.getDefaultPhysicalPartition().getVisibleVersion());
    }

    @Test
    public void testCommittedCancel() {
        Assertions.assertEquals(ReplicationJobState.INITIALIZING, job.getState());

        job.run();
        Assertions.assertEquals(ReplicationJobState.REPLICATING, job.getState());

        job.run();
        Assertions.assertEquals(ReplicationJobState.REPLICATING, job.getState());

        Map<AgentTask, AgentTask> runningTasks = Deencapsulation.getField(job, "runningTasks");
        for (AgentTask task : runningTasks.values()) {
            TFinishTaskRequest request = new TFinishTaskRequest();
            request.setTask_status(new TStatus(TStatusCode.OK));
            job.finishReplicateSnapshotTask((ReplicateSnapshotTask) task, request);
        }

        job.run();
        Assertions.assertEquals(ReplicationJobState.COMMITTED, job.getState());

        job.cancel();
        Assertions.assertEquals(ReplicationJobState.COMMITTED, job.getState());
    }

    @Test
    public void testReplicatingCancel() {
        Assertions.assertEquals(ReplicationJobState.INITIALIZING, job.getState());

        job.run();
        Assertions.assertEquals(ReplicationJobState.REPLICATING, job.getState());

        job.cancel();
        Assertions.assertEquals(ReplicationJobState.ABORTED, job.getState());

        job.run();
        Assertions.assertEquals(ReplicationJobState.ABORTED, job.getState());
    }

    @Test
    public void testReplicatingFailed() throws Exception {
        Assertions.assertEquals(ReplicationJobState.INITIALIZING, job.getState());

        job.run();

        Map<AgentTask, AgentTask> runningTasks = Deencapsulation.getField(job, "runningTasks");
        Assertions.assertEquals(ReplicationJobState.REPLICATING, job.getState());

        ReplicateSnapshotTask firstTask = (ReplicateSnapshotTask) runningTasks.values().iterator().next();
        ReplicateSnapshotTask secondTask = copyLakeTaskWithTabletId(firstTask, firstTask.getTabletId() + 1);
        runningTasks.put(secondTask, secondTask);
        Deencapsulation.setField(job, "taskNum", runningTasks.size());

        String firstFailure = "first replication failure";
        job.finishReplicateSnapshotTask(firstTask,
                buildFinishTaskRequest(TStatusCode.INTERNAL_ERROR, firstFailure));
        job.finishReplicateSnapshotTask(secondTask,
                buildFinishTaskRequest(TStatusCode.INTERNAL_ERROR, "second replication failure"));

        job.run();
        Assertions.assertEquals(ReplicationJobState.ABORTED, job.getState());
        Assertions.assertEquals(firstFailure, job.getErrorMessage());
    }

    @Test
    public void testLastFailureDuringCompletionCheck() throws Exception {
        // Deliver the final callback inside the completion check to reproduce the interleaving
        // deterministically, without timing sleeps or background threads.
        job.run();
        Assertions.assertEquals(ReplicationJobState.REPLICATING, job.getState());
        Assertions.assertEquals(1, job.getRunningTaskNum());
        Map<AgentTask, AgentTask> runningTasks = Deencapsulation.getField(job, "runningTasks");
        ReplicateSnapshotTask task = (ReplicateSnapshotTask) runningTasks.values().iterator().next();
        new MockUp<ReplicationJob>() {
            @Mock
            protected boolean isAllTaskFinished() {
                job.finishReplicateSnapshotTask(task, buildFinishTaskRequest(TStatusCode.INTERNAL_ERROR, null));
                return job.getFinishedTaskNum() == job.getTotalTaskNum();
            }
        };
        job.run();
        Assertions.assertEquals(ReplicationJobState.ABORTED, job.getState());
        Assertions.assertEquals("Replicate snapshot task failed with status code: INTERNAL_ERROR", job.getErrorMessage());
    }

    @Test
    public void testMixedTaskResultsAbortBeforeAllTasksFinish() throws Exception {
        job.run();
        Assertions.assertEquals(ReplicationJobState.REPLICATING, job.getState());

        Map<AgentTask, AgentTask> runningTasks = Deencapsulation.getField(job, "runningTasks");
        ReplicateSnapshotTask successTask = (ReplicateSnapshotTask) runningTasks.values().iterator().next();
        ReplicateSnapshotTask failedTask = copyLakeTaskWithTabletId(successTask, successTask.getTabletId() + 1);
        ReplicateSnapshotTask unfinishedTask = copyLakeTaskWithTabletId(successTask, successTask.getTabletId() + 2);
        runningTasks.put(failedTask, failedTask);
        runningTasks.put(unfinishedTask, unfinishedTask);
        Deencapsulation.setField(job, "taskNum", runningTasks.size());

        job.finishReplicateSnapshotTask(successTask, buildFinishTaskRequest(TStatusCode.OK, null));
        String failure = "LAKE_REPLICATION_SOURCE_HAS_HISTORICAL_ROWSET_SCHEMA: tablet test failure";
        job.finishReplicateSnapshotTask(failedTask,
                buildFinishTaskRequest(TStatusCode.NOT_IMPLEMENTED_ERROR, failure));

        Assertions.assertEquals(1, job.getRunningTaskNum());
        Assertions.assertEquals(2, job.getFinishedTaskNum());

        job.run();

        Assertions.assertEquals(ReplicationJobState.ABORTED, job.getState());
        Assertions.assertEquals(failure, job.getErrorMessage());
        Assertions.assertEquals(0, job.getRunningTaskNum());
        Assertions.assertEquals(10, partition.getDefaultPhysicalPartition().getVisibleVersion());
        Assertions.assertEquals(8, partition.getDefaultPhysicalPartition().getDataVersion());
    }

    @Test
    public void testLateReportCannotFinishRetryOnSameTablet() throws Exception {
        job.run();
        ReplicateSnapshotTask oldTask = (ReplicateSnapshotTask) job.runningTasks.values().iterator().next();
        ReplicateSnapshotTask failed = copyLakeTaskWithTabletId(oldTask, oldTask.getTabletId() + 1);
        job.runningTasks.put(failed, failed);
        job.taskNum = job.runningTasks.size();
        job.finishReplicateSnapshotTask(failed, buildFinishTaskRequest(TStatusCode.INTERNAL_ERROR, "failed"));
        job.run();
        Assertions.assertEquals(ReplicationJobState.ABORTED, job.getState());

        job = new LakeReplicationJob(null, 1000, 100, 100, db.getId(), table, srcTable,
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo());
        job.run();
        ReplicateSnapshotTask retry = (ReplicateSnapshotTask) job.runningTasks.values().iterator().next();
        Assertions.assertEquals(oldTask.getTabletId(), retry.getTabletId());
        Assertions.assertEquals(oldTask.getBackendId(), retry.getBackendId());
        Assertions.assertNotEquals(oldTask.getSignature(), retry.getSignature());
        Assertions.assertEquals(retry.getSignature(), AgentBatchTask.toAgentTaskRequest(retry).getSignature());

        ComputeNode node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                .getBackendOrComputeNode(oldTask.getBackendId());
        for (TStatusCode code : Arrays.asList(TStatusCode.OK, TStatusCode.INTERNAL_ERROR)) {
            TFinishTaskRequest late = buildFinishTaskRequest(code, "stale");
            late.setBackend(new TBackend(node.getHost(), node.getBePort(), node.getHttpPort()));
            late.setTask_type(oldTask.getTaskType());
            late.setSignature(oldTask.getSignature());
            Assertions.assertEquals(TStatusCode.CANCELLED,
                    new LeaderImpl().finishTask(late).getStatus().getStatus_code());
            Assertions.assertSame(retry, AgentTaskQueue.getTask(
                    retry.getBackendId(), retry.getTaskType(), retry.getSignature()));
        }
        job.cancel();
    }

    @Test
    public void testEmptyErrorsAndDuplicateReport() {
        job.run();
        ReplicateSnapshotTask task = (ReplicateSnapshotTask) job.runningTasks.values().iterator().next();
        TFinishTaskRequest failure = buildFinishTaskRequest(TStatusCode.INTERNAL_ERROR, null);
        failure.getTask_status().setError_msgs(Collections.emptyList());
        job.finishReplicateSnapshotTask(task, failure);
        job.finishReplicateSnapshotTask(task, buildFinishTaskRequest(TStatusCode.OK, null));
        job.run();
        Assertions.assertEquals(ReplicationJobState.ABORTED, job.getState());
        Assertions.assertEquals("Replicate snapshot task failed with status code: INTERNAL_ERROR", job.getErrorMessage());
    }

    @Test
    public void testFailureDoesNotSurviveLeaderSessionReset() {
        job.run();
        ReplicateSnapshotTask oldTask = (ReplicateSnapshotTask) job.runningTasks.values().iterator().next();
        job.finishReplicateSnapshotTask(oldTask, buildFinishTaskRequest(TStatusCode.INTERNAL_ERROR, "old failure"));
        job.resetLeaderSessionTaskState();
        job.finishReplicateSnapshotTask(oldTask, buildFinishTaskRequest(TStatusCode.INTERNAL_ERROR, "late failure"));
        job.run();
        Assertions.assertEquals(ReplicationJobState.REPLICATING, job.getState());
        ReplicateSnapshotTask retry = (ReplicateSnapshotTask) job.runningTasks.values().iterator().next();
        Assertions.assertEquals(oldTask.getSignature(), retry.getSignature());
        job.finishReplicateSnapshotTask(retry, buildFinishTaskRequest(TStatusCode.OK, null));
        job.run();
        Assertions.assertEquals(ReplicationJobState.COMMITTED, job.getState());
    }

    @Test
    public void testPartitionFullPathWithoutFilePathInfo() throws Exception {
        // Test with no FilePathInfo (fallback - no full path)
        long virtualTabletId = 1000;
        long srcDatabaseId = 100;
        long srcTableId = 100;
        LakeReplicationJob jobWithoutPathInfo = new LakeReplicationJob(null, virtualTabletId, srcDatabaseId, srcTableId,
                db.getId(), table, srcTable,
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo());

        Assertions.assertEquals(ReplicationJobState.INITIALIZING, jobWithoutPathInfo.getState());

        jobWithoutPathInfo.run();
        Assertions.assertEquals(ReplicationJobState.REPLICATING, jobWithoutPathInfo.getState());

        // Verify that tasks are created without full path (BE will use RemoteStarletLocationProvider)
        Map<AgentTask, AgentTask> runningTasks = Deencapsulation.getField(jobWithoutPathInfo, "runningTasks");
        for (AgentTask task : runningTasks.values()) {
            ReplicateSnapshotTask snapshotTask = (ReplicateSnapshotTask) task;
            TReplicateSnapshotRequest thriftRequest = snapshotTask.toThrift();
            
            // Full path should NOT be set when partitioned prefix is not enabled
            Assertions.assertFalse(thriftRequest.isSetSrc_partition_full_path());
            
            // Verify toString includes full path info
            String taskStr = snapshotTask.toString();
            Assertions.assertTrue(taskStr.contains("src partition full path:"));
        }
    }

    @Test
    public void testPartitionFullPathWithPartitionedPrefixEnabled() throws Exception {
        // Test with FilePathInfo that has partitioned prefix enabled
        long virtualTabletId = 1000;
        long srcDatabaseId = 111;
        long srcTableId = 222;
        
        // Create a FilePathInfo with partitioned prefix enabled
        FilePathInfo.Builder pathInfoBuilder = FilePathInfo.newBuilder();
        pathInfoBuilder.getFsInfoBuilder().getS3FsInfoBuilder()
                .setBucket("test-bucket")
                .setPartitionedPrefixEnabled(true)
                .setNumPartitionedPrefix(1024);
        pathInfoBuilder.getFsInfoBuilder()
                .setFsName("test-sv")
                .setFsKey("test-fskey")
                .setFsType(FileStoreType.S3);
        pathInfoBuilder.setFullPath("s3://test-bucket/service_id/db111/table222");
        
        LakeReplicationJob jobWithPathInfo = new LakeReplicationJob(null, virtualTabletId, srcDatabaseId, srcTableId,
                db.getId(), table, srcTable,
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo(),
                pathInfoBuilder.build());

        Assertions.assertEquals(ReplicationJobState.INITIALIZING, jobWithPathInfo.getState());

        jobWithPathInfo.run();
        Assertions.assertEquals(ReplicationJobState.REPLICATING, jobWithPathInfo.getState());

        // Verify that tasks are created with full path
        Map<AgentTask, AgentTask> runningTasks = Deencapsulation.getField(jobWithPathInfo, "runningTasks");
        for (AgentTask task : runningTasks.values()) {
            ReplicateSnapshotTask snapshotTask = (ReplicateSnapshotTask) task;
            TReplicateSnapshotRequest thriftRequest = snapshotTask.toThrift();
            
            // Full path should be set when partitioned prefix is enabled
            Assertions.assertTrue(thriftRequest.isSetSrc_partition_full_path());
            String fullPath = thriftRequest.getSrc_partition_full_path();
            // Full path should start with s3:// and contain partitioned prefix
            Assertions.assertNotNull(fullPath);
            Assertions.assertTrue(fullPath.startsWith("s3://"));
        }
    }

    @Test
    public void testPartitionFullPathWithPartitionedPrefixDisabled() throws Exception {
        // Test with FilePathInfo that has partitioned prefix disabled (S3)
        // Full path should still be provided for S3, just without the prefix calculation
        long virtualTabletId = 1000;
        long srcDatabaseId = 111;
        long srcTableId = 222;
        
        // Create a FilePathInfo with partitioned prefix DISABLED
        FilePathInfo.Builder pathInfoBuilder = FilePathInfo.newBuilder();
        pathInfoBuilder.getFsInfoBuilder().getS3FsInfoBuilder()
                .setBucket("test-bucket")
                .setPartitionedPrefixEnabled(false);
        pathInfoBuilder.getFsInfoBuilder()
                .setFsName("test-sv")
                .setFsKey("test-fskey")
                .setFsType(FileStoreType.S3);
        pathInfoBuilder.setFullPath("s3://test-bucket/service_id/db111/table222");
        
        LakeReplicationJob jobWithPathInfo = new LakeReplicationJob(null, virtualTabletId, srcDatabaseId, srcTableId,
                db.getId(), table, srcTable,
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo(),
                pathInfoBuilder.build());

        Assertions.assertEquals(ReplicationJobState.INITIALIZING, jobWithPathInfo.getState());

        jobWithPathInfo.run();
        Assertions.assertEquals(ReplicationJobState.REPLICATING, jobWithPathInfo.getState());

        // Verify that tasks are created WITH full path (S3 always provides full path)
        // The full path is simple concatenation without partitioned prefix calculation
        Map<AgentTask, AgentTask> runningTasks = Deencapsulation.getField(jobWithPathInfo, "runningTasks");
        for (AgentTask task : runningTasks.values()) {
            ReplicateSnapshotTask snapshotTask = (ReplicateSnapshotTask) task;
            TReplicateSnapshotRequest thriftRequest = snapshotTask.toThrift();
            
            // Full path should be set for S3 storage type (even with partitioned prefix disabled)
            Assertions.assertTrue(thriftRequest.isSetSrc_partition_full_path());
            String fullPath = thriftRequest.getSrc_partition_full_path();
            // Path should be simple concatenation: tableFullPath + "/" + partitionId
            Assertions.assertTrue(fullPath.startsWith("s3://test-bucket/service_id/db111/table222/"));
        }
    }

    @Test
    public void testSerializationWithFilePathInfo() throws Exception {
        // Test serialization and deserialization of LakeReplicationJob with FilePathInfo
        // This is critical for crash recovery scenario
        long virtualTabletId = 1000;
        long srcDatabaseId = 111;
        long srcTableId = 222;
        
        // Create a FilePathInfo with partitioned prefix enabled
        FilePathInfo.Builder pathInfoBuilder = FilePathInfo.newBuilder();
        pathInfoBuilder.getFsInfoBuilder().getS3FsInfoBuilder()
                .setBucket("test-bucket")
                .setPartitionedPrefixEnabled(true)
                .setNumPartitionedPrefix(1024);
        pathInfoBuilder.getFsInfoBuilder()
                .setFsName("test-sv")
                .setFsKey("test-fskey")
                .setFsType(FileStoreType.S3);
        pathInfoBuilder.setFullPath("s3://test-bucket/service_id/db111/table222");
        
        LakeReplicationJob originalJob = new LakeReplicationJob(null, virtualTabletId, srcDatabaseId, srcTableId,
                db.getId(), table, srcTable,
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo(),
                pathInfoBuilder.build());
        
        // Serialize the job
        Gson gson = GsonUtils.GSON;
        String json = gson.toJson(originalJob);
        
        // Deserialize the job (simulates crash recovery)
        LakeReplicationJob restoredJob = gson.fromJson(json, LakeReplicationJob.class);
        
        // Verify srcTableFilePathInfo is properly restored
        FilePathInfo restoredFilePathInfo = Deencapsulation.getField(restoredJob, "srcTableFilePathInfo");
        Assertions.assertNotNull(restoredFilePathInfo, 
                "srcTableFilePathInfo should be properly deserialized for crash recovery");
        Assertions.assertTrue(restoredFilePathInfo.hasFsInfo());
        Assertions.assertTrue(restoredFilePathInfo.getFsInfo().hasS3FsInfo());
        Assertions.assertTrue(restoredFilePathInfo.getFsInfo().getS3FsInfo().getPartitionedPrefixEnabled());
        Assertions.assertEquals("s3://test-bucket/service_id/db111/table222", restoredFilePathInfo.getFullPath());
    }

    @Test
    public void testSerializationWithNullFilePathInfo() throws Exception {
        // Test serialization with null FilePathInfo (original scenario without partitioned prefix)
        long virtualTabletId = 1000;
        long srcDatabaseId = 100;
        long srcTableId = 100;
        LakeReplicationJob originalJob = new LakeReplicationJob(null, virtualTabletId, srcDatabaseId, srcTableId,
                db.getId(), table, srcTable,
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo());
        
        // Serialize the job
        Gson gson = GsonUtils.GSON;
        String json = gson.toJson(originalJob);
        
        // Deserialize the job
        LakeReplicationJob restoredJob = gson.fromJson(json, LakeReplicationJob.class);
        
        // Verify srcTableFilePathInfo is null (as expected for jobs without partitioned prefix)
        FilePathInfo restoredFilePathInfo = Deencapsulation.getField(restoredJob, "srcTableFilePathInfo");
        Assertions.assertNull(restoredFilePathInfo, 
                "srcTableFilePathInfo should be null when not set");
    }

    @Test
    public void testCrashRecoveryWithS3PartitionedPrefix() throws Exception {
        // Simulate a crash recovery scenario where job needs to re-send tasks
        // Create a FilePathInfo with partitioned prefix enabled
        FilePathInfo.Builder pathInfoBuilder = FilePathInfo.newBuilder();
        pathInfoBuilder.getFsInfoBuilder().getS3FsInfoBuilder()
                .setBucket("test-bucket")
                .setPartitionedPrefixEnabled(true)
                .setNumPartitionedPrefix(1024);
        pathInfoBuilder.getFsInfoBuilder()
                .setFsName("test-sv")
                .setFsKey("test-fskey")
                .setFsType(FileStoreType.S3);
        pathInfoBuilder.setFullPath("s3://test-bucket/service_id/db111/table222");

        // Set the FilePathInfo on the existing job (already created and version-checked in setUp)
        Deencapsulation.setField(job, "srcTableFilePathInfo", pathInfoBuilder.build());

        // Run the job to start replication
        job.run();
        Assertions.assertEquals(ReplicationJobState.REPLICATING, job.getState());

        // Serialize the job (simulates checkpoint/image save before crash)
        Gson gson = GsonUtils.GSON;
        String json = gson.toJson(job);

        // Deserialize the job (simulates loading from checkpoint after restart)
        LakeReplicationJob restoredJob = gson.fromJson(json, LakeReplicationJob.class);

        // After deserialization, run the job again (crash recovery path)
        // The job should be able to re-send tasks with correct S3 paths
        restoredJob.run();

        // Verify the job is still in REPLICATING state (tasks re-sent)
        Assertions.assertEquals(ReplicationJobState.REPLICATING, restoredJob.getState());

        // Verify tasks have correct S3 paths
        Map<AgentTask, AgentTask> runningTasks = Deencapsulation.getField(restoredJob, "runningTasks");
        Assertions.assertFalse(runningTasks.isEmpty(), "Tasks should be re-sent after crash recovery");

        for (AgentTask task : runningTasks.values()) {
            ReplicateSnapshotTask snapshotTask = (ReplicateSnapshotTask) task;
            TReplicateSnapshotRequest thriftRequest = snapshotTask.toThrift();

            // Full path should be set after crash recovery
            Assertions.assertTrue(thriftRequest.isSetSrc_partition_full_path(),
                    "S3 full path should be set after crash recovery with partitioned prefix");
            String fullPath = thriftRequest.getSrc_partition_full_path();
            Assertions.assertTrue(fullPath.startsWith("s3://"),
                    "S3 full path should start with s3:// after crash recovery");
        }
    }

    @Test
    public void testBuildSrcTableFilePathInfoMethod() throws Exception {
        // Reuse the job from setUp() to avoid partition version race condition
        LakeReplicationJob testJob = (LakeReplicationJob) job;

        // Create a real StorageVolume for mocking the success path
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put("aws.s3.region", "us-west-2");
        storageParams.put("aws.s3.endpoint", "https://s3.us-west-2.amazonaws.com");
        storageParams.put("aws.s3.use_aws_sdk_default_behavior", "true");
        StorageVolume mockSv = new StorageVolume("test-sv-id", "test_volume", "s3",
                Arrays.asList("s3://test-bucket"), storageParams, true, "");

        FilePathInfo mockFilePathInfo = FilePathInfo.newBuilder()
                .setFullPath("s3://test-bucket/test-path")
                .build();

        // Mock StorageVolumeMgr: return mockSv for "test_volume", null for others
        new MockUp<SharedDataStorageVolumeMgr>() {
            @Mock
            public StorageVolume getStorageVolumeByName(String svName) {
                if ("test_volume".equals(svName)) {
                    return mockSv;
                }
                return null;
            }
        };

        // Test 1: Storage volume not found
        Assertions.assertThrows(MetaNotFoundException.class, () ->
                testJob.buildSrcTableFilePathInfo("non_existent_volume", "test_service_id"));

        // Test 2: Success path
        new MockUp<StarOSAgent>() {
            @Mock
            public FilePathInfo allocateFilePathFromOtherService(String storageVolumeId, long dbId,
                                                                 long tableId, String otherServiceId) {
                return mockFilePathInfo;
            }
        };

        testJob.buildSrcTableFilePathInfo("test_volume", "test_service_id");
        FilePathInfo resultPathInfo = Deencapsulation.getField(testJob, "srcTableFilePathInfo");
        Assertions.assertNotNull(resultPathInfo);
        Assertions.assertEquals("s3://test-bucket/test-path", resultPathInfo.getFullPath());

        // Test 3: DdlException path
        new MockUp<StarOSAgent>() {
            @Mock
            public FilePathInfo allocateFilePathFromOtherService(String storageVolumeId, long dbId,
                                                                 long tableId,
                                                                 String otherServiceId) throws DdlException {
                throw new DdlException("mock DdlException");
            }
        };

        MetaNotFoundException ex = Assertions.assertThrows(MetaNotFoundException.class, () ->
                testJob.buildSrcTableFilePathInfo("test_volume", "test_service_id"));
        Assertions.assertTrue(ex.getMessage().contains("Failed to allocate file path for source table"));
    }

    @Test
    public void testPartitionFullPathWithNonS3StorageType() throws Exception {
        // Test with FilePathInfo that has non-S3 storage type (HDFS)
        // This should trigger the non-S3 branch where getPartitionFullPath returns null
        // Reuse the job from setUp() to avoid partition version race condition

        // Create a FilePathInfo with HDFS type (has fsInfo but no s3FsInfo)
        FilePathInfo.Builder pathInfoBuilder = FilePathInfo.newBuilder();
        pathInfoBuilder.getFsInfoBuilder()
                .setFsName("test-hdfs-sv")
                .setFsKey("test-hdfs-fskey")
                .setFsType(FileStoreType.HDFS);
        pathInfoBuilder.setFullPath("hdfs://namenode/path/to/data");

        // Set the HDFS FilePathInfo on the existing job
        Deencapsulation.setField(job, "srcTableFilePathInfo", pathInfoBuilder.build());

        Assertions.assertEquals(ReplicationJobState.INITIALIZING, job.getState());

        job.run();
        Assertions.assertEquals(ReplicationJobState.REPLICATING, job.getState());

        // Verify that tasks are created WITHOUT full path (non-S3 type)
        // BE will use RemoteStarletLocationProvider to construct the path
        Map<AgentTask, AgentTask> runningTasks = Deencapsulation.getField(job, "runningTasks");
        for (AgentTask task : runningTasks.values()) {
            ReplicateSnapshotTask snapshotTask = (ReplicateSnapshotTask) task;
            TReplicateSnapshotRequest thriftRequest = snapshotTask.toThrift();

            // Full path should NOT be set for non-S3 storage type
            Assertions.assertFalse(thriftRequest.isSetSrc_partition_full_path(),
                    "Non-S3 storage type (HDFS) should not set src_partition_full_path");
        }
    }
}
