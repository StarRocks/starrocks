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

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.staros.proto.ShardGroupInfo;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.SchemaInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.NoAliveBackendException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.proc.RollupProcDir;
import com.starrocks.common.util.LeaderDaemon;
import com.starrocks.lake.LakeTable;
import com.starrocks.lake.Utils;
import com.starrocks.lake.compaction.CompactionMgr;
import com.starrocks.lake.compaction.PartitionIdentifier;
import com.starrocks.lake.compaction.Quantiles;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.proto.AggregatePublishVersionRequest;
import com.starrocks.proto.TxnInfoPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.MetadataMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.CancelAlterTableStmt;
import com.starrocks.sql.ast.CreateSyncMVStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.task.AgentBatchTask;
import com.starrocks.task.AgentTask;
import com.starrocks.task.AgentTaskQueue;
import com.starrocks.task.AlterReplicaTask;
import com.starrocks.task.CreateReplicaTask;
import com.starrocks.thrift.TAlterTabletReqV2;
import com.starrocks.thrift.TTabletSchema;
import com.starrocks.transaction.TransactionState;
import com.starrocks.utframe.LockProbe;
import com.starrocks.utframe.MockedWarehouseManager;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

public class LakeRollupJobTest {
    private static final String DB = "db_for_lake_mv";

    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    private static LakeRollupJob lakeRollupJob;
    private static LakeRollupJob lakeRollupJob2;
    private static LakeRollupJob lakeRollupJob3;
    private static LakeRollupJob lakeRollupJob4;

    private static Database db;
    private static Table table;

    @BeforeAll
    public static void setUp() throws Exception {
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        connectContext = UtFrameUtils.createDefaultCtx();
        UtFrameUtils.stopBackgroundSchemaChangeHandler(60000);
        stopBackgroundRollupHandler(60000);

        starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withDatabase(DB).useDatabase(DB);

        starRocksAssert.withTable("CREATE TABLE base_table\n" +
                "(\n" +
                "    k1 date,\n" +
                "    k2 int,\n" +
                "    k3 int\n" +
                ")\n" +
                "PARTITION BY RANGE(k1)\n" +
                "(\n" +
                "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3")
                .withTable("CREATE TABLE base_table2\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    k3 int\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3")
                .withTable("CREATE TABLE base_table3\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    k3 int\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3")
                .withTable("CREATE TABLE base_table4\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    k3 int\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES(\n" +
                        "    \"file_bundling\" = \"true\"\n" +
                        ");");

        String sql = "create materialized view mv1 as\n" +
                "select k2, k1 from base_table order by k2;";
        lakeRollupJob = createJob(sql);

        String sql2 = "create materialized view mv2 as\n" +
                "select k2, k1 from base_table2 order by k2;";
        lakeRollupJob2 = createJob(sql2);

        String sql3 = "create materialized view mv3 as\n" +
                "select k2, k1 from base_table3 order by k2;";
        lakeRollupJob3 = createJob(sql3);

        String sql4 = "create materialized view mv4 as\n" +
                "select k2, k1 from base_table4 order by k2;";
        lakeRollupJob4 = createJob(sql4);

        db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
        table = db.getTable("base_table");
        UtFrameUtils.setUpForPersistTest();
    }

    /**
     * The rollup handler is a leader daemon with no runningUnitTest guard: it ticks every
     * alter_scheduler_interval_millisecond and runs every non-final job in alterJobsV2 -- the very state
     * machine these cases drive by hand. clearJobs() does not close that race, because the daemon can
     * already have advanced the job in the window between createMaterializedView() and clearJobs() (the
     * same race fixed in RollupJobV2Test, #74346); the test then drives a job that is no longer PENDING and
     * hits "index meta id ... already exists". Stopping the daemon is what makes every transition here an
     * explicit call. A MockUp of runAfterLeaseValid() is not equivalent: it is name-coupled to whichever
     * method the daemon ticks (it already had to be renamed once, in #73043), and it leaves the daemon
     * thread calling into JMockit-instrumented code for the whole class while the cases install and tear
     * down other MockUps -- JMockit's shared state is not thread-safe under that, which is the flake fixed
     * in InfoSchemaDbTest (#74312).
     */
    private static void stopBackgroundRollupHandler(long timeoutMs) throws Exception {
        MaterializedViewHandler rollupHandler = GlobalStateMgr.getCurrentState().getRollupHandler();
        Assertions.assertTrue(rollupHandler.isRunning(),
                "the rollup daemon must be up before it is stopped; otherwise a later start() would clear "
                        + "the stop request and resurrect the racing tick");
        rollupHandler.setStop();
        LeaderDaemon.awaitQuiesced(List.<LeaderDaemon>of(rollupHandler), timeoutMs);
        // setStop() drives the LeaderDaemon worker through onStopped(), which shuts the handler executor
        // down as part of the demotion cleanup. Rebuild it so finished AlterReplicaTask reports can still
        // be submitted while the cases drive jobs manually (mirrors stopBackgroundSchemaChangeHandler).
        rollupHandler.rebuildExecutorForTest();
    }

    private static LakeRollupJob createJob(String sql) throws Exception {
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        Assertions.assertTrue(stmt instanceof CreateSyncMVStmt);
        CreateSyncMVStmt createMaterializedViewStmt = (CreateSyncMVStmt) stmt;
        GlobalStateMgr.getCurrentState().getLocalMetastore().createMaterializedView(createMaterializedViewStmt);
        Map<Long, AlterJobV2> alterJobV2Map = GlobalStateMgr.getCurrentState().getRollupHandler().getAlterJobsV2();
        List<AlterJobV2> alterJobV2List = new ArrayList<>(alterJobV2Map.values());
        // Disable the execution of job in background thread
        GlobalStateMgr.getCurrentState().getRollupHandler().clearJobs();
        Assertions.assertEquals(1, alterJobV2List.size());
        return (LakeRollupJob) alterJobV2List.get(0);
    }

    @AfterAll
    public static void tearDown() {
        GlobalStateMgr.getCurrentState().getRollupHandler().clearJobs();
    }

    @Test
    public void testCreateSyncMv() throws Exception {
        // Capture AgentBatchTask objects
        List<AgentBatchTask> capturedBatchTasks = new ArrayList<>();
        new MockUp<LakeRollupJob>() {
            @Mock
            public void sendAgentTask(AgentBatchTask batchTask) {
                capturedBatchTasks.add(batchTask);
                // Mark tasks as finished to allow job to proceed
                batchTask.getAllTasks().forEach(t -> t.setFinished(true));
            }
        };

        // Use existing lakeRollupJob which is based on base_table with 2 partitions
        lakeRollupJob.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, lakeRollupJob.getJobState());

        lakeRollupJob.runWaitingTxnJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, lakeRollupJob.getJobState());

        lakeRollupJob.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, lakeRollupJob.getJobState());

        // Verify that we captured at least one batch task
        Assertions.assertFalse(capturedBatchTasks.isEmpty(), "Should have captured at least one AgentBatchTask");

        // Extract all AlterReplicaTask objects
        List<AlterReplicaTask> alterReplicaTasks = new ArrayList<>();
        for (AgentBatchTask batchTask : capturedBatchTasks) {
            for (com.starrocks.task.AgentTask agentTask : batchTask.getAllTasks()) {
                if (agentTask instanceof AlterReplicaTask) {
                    alterReplicaTasks.add((AlterReplicaTask) agentTask);
                }
            }
        }

        Assertions.assertFalse(alterReplicaTasks.isEmpty(), "Should have at least one AlterReplicaTask");

        // Get table and TabletInvertedIndex for verification
        OlapTable tbl = (OlapTable) table;
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();

        // Group tasks by baseTabletIndexId
        Map<Long, List<AlterReplicaTask>> tasksByBaseIndexId = new HashMap<>();
        Map<Long, TTabletSchema> expectedSchemasByIndexId = new HashMap<>();

        for (AlterReplicaTask task : alterReplicaTasks) {
            // Verify baseTabletReadSchema is not null
            TAlterTabletReqV2 request = task.toThrift();
            Assertions.assertTrue(request.isSetBase_tablet_read_schema(),
                    "base_tablet_read_schema should be set for tablet " + task.getBaseTabletId());
            Assertions.assertNotNull(request.getBase_tablet_read_schema(),
                    "base_tablet_read_schema should not be null for tablet " + task.getBaseTabletId());

            // Get baseTabletIndexId from TabletInvertedIndex
            TabletMeta tabletMeta = invertedIndex.getTabletMeta(task.getBaseTabletId());
            Assertions.assertNotNull(tabletMeta, "TabletMeta should exist for tablet " + task.getBaseTabletId());
            long baseTabletIndexId = tabletMeta.getIndexId();

            // Group tasks by baseTabletIndexId
            tasksByBaseIndexId.computeIfAbsent(baseTabletIndexId, k -> new ArrayList<>()).add(task);

            // Create expected schema if not already created
            if (!expectedSchemasByIndexId.containsKey(baseTabletIndexId)) {
                TTabletSchema expectedSchema = SchemaInfo.fromMaterializedIndex(
                        tbl, baseTabletIndexId, tbl.getIndexMetaByMetaId(baseTabletIndexId)).toTabletSchema();
                expectedSchemasByIndexId.put(baseTabletIndexId, expectedSchema);
            }
        }

        // Verify that tasks with the same baseTabletIndexId use the same baseTabletReadSchema
        for (Map.Entry<Long, List<AlterReplicaTask>> entry : tasksByBaseIndexId.entrySet()) {
            long baseIndexId = entry.getKey();
            List<AlterReplicaTask> tasks = entry.getValue();
            TTabletSchema expectedSchema = expectedSchemasByIndexId.get(baseIndexId);

            Assertions.assertNotNull(expectedSchema, "Expected schema should exist for index " + baseIndexId);

            // Verify all tasks for this index use the same schema
            for (AlterReplicaTask task : tasks) {
                TAlterTabletReqV2 request = task.toThrift();
                TTabletSchema actualSchema = request.getBase_tablet_read_schema();

                // Verify schema ID matches
                Assertions.assertEquals(expectedSchema.getId(), actualSchema.getId(),
                        "Schema ID should match for index " + baseIndexId);
                Assertions.assertEquals(expectedSchema.getKeys_type(), actualSchema.getKeys_type(),
                        "Keys type should match for index " + baseIndexId);
                Assertions.assertEquals(expectedSchema.getShort_key_column_count(),
                        actualSchema.getShort_key_column_count(),
                        "Short key column count should match for index " + baseIndexId);
                Assertions.assertEquals(expectedSchema.getColumns().size(), actualSchema.getColumns().size(),
                        "Column count should match for index " + baseIndexId);
            }
        }

        // Verify that different baseTabletIndexId use different schemas (if there are multiple indices)
        if (tasksByBaseIndexId.size() > 1) {
            List<Long> indexIds = new ArrayList<>(tasksByBaseIndexId.keySet());
            TTabletSchema schema1 = expectedSchemasByIndexId.get(indexIds.get(0));
            TTabletSchema schema2 = expectedSchemasByIndexId.get(indexIds.get(1));
            // They might have the same schema if they're from the same base index, but structure should be correct
            Assertions.assertNotNull(schema1);
            Assertions.assertNotNull(schema2);
        }
    }

    /**
     * Whether {@link LakeRollupJob#lakePublishVersion} was holding a metadata lock when it published,
     * sampled inside the faked transport. Static because the faked transport is a static method.
     */
    private static LockProbe publishProbe;

    @Test
    public void testCreateSyncMvWithEnableFileBundling() throws Exception {
        publishProbe = LockProbe.onAnyThread();
        new MockUp<LakeRollupJob>() {
            @Mock
            public void sendAgentTask(AgentBatchTask batchTask) {
                batchTask.getAllTasks().forEach(t -> t.setFinished(true));
            }
        };

        // Mock Utils.sendAggregatePublishVersionRequest to avoid RPC calls in test
        // environment
        new MockUp<Utils>() {
            @Mock
            public static void sendAggregatePublishVersionRequest(AggregatePublishVersionRequest request,
                    long baseVersion, ComputeResource computeResource,
                    Map<Long, Double> compactionScores,
                    Map<Long, com.starrocks.proto.TabletStatPB> tabletStats,
                    java.util.List<com.starrocks.proto.VectorIndexBuildInfoPB> vectorIndexBuildInfos)
                    throws NoAliveBackendException, RpcException {
                // Publishing is a BE RPC. Sample the lock depth where the real transport would be
                // contacted: the job reads the partition's tablets under the table's READ lock, but the
                // publish itself has to happen after that lock is dropped, or every waiter on the table
                // -- transaction publish included -- pays the round trip.
                publishProbe.record("publish");
            }
        };

        lakeRollupJob4.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, lakeRollupJob4.getJobState());

        lakeRollupJob4.runWaitingTxnJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, lakeRollupJob4.getJobState());

        List<List<Comparable>> infos = new ArrayList<>();
        lakeRollupJob4.getInfo(infos);
        Assertions.assertEquals(1, infos.size());
        Assertions.assertTrue(!infos.get(0).get(10).equals(FeConstants.NULL_STRING));

        Assertions.assertEquals(1, infos.size());
        lakeRollupJob4.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, lakeRollupJob4.getJobState());

        while (lakeRollupJob4.getJobState() != AlterJobV2.JobState.FINISHED) {
            lakeRollupJob4.runFinishedRewritingJob();
            Thread.sleep(100);
        }
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, lakeRollupJob4.getJobState());

        publishProbe.assertReachedOutsideTheLock("publish",
                "lakePublishVersion published while holding an FE metadata lock");

        for (Partition partition : table.getPartitions()) {
            long partitionId = partition.getId();
            for (PhysicalPartition physicalPartition : partition.getSubPartitions()) {
                List<ShardGroupInfo> shardGroupInfos = null;
                shardGroupInfos = GlobalStateMgr.getCurrentState().getStarOSAgent().listShardGroup();
                Assertions.assertTrue(shardGroupInfos != null && !shardGroupInfos.isEmpty());
                Optional<ShardGroupInfo> targetGroup = shardGroupInfos.stream()
                        .filter(group -> group.getGroupId() == physicalPartition.getShardGroupId())
                        .findFirst();
                Assertions.assertTrue(targetGroup.isPresent());
                Map<String, String> labels = targetGroup.get().getLabelsMap();
                if (!labels.containsKey("partitionId")) {
                    Assertions.assertTrue(false);
                }
                long targetPartitionId = Long.parseLong(labels.get("partitionId"));
                Assertions.assertEquals(targetPartitionId, partitionId);
            }
        }
    }

    @Test
    public void testGetInfo() {
        List<List<Comparable>> infos = new ArrayList<>();
        lakeRollupJob.getInfo(infos);
        Assertions.assertEquals(1, infos.size());
        Assertions.assertEquals(RollupProcDir.TITLE_NAMES.size(), infos.get(0).size());
        Assertions.assertTrue(infos.get(0).get(10).equals(FeConstants.NULL_STRING));
    }

    @Test
    public void testCancelImpl() {
        String errorMsg = "test cancel";
        lakeRollupJob2.cancelImpl(errorMsg);
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, lakeRollupJob2.jobState);
        Assertions.assertEquals(errorMsg, lakeRollupJob2.errMsg);
    }

    @Test
    public void testPendingJobNoAliveBackend() {
        MockedWarehouseManager mockedWarehouseManager = new MockedWarehouseManager();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return mockedWarehouseManager;
            }
        };

        mockedWarehouseManager.setComputeNodesAssignedToTablet(null);
        Exception exception = Assertions.assertThrows(AlterCancelException.class, () -> lakeRollupJob3.runPendingJob());
        Assertions.assertTrue(exception.getMessage().contains("No alive backend"));
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, lakeRollupJob3.getJobState());
    }

    /**
     * StarRocksTest#12647: the base table does not compact while the rollup waits for earlier transactions. Once a
     * partition's compaction score is above lake_compaction_score_upper_bound, every commit into it is rejected, the
     * commits of those transactions included, so the job is cancelled and the table is NORMAL again.
     */
    @Test
    public void testCancelledWhileWaitingTxnOnceCommitsAreRejected() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_table_rejecting\n" +
                "(\n" +
                "    k1 date,\n" +
                "    k2 int,\n" +
                "    k3 int\n" +
                ")\n" +
                "PARTITION BY RANGE(k1)\n" +
                "(\n" +
                "    PARTITION p1 values [('2022-02-01'),('2022-02-16'))\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3;");
        LakeRollupJob job = createJob(
                "create materialized view mv_rejecting as select k2, k1 from base_table_rejecting order by k2;");
        OlapTable baseTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb(DB).getTable("base_table_rejecting");
        long txnId = ConcurrentLoad.begin(db, baseTable);
        job.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());

        PhysicalPartition physicalPartition = baseTable.getAllPhysicalPartitions().iterator().next();
        long externalPinVersion = physicalPartition.getVisibleVersion();
        physicalPartition.setMinRetainVersion(externalPinVersion);
        PartitionIdentifier partition =
                new PartitionIdentifier(job.getDbId(), baseTable.getId(), physicalPartition.getId());
        CompactionMgr compactionMgr = GlobalStateMgr.getCurrentState().getCompactionMgr();
        boolean oldSlowdown = Config.lake_enable_ingest_slowdown;
        long oldUpperBound = Config.lake_compaction_score_upper_bound;
        Config.lake_enable_ingest_slowdown = true;
        Config.lake_compaction_score_upper_bound = 100;
        try {
            // At the bound commits still go through, and the job keeps waiting.
            compactionMgr.handleLoadingFinished(partition, physicalPartition.getVisibleVersion(),
                    System.currentTimeMillis(), new Quantiles(1.0, 1.0, 100.0));
            job.runWaitingTxnJob();
            Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());

            compactionMgr.handleLoadingFinished(partition, physicalPartition.getVisibleVersion(),
                    System.currentTimeMillis(), new Quantiles(1.0, 1.0, 101.0));
            // Run the job as the rollup handler does: for a rollup, the handler returns the table to NORMAL once the
            // job is done (MaterializedViewHandler#onJobDone), not the job's own cancel.
            MaterializedViewHandler rollupHandler = GlobalStateMgr.getCurrentState().getRollupHandler();
            rollupHandler.addAlterJobV2(job);
            rollupHandler.runAfterLeaseValid();
            Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
            Assertions.assertTrue(job.errMsg.contains("partition " + physicalPartition.getId()), job.errMsg);
            Assertions.assertTrue(job.errMsg.contains("lake_compaction_score_upper_bound 100"), job.errMsg);
            Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, baseTable.getState());
            Assertions.assertEquals(externalPinVersion, physicalPartition.getMinRetainVersion());
        } finally {
            physicalPartition.setMinRetainVersion(0);
            GlobalStateMgr.getCurrentState().getRollupHandler().clearJobs();
            Config.lake_enable_ingest_slowdown = oldSlowdown;
            Config.lake_compaction_score_upper_bound = oldUpperBound;
            compactionMgr.handleLoadingFinished(partition, physicalPartition.getVisibleVersion(),
                    System.currentTimeMillis(), new Quantiles(0.0, 0.0, 0.0));
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(db.getId(), txnId, "test done");
        }
    }

    /**
     * RB-1928: a rollup waiting only for an explicit transaction that has not written the base table is cancelled once
     * commits into the table are rejected, as it is for a load that writes the table.
     */
    @Test
    public void testCancelledWhileWaitingForExplicitTransactionOnceCommitsAreRejected() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_table_rejecting_explicit\n" +
                "(\n" +
                "    k1 date,\n" +
                "    k2 int,\n" +
                "    k3 int\n" +
                ")\n" +
                "PARTITION BY RANGE(k1)\n" +
                "(\n" +
                "    PARTITION p1 values [('2022-02-01'),('2022-02-16'))\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3;");
        OlapTable baseTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb(DB).getTable("base_table_rejecting_explicit");
        ConnectContext session = ConcurrentLoad.beginExplicit("rb1928_rollup_rejected_" + UUID.randomUUID());
        LakeRollupJob job = createJob("create materialized view mv_rejecting_explicit as select k2, k1 "
                + "from base_table_rejecting_explicit order by k2;");
        job.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());

        PhysicalPartition physicalPartition = baseTable.getAllPhysicalPartitions().iterator().next();
        PartitionIdentifier partition =
                new PartitionIdentifier(job.getDbId(), baseTable.getId(), physicalPartition.getId());
        CompactionMgr compactionMgr = GlobalStateMgr.getCurrentState().getCompactionMgr();
        boolean oldSlowdown = Config.lake_enable_ingest_slowdown;
        long oldUpperBound = Config.lake_compaction_score_upper_bound;
        Config.lake_enable_ingest_slowdown = true;
        Config.lake_compaction_score_upper_bound = 100;
        try {
            compactionMgr.handleLoadingFinished(partition, physicalPartition.getVisibleVersion(),
                    System.currentTimeMillis(), new Quantiles(1.0, 1.0, 101.0));
            // Run the job as the rollup handler does, which returns the table to NORMAL once the job is done.
            MaterializedViewHandler rollupHandler = GlobalStateMgr.getCurrentState().getRollupHandler();
            rollupHandler.addAlterJobV2(job);
            rollupHandler.runAfterLeaseValid();
            Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
            Assertions.assertTrue(job.errMsg.contains("transaction " + session.getTxnId()), job.errMsg);
            Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, baseTable.getState());
        } finally {
            GlobalStateMgr.getCurrentState().getRollupHandler().clearJobs();
            Config.lake_enable_ingest_slowdown = oldSlowdown;
            Config.lake_compaction_score_upper_bound = oldUpperBound;
            compactionMgr.handleLoadingFinished(partition, physicalPartition.getVisibleVersion(),
                    System.currentTimeMillis(), new Quantiles(0.0, 0.0, 0.0));
            ConcurrentLoad.rollbackExplicit(session);
        }
    }

    @Test
    public void testLightWeightTabletCreationSkipsSendTask() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_table_lw\n" +
                "(\n" +
                "    k1 date,\n" +
                "    k2 int,\n" +
                "    k3 int\n" +
                ")\n" +
                "PARTITION BY RANGE(k1)\n" +
                "(\n" +
                "    PARTITION p1 values [('2022-02-01'),('2022-02-16'))\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                "PROPERTIES('light_weight_tablet_creation' = 'true');");

        LakeRollupJob job = createJob(
                "create materialized view mv_lw as select k2, k1 from base_table_lw order by k2;");
        OlapTable lwTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb(DB).getTable("base_table_lw");
        Assertions.assertTrue(lwTable.isLightWeightTabletCreation());

        AtomicBoolean sendCalled = new AtomicBoolean(false);
        new MockUp<LakeRollupJob>() {
            @Mock
            public void sendAgentTaskAndWait(AgentBatchTask batchTask,
                                             com.starrocks.common.util.concurrent.MarkedCountDownLatch<Long, Long> latch,
                                             long timeoutSeconds) {
                sendCalled.set(true);
            }
        };

        job.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());
        Assertions.assertFalse(sendCalled.get(),
                "sendAgentTaskAndWait must not be invoked when light_weight_tablet_creation is enabled");
    }

    /**
     * With lake_enable_tablet_creation_optimization set, a rollup on a table without `file_bundling` created
     * its tablets from one partition-shared version-1 object, named like the base index's one in the same
     * partition path, and overwrote it. The config is retired: every rollup tablet gets its own version-1 metadata.
     */
    // The rollup tablets carry the table's flat_json.* settings in their create request, so their metadata
    // has them for every later write and compaction of the new index.
    @Test
    public void testRollupTabletsCarryTableFlatJsonConfig() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_table_flat_json\n" +
                "(\n" +
                "    k1 date,\n" +
                "    k2 int,\n" +
                "    j1 json\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                "PROPERTIES('flat_json.enable' = 'false', 'light_weight_tablet_creation' = 'false');");
        OlapTable flatJsonTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb(DB).getTable("base_table_flat_json");
        Assertions.assertNotNull(flatJsonTable.getFlatJsonConfig());

        LakeRollupJob job = createJob("create materialized view mv_flat_json as\n" +
                "select k2, k1 from base_table_flat_json order by k2;");
        List<CreateReplicaTask> sent = new ArrayList<>();
        new MockUp<LakeRollupJob>() {
            @Mock
            public void sendAgentTaskAndWait(AgentBatchTask batchTask,
                                             com.starrocks.common.util.concurrent.MarkedCountDownLatch<Long, Long> latch,
                                             long timeoutSeconds) {
                batchTask.getAllTasks().forEach(task -> sent.add((CreateReplicaTask) task));
            }
        };

        job.runPendingJob();
        Assertions.assertEquals(3, sent.size());
        for (CreateReplicaTask task : sent) {
            Assertions.assertTrue(task.toThrift().isSetFlat_json_config());
            Assertions.assertFalse(task.toThrift().getFlat_json_config().isFlat_json_enable());
        }
    }

    @Test
    public void testRollupTabletsAlwaysGetPerTabletMetadata() throws Exception {
        boolean savedOptimization = Config.lake_enable_tablet_creation_optimization;
        Config.lake_enable_tablet_creation_optimization = true;
        try {
            starRocksAssert.withTable("CREATE TABLE base_table_no_bundling\n" +
                    "(\n" +
                    "    k1 date,\n" +
                    "    k2 int,\n" +
                    "    k3 int\n" +
                    ")\n" +
                    "PARTITION BY RANGE(k1)\n" +
                    "(\n" +
                    "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                    "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                    ")\n" +
                    "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                    "PROPERTIES('file_bundling' = 'false', 'light_weight_tablet_creation' = 'false');");
            OlapTable noBundling = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getDb(DB).getTable("base_table_no_bundling");
            Assertions.assertFalse(noBundling.isFileBundling());
            Assertions.assertFalse(noBundling.isRangeDistribution());

            LakeRollupJob job = createJob("create materialized view mv_no_bundling as\n" +
                    "select k2, k1 from base_table_no_bundling order by k2;");
            List<CreateReplicaTask> sent = new ArrayList<>();
            new MockUp<LakeRollupJob>() {
                @Mock
                public void sendAgentTaskAndWait(AgentBatchTask batchTask,
                                                 com.starrocks.common.util.concurrent.MarkedCountDownLatch<Long, Long> latch,
                                                 long timeoutSeconds) {
                    batchTask.getAllTasks().forEach(task -> sent.add((CreateReplicaTask) task));
                }
            };

            job.runPendingJob();
            Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());

            Set<Long> rollupTabletIds = job.physicalPartitionIdToRollupIndex.values().stream()
                    .flatMap(index -> index.getTablets().stream())
                    .map(tablet -> tablet.getId())
                    .collect(Collectors.toSet());
            Assertions.assertEquals(6, rollupTabletIds.size());
            Assertions.assertEquals(rollupTabletIds.size(), sent.size(), "every rollup tablet must get its own create task");
            Assertions.assertEquals(rollupTabletIds,
                    sent.stream().map(CreateReplicaTask::getTabletId).collect(Collectors.toSet()));
            for (CreateReplicaTask task : sent) {
                Assertions.assertFalse(task.toThrift().isEnable_tablet_creation_optimization());
            }
        } finally {
            Config.lake_enable_tablet_creation_optimization = savedOptimization;
        }
    }

    @Test
    public void testCancelWithoutJobIdsReportsJobInFinishedRewriting() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_table_cancel\n" +
                "(\n" +
                "    k1 date,\n" +
                "    k2 int,\n" +
                "    k3 int\n" +
                ")\n" +
                "PARTITION BY RANGE(k1)\n" +
                "(\n" +
                "    PARTITION p1 values [('2022-02-01'),('2022-02-16'))\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3");
        LakeRollupJob job = createJob(
                "create materialized view mv_cancel as select k2, k1 from base_table_cancel order by k2;");

        new MockUp<LakeRollupJob>() {
            @Mock
            public void sendAgentTask(AgentBatchTask batchTask) {
                batchTask.getAllTasks().forEach(t -> t.setFinished(true));
            }
        };
        job.runPendingJob();
        job.runWaitingTxnJob();
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());

        // A lake rollup job in FINISHED_REWRITING refuses to be cancelled while its table exists.
        // CANCEL ALTER TABLE ROLLUP without job ids picks it up and must say so instead of succeeding.
        MaterializedViewHandler rollupHandler = GlobalStateMgr.getCurrentState().getRollupHandler();
        rollupHandler.addAlterJobV2(job);
        try {
            CancelAlterTableStmt cancelStmt = (CancelAlterTableStmt) UtFrameUtils.parseStmtWithNewParser(
                    "cancel alter table rollup from base_table_cancel", connectContext);
            DdlException e = Assertions.assertThrows(DdlException.class,
                    () -> GlobalStateMgr.getCurrentState().getLocalMetastore().cancelAlter(cancelStmt));
            Assertions.assertTrue(e.getMessage().contains("Job can not be cancelled. JobId: " + job.getJobId()
                    + ", State: FINISHED_REWRITING"), e.getMessage());
            Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        } finally {
            rollupHandler.clearJobs();
        }
    }

    // Same as LakeTableSchemaChangeJobTest#testDroppedNodeCancelsRunningJob. Without a compute resource left, run()
    // returns before runRunningJob().
    @Test
    public void testDroppedNodeCancelsRunningJob() throws Exception {
        String tableName = "base_table_dropped_node";
        starRocksAssert.withTable("CREATE TABLE " + tableName + " (k1 date, k2 int, k3 int)\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3");
        LakeRollupJob job = createJob(
                "create materialized view mv_dropped_node as select k2, k1 from " + tableName + " order by k2;");
        List<AgentTask> tasks = new ArrayList<>();
        new MockUp<LakeRollupJob>() {
            @Mock
            public void sendAgentTask(AgentBatchTask batchTask) {
                tasks.addAll(batchTask.getAllTasks());
            }
        };
        job.runPendingJob();
        job.runWaitingTxnJob();
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        AgentTaskQueue.addTaskList(tasks);

        long droppedNodeId = tasks.get(0).getBackendId();
        new MockUp<SystemInfoService>() {
            @Mock
            public ComputeNode getBackendOrComputeNode(Invocation invocation, long nodeId) {
                return nodeId == droppedNodeId ? null : invocation.proceed(nodeId);
            }
        };
        AlterCancelException exception = Assertions.assertThrows(AlterCancelException.class, job::runRunningJob);
        Assertions.assertTrue(exception.getMessage().contains("node " + droppedNodeId + " was dropped"),
                exception.getMessage());

        new MockUp<WarehouseManager>() {
            @Mock
            public ComputeResource acquireComputeResource(CRAcquireContext acquireContext) {
                throw ErrorReportException.report(ErrorCode.ERR_WAREHOUSE_UNAVAILABLE, "test_wh");
            }
        };
        job.run();
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        Assertions.assertTrue(job.errMsg.contains("node " + droppedNodeId + " was dropped"), job.errMsg);
        OlapTable baseTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB).getTable(tableName);
        Assertions.assertFalse(baseTable.hasMaterializedIndex("mv_dropped_node"));
    }

    @Test
    public void testCancelAcceptsJobCancelledConcurrently() throws Exception {
        starRocksAssert.withTable("CREATE TABLE base_table_cancel2\n" +
                "(\n" +
                "    k1 date,\n" +
                "    k2 int,\n" +
                "    k3 int\n" +
                ")\n" +
                "PARTITION BY RANGE(k1)\n" +
                "(\n" +
                "    PARTITION p1 values [('2022-02-01'),('2022-02-16'))\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3");
        LakeRollupJob job = createJob(
                "create materialized view mv_cancel2 as select k2, k1 from base_table_cancel2 order by k2;");

        // The scheduler cancels the job (e.g. on timeout) after CANCEL ALTER TABLE ROLLUP has picked it
        // up, so the statement's own cancel() finds it CANCELLED already and returns false.
        new MockUp<LakeRollupJob>() {
            @Mock
            public boolean cancelImpl(Invocation invocation, String errMsg) {
                invocation.proceed(errMsg);
                return false;
            }
        };
        MaterializedViewHandler rollupHandler = GlobalStateMgr.getCurrentState().getRollupHandler();
        rollupHandler.addAlterJobV2(job);
        try {
            CancelAlterTableStmt cancelStmt = (CancelAlterTableStmt) UtFrameUtils.parseStmtWithNewParser(
                    "cancel alter table rollup from base_table_cancel2", connectContext);
            GlobalStateMgr.getCurrentState().getLocalMetastore().cancelAlter(cancelStmt);
            Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        } finally {
            rollupHandler.clearJobs();
        }
    }

    @Test
    public void testLeaderPrunesFinishedJob() throws Exception {
        completeTasksAndPublishOnSend();
        createBaseTable("base_table_prune_finished");
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        LakeRollupJob job = createJob(
                "create materialized view mv_prune_finished as select k2, k1 from base_table_prune_finished order by k2;");
        Assertions.assertFalse(job.physicalPartitionIdToRollupIndex.isEmpty());

        runToFinished(job);

        assertPruned(job);
        List<LakeRollupJob> entries = readJournaledEntries(job.getJobId());
        for (LakeRollupJob entry : entries) {
            Assertions.assertFalse(entry.physicalPartitionIdToRollupIndex.isEmpty());
        }
        LakeRollupJob finishedEntry = entries.get(entries.size() - 1);
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, finishedEntry.getJobState());
        List<List<Comparable>> rowBefore = new ArrayList<>();
        finishedEntry.getInfo(rowBefore);
        finishedEntry.pruneMeta();
        assertPruned(finishedEntry);
        List<List<Comparable>> rowAfter = new ArrayList<>();
        finishedEntry.getInfo(rowAfter);
        Assertions.assertEquals(rowBefore, rowAfter);
    }

    @Test
    public void testLeaderPrunesCancelledJob() throws Exception {
        new MockUp<LakeRollupJob>() {
            @Mock
            public void sendAgentTask(AgentBatchTask batchTask) {
            }
        };
        OlapTable baseTable = createBaseTable("base_table_prune_cancelled");
        LakeRollupJob job = createJob(
                "create materialized view mv_prune_cancelled as select k2, k1 from base_table_prune_cancelled order by k2;");
        job.runPendingJob();
        job.runWaitingTxnJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        Assertions.assertTrue(job.rollupBatchTask.getTaskNum() > 0);

        PhysicalPartition partition = baseTable.getPhysicalPartitions().iterator().next();
        Assertions.assertEquals(partition.getVisibleVersion(), partition.getMinRetainVersion());
        Assertions.assertTrue(job.cancel("cancel"));
        Assertions.assertEquals(0, partition.getMinRetainVersion());

        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        assertPruned(job);
        Assertions.assertFalse(baseTable.hasMaterializedIndex("mv_prune_cancelled"));
    }

    /**
     * RB-1928: an explicit transaction that began before the watershed adds the base table to its table list only when
     * one of its statements writes it, so it may still write the table after the job has stopped waiting, without the
     * rollup index. The job waits until the transaction has finished.
     */
    @Test
    public void testWaitsForEarlierExplicitTransaction() throws Exception {
        new MockUp<LakeRollupJob>() {
            @Mock
            public void sendAgentTask(AgentBatchTask batchTask) {
            }
        };
        createBaseTable("base_table_explicit_txn");
        ConnectContext session = ConcurrentLoad.beginExplicit("rb1928_rollup_" + UUID.randomUUID());
        try {
            LakeRollupJob job = createJob(
                    "create materialized view mv_explicit_txn as select k2, k1 from base_table_explicit_txn order by k2;");
            job.runPendingJob();
            Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());
            Assertions.assertTrue(session.getTxnId() < job.watershedTxnId);

            job.runWaitingTxnJob();
            Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());

            ConcurrentLoad.rollbackExplicit(session);
            job.runWaitingTxnJob();
            Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
            Assertions.assertTrue(job.cancel("test done"));
        } finally {
            ConcurrentLoad.rollbackExplicit(session);
        }
    }

    @Test
    public void testFollowerReplayKeepsSyncMvWritableAndPrunesFinishedJob() throws Exception {
        completeTasksAndPublishOnSend();
        OlapTable baseTable = createBaseTable("base_table_prune_follower");
        // The follower starts from the catalog as it was before the rollup.
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        UtFrameUtils.PseudoImage initialImage = new UtFrameUtils.PseudoImage();
        GlobalStateMgr.getCurrentState().getLocalMetastore().save(initialImage.getImageWriter());

        LakeRollupJob job = createJob(
                "create materialized view mv_prune_follower as select k2, k1, sum(k3) "
                        + "from base_table_prune_follower group by k2, k1 order by k2, k1;");
        runToFinished(job);
        List<LakeRollupJob> entries = readJournaledEntries(job.getJobId());

        LocalMetastore followerMetastore = new LocalMetastore(GlobalStateMgr.getCurrentState(), null, null);
        SRMetaBlockReader blockReader = new SRMetaBlockReaderV2(initialImage.getJsonReader());
        followerMetastore.load(blockReader);
        blockReader.close();
        MaterializedViewHandler followerHandler = new MaterializedViewHandler();
        GlobalStateMgr state = GlobalStateMgr.getCurrentState();
        LocalMetastore leaderMetastore = state.getLocalMetastore();
        MetadataMgr leaderMetadata = state.getMetadataMgr();
        MetadataMgr followerMetadata = new MetadataMgr(followerMetastore, state.getTemporaryTableMgr(),
                state.getConnectorMgr(), state.getConnectorTblMetaInfoMgr());
        try {
            state.setLocalMetastore(followerMetastore);
            state.setMetadataMgr(followerMetadata);
            for (LakeRollupJob entry : entries) {
                followerHandler.replayAlterJobV2(entry);
            }
            Assertions.assertNotNull(UtFrameUtils.getPlanAndFragment(connectContext,
                    "explain insert into base_table_prune_follower values ('2022-02-01', 1, 2)").second);
        } finally {
            state.setMetadataMgr(leaderMetadata);
            state.setLocalMetastore(leaderMetastore);
        }

        // The handler keeps the first replayed entry and copies the data of each later one into it.
        LakeRollupJob retained = entries.get(0);
        Assertions.assertSame(retained, followerHandler.getAlterJobsV2().get(job.getJobId()));
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, retained.getJobState());
        assertPruned(retained);
        for (LakeRollupJob entry : entries.subList(1, entries.size())) {
            Assertions.assertFalse(entry.physicalPartitionIdToRollupIndex.isEmpty());
        }
        OlapTable followerTable = (OlapTable) followerMetastore.getTable(DB, baseTable.getName());
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, followerTable.getState());
        long rollupIndexMetaId = followerTable.getIndexMetaIdByName("mv_prune_follower");
        for (PhysicalPartition physicalPartition : followerTable.getAllPhysicalPartitions()) {
            MaterializedIndex rollupIndex = physicalPartition.getLatestIndex(rollupIndexMetaId);
            Assertions.assertNotNull(rollupIndex);
            Assertions.assertEquals(MaterializedIndex.IndexState.NORMAL, rollupIndex.getState());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testResumedSyncMvRollupRestoresBackfillExpressions(boolean legacy) throws Exception {
        List<TAlterTabletReqV2> requests = new ArrayList<>();
        new MockUp<LakeRollupJob>() {
            @Mock
            public void sendAgentTask(AgentBatchTask batchTask) {
                for (AgentTask task : batchTask.getAllTasks()) {
                    if (task instanceof AlterReplicaTask) {
                        requests.add(((AlterReplicaTask) task).toThrift());
                    }
                    task.setFinished(true);
                }
            }
        };
        String tableName = "base_table_resume_mv_" + legacy;
        OlapTable baseTable = createBaseTable(tableName);
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        LakeRollupJob job = createConcatJob("create materialized view mv_resume as "
                + "select k2, k1, count(k3), bitmap_agg(k3), avg_union(avg_state(k3)) as avg_k3 "
                + "from " + tableName + " where (cast(k3 as varchar) || cast(k2 as varchar)) = cast(k1 as varchar) "
                + "group by k2, k1 order by k2, k1;");
        job.runPendingJob();
        AlterJobV2 pending = (AlterJobV2) UtFrameUtils.PseudoJournalReplayer.replayNextJournal(
                OperationType.OP_ALTER_JOB_V2);
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, pending.getJobState());
        LakeRollupJob restored = (LakeRollupJob) UtFrameUtils.PseudoJournalReplayer.replayNextJournal(
                OperationType.OP_ALTER_JOB_V2);
        if (legacy) {
            restored = toLegacyJournalEntry(restored,
                    baseTable.getIndexMetaByMetaId(baseTable.getIndexMetaIdByName("mv_resume")));
        }
        Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, restored.getJobState());

        // A checkpoint can restore the catalog and job independently, without replaying WAITING_TXN.
        job.runWaitingTxnJob();
        List<TAlterTabletReqV2> expected = List.copyOf(requests);
        requests.clear();
        try {
            restored.runWaitingTxnJob();
        } finally {
            restored.cancelImpl("test cleanup");
        }
        Assertions.assertFalse(expected.isEmpty());
        Assertions.assertEquals(expected.size(), requests.size());
        for (int i = 0; i < requests.size(); i++) {
            TAlterTabletReqV2 request = requests.get(i);
            Assertions.assertTrue(request.isSetWhere_expr());
            Assertions.assertEquals(expected.get(i).getWhere_expr(), request.getWhere_expr());
            Assertions.assertEquals(expected.get(i).getMaterialized_view_params(), request.getMaterialized_view_params());
        }
    }

    @Test
    public void testPlainRollupUnaffected() throws Exception {
        completeTasksAndPublishOnSend();
        OlapTable baseTable = createBaseTable("base_table_plain_rollup");
        starRocksAssert.alterTable("ALTER TABLE base_table_plain_rollup ADD ROLLUP r_plain (k2, k1)");
        MaterializedViewHandler handler = GlobalStateMgr.getCurrentState().getRollupHandler();
        List<AlterJobV2> jobs = handler.getUnfinishedAlterJobV2ByTableId(baseTable.getId());
        handler.clearJobs();
        Assertions.assertEquals(1, jobs.size());

        runToFinished(jobs.get(0));

        MaterializedIndexMeta meta = baseTable.getIndexMetaByMetaId(baseTable.getIndexMetaIdByName("r_plain"));
        Assertions.assertFalse(meta.isSyncMaterializedView());
        Assertions.assertNull(meta.getSyncMvStatus());
        Assertions.assertTrue(meta.isSyncMvUsable());
        Assertions.assertDoesNotThrow(baseTable::checkSyncMvsWritable);
    }

    @Test
    public void testWaitingTxnFromImageKeepsWhere() throws Exception {
        captureSentTasks();
        OlapTable baseTable = createBaseTable("base_table_waiting_where");
        LakeRollupJob job = createJob("create materialized view mv_waiting_where as select k2, k1, k3 + 1 as x "
                + "from base_table_waiting_where where k3 > 0 order by k2, k1;");
        job.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, job.getJobState());
        String image = GsonUtils.GSON.toJson(job.copyForPersist());
        OlapTable reloaded = reloadTable(baseTable);

        for (int i = 0; i < 2; i++) {
            LakeRollupJob resumed = (LakeRollupJob) GsonUtils.GSON.fromJson(image, AlterJobV2.class);
            resumed.runWaitingTxnJob();
            Assertions.assertEquals(AlterJobV2.JobState.RUNNING, resumed.getJobState());
            AlterReplicaTask.RollupJobV2Params params = rollupParams(resumed);
            Assertions.assertNotNull(params.getWhereExpr());
            Assertions.assertNotNull(params.getDefineExprs().get("mv_x"));
        }
        // Each job analyzes copies: the registered definition stays unbound to any job's slots.
        MaterializedIndexMeta registered = reloaded.getIndexMetaByMetaId(reloaded.getIndexMetaIdByName("mv_waiting_where"));
        Assertions.assertEquals(MaterializedIndexMeta.SyncMvState.NORMAL, registered.getSyncMvStatus().state());
        List<SlotRef> slots = new ArrayList<>();
        registered.getSchema().stream().filter(column -> column.getDefineExpr() != null)
                .forEach(column -> column.getDefineExpr().collect(SlotRef.class, slots));
        registered.getWhereClause().collect(SlotRef.class, slots);
        Assertions.assertEquals(2, slots.size());
        Assertions.assertTrue(slots.stream().allMatch(slot -> slot.getDesc() == null), slots.toString());
    }

    @Test
    public void testWaitingTxnFromImageUnresolvableCancels() throws Exception {
        captureSentTasks();
        OlapTable baseTable = createBaseTable("base_table_waiting_unresolvable");
        LakeRollupJob job = createJob("create materialized view mv_waiting_unresolvable as select k2, k1, k3 + 1 as x "
                + "from base_table_waiting_unresolvable where k3 > 0 order by k2, k1;");
        job.runPendingJob();
        MaterializedIndexMeta meta =
                baseTable.getIndexMetaByMetaId(baseTable.getIndexMetaIdByName("mv_waiting_unresolvable"));
        meta.setSyncMvRecord(null);
        meta.setViewDefineSql(null);
        meta.setDefineStmt(new OriginStatementInfo("create materialized view mv_waiting_unresolvable as "
                + "select k2, k1, missing + 1 as x from base_table_waiting_unresolvable where k3 > 0", 0));
        String image = GsonUtils.GSON.toJson(job.copyForPersist());
        OlapTable reloaded = reloadTable(baseTable);
        Assertions.assertEquals(MaterializedIndexMeta.SyncMvState.UNRESOLVABLE, reloaded.getIndexMetaByMetaId(
                reloaded.getIndexMetaIdByName("mv_waiting_unresolvable")).getSyncMvStatus().state());

        LakeRollupJob resumed = (LakeRollupJob) GsonUtils.GSON.fromJson(image, AlterJobV2.class);
        AlterCancelException failure = Assertions.assertThrows(AlterCancelException.class, resumed::runWaitingTxnJob);
        Assertions.assertTrue(failure.getMessage().contains("mv_waiting_unresolvable"), failure.getMessage());
        Assertions.assertFalse(failure.getMessage().contains("missing"), failure.getMessage());
        Assertions.assertEquals(0, resumed.rollupBatchTask.getTaskNum());
        Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, resumed.getJobState());
    }

    @Test
    public void testPendingFromImageRegistersResolvedMeta() throws Exception {
        OlapTable baseTable = createBaseTable("base_table_pending_image");
        LakeRollupJob job = createJob("create materialized view mv_pending_image as select k2, k1, k3 + 1 as x "
                + "from base_table_pending_image where k3 > 0 order by k2, k1;");
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, job.getJobState());
        String image = GsonUtils.GSON.toJson(job.copyForPersist());
        OlapTable reloaded = reloadTable(baseTable);

        LakeRollupJob resumed = (LakeRollupJob) GsonUtils.GSON.fromJson(image, AlterJobV2.class);
        // Loading an image replays a PENDING job before the leader resumes it.
        resumed.replay(resumed);
        resumed.runPendingJob();

        Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, resumed.getJobState());
        MaterializedIndexMeta registered = reloaded.getIndexMetaByMetaId(reloaded.getIndexMetaIdByName("mv_pending_image"));
        Assertions.assertEquals(MaterializedIndexMeta.SyncMvState.NORMAL, registered.getSyncMvStatus().state());
        Assertions.assertNotNull(registered.getWhereClause());
        Assertions.assertTrue(registered.getSchema().stream().anyMatch(column -> column.getDefineExpr() != null));
        resumed.cancelImpl("test cleanup");
    }

    // Keeps the rollup tasks a job sends in its batch, marked finished, without sending them.
    private static void captureSentTasks() {
        new MockUp<LakeRollupJob>() {
            @Mock
            public void sendAgentTask(AgentBatchTask batchTask) {
                batchTask.getAllTasks().forEach(task -> task.setFinished(true));
            }
        };
    }

    // The table as an image holds it, registered in place of the original and reloaded.
    private static OlapTable reloadTable(OlapTable table) {
        OlapTable reloaded = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), LakeTable.class);
        db.dropTable(table.getId());
        Assertions.assertTrue(db.registerTableUnlocked(reloaded));
        reloaded.onReload();
        return reloaded;
    }

    private static AlterReplicaTask.RollupJobV2Params rollupParams(LakeRollupJob job) {
        List<AgentTask> tasks = job.rollupBatchTask.getAllTasks();
        Assertions.assertFalse(tasks.isEmpty());
        return Deencapsulation.getField(tasks.get(0), "rollupJobV2Params");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testPipesAsConcatSurvivesSyncMvReplayAndImageReload(boolean legacy) throws Exception {
        completeTasksAndPublishOnSend();
        String tableName = "base_table_pipes_" + legacy;
        String mvName = "mv_pipes_" + legacy;
        starRocksAssert.withTable("create table " + tableName + " (k int, s1 varchar(10), s2 varchar(10)) "
                + "duplicate key(k) distributed by hash(k) buckets 1");
        assertSyncMvSurvivesReplayAndImageReload(tableName, mvName, legacy, "(1, 'a', 'b')",
                () -> createConcatJob("create materialized view " + mvName + " as select k, s1 || s2 as joined from "
                        + tableName + " where (s1 || s2) = s1 order by k"),
                LakeRollupJobTest::assertConcatDefinition);
    }

    /**
     * date_trunc accepts only a string literal unit and time_slice only an integer literal interval. truncate
     * returns a DECIMAL only for an integer literal scale, and DOUBLE otherwise. The follower replays the job and
     * the image loads with the column's type only if the stored definition keeps those literals bare.
     */
    @ParameterizedTest
    @CsvSource(value = {
            "date_trunc; date_trunc('day', dt); date_trunc('day'",
            "time_slice; time_slice(dt, interval 5 minute); INTERVAL 5 minute",
            "truncate; truncate(dec, 2); truncate(`dec`, 2)"
    }, delimiter = ';')
    public void testLiteralOnlyArgumentSurvivesSyncMvReplayAndImageReload(String name, String projection,
            String expectedProjection) throws Exception {
        completeTasksAndPublishOnSend();
        String tableName = "base_table_literal_" + name;
        String mvName = "mv_literal_" + name;
        starRocksAssert.withTable("create table " + tableName + " (k int, dt datetime, dec decimal(18,4)) "
                + "duplicate key(k) distributed by hash(k) buckets 1");
        assertSyncMvSurvivesReplayAndImageReload(tableName, mvName, false, "(1, '2022-02-01 10:00:00', 1.2345)",
                () -> createJob("create materialized view " + mvName + " as select k, " + projection + " as v from "
                        + tableName + " where date_trunc('month', dt) = '2022-02-01' order by k"),
                (expected, actual) -> {
                    Assertions.assertNotNull(actual);
                    Column value = actual.getSchema().get(1);
                    Assertions.assertEquals(value.getType(), value.getDefineExpr().getType());
                    assertSameDefinition(expected, actual);
                    String restored = ExprToSql.toSqlWithoutTbl(value.getDefineExpr());
                    String filter = ExprToSql.toSqlWithoutTbl(actual.getWhereClause());
                    Assertions.assertTrue(restored.contains(expectedProjection), restored);
                    Assertions.assertTrue(filter.contains("date_trunc('month'"), filter);
                });
    }

    /**
     * Builds the synchronous MV on the leader, replays its journal entries on a follower that starts from the image
     * taken before the job, then saves the follower catalog to an image and loads it again.
     */
    private static void assertSyncMvSurvivesReplayAndImageReload(String tableName, String mvName, boolean legacy,
            String insertValues, Callable<LakeRollupJob> createJob,
            BiConsumer<MaterializedIndexMeta, MaterializedIndexMeta> assertDefinition) throws Exception {
        GlobalStateMgr state = GlobalStateMgr.getCurrentState();
        LocalMetastore leaderMetastore = state.getLocalMetastore();
        MetadataMgr leaderMetadata = state.getMetadataMgr();
        UtFrameUtils.PseudoImage initialImage = new UtFrameUtils.PseudoImage();
        leaderMetastore.save(initialImage.getImageWriter());
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();

        LakeRollupJob job = createJob.call();
        runToFinished(job);
        OlapTable leaderTable = (OlapTable) leaderMetastore.getTable(DB, tableName);
        long indexId = leaderTable.getIndexMetaIdByName(mvName);
        MaterializedIndexMeta leaderIndex = leaderTable.getIndexMetaByMetaId(indexId);
        List<LakeRollupJob> entries = readJournaledEntries(job.getJobId());

        LocalMetastore followerMetastore = new LocalMetastore(state, null, null);
        SRMetaBlockReader baseReader = initialImage.getMetaBlockReader();
        followerMetastore.load(baseReader);
        baseReader.close();
        MaterializedViewHandler followerHandler = new MaterializedViewHandler();
        try {
            state.setLocalMetastore(followerMetastore);
            state.setMetadataMgr(new MetadataMgr(followerMetastore, state.getTemporaryTableMgr(),
                    state.getConnectorMgr(), state.getConnectorTblMetaInfoMgr()));
            for (LakeRollupJob entry : entries) {
                followerHandler.replayAlterJobV2(legacy ? toLegacyJournalEntry(entry, leaderIndex) : entry);
            }
            OlapTable followerTable = (OlapTable) followerMetastore.getTable(DB, tableName);
            MaterializedIndexMeta followerIndex = followerTable.getIndexMetaByMetaId(indexId);
            assertDefinition.accept(leaderIndex, followerIndex);
            Assertions.assertEquals(!legacy, followerIndex.getSyncMvRecord() != null);
            Assertions.assertEquals(MaterializedIndexMeta.SyncMvState.NORMAL, followerIndex.getSyncMvStatus().state());
            Assertions.assertNotNull(UtFrameUtils.getPlanAndFragment(connectContext,
                    "explain insert into " + tableName + " values " + insertValues).second);

            UtFrameUtils.PseudoImage finishedImage = new UtFrameUtils.PseudoImage();
            followerMetastore.save(finishedImage.getImageWriter());
            LocalMetastore reloadedMetastore = new LocalMetastore(state, null, null);
            SRMetaBlockReader finishedReader = finishedImage.getMetaBlockReader();
            reloadedMetastore.load(finishedReader);
            finishedReader.close();
            OlapTable reloadedTable = (OlapTable) reloadedMetastore.getTable(DB, tableName);
            reloadedTable.onReload();
            assertDefinition.accept(leaderIndex, reloadedTable.getIndexMetaByMetaId(indexId));
        } finally {
            state.setMetadataMgr(leaderMetadata);
            state.setLocalMetastore(leaderMetastore);
        }
    }

    private static void assertConcatDefinition(MaterializedIndexMeta expected, MaterializedIndexMeta actual) {
        String projection = ExprToSql.toSqlWithoutTbl(expected.getSchema().get(1).getDefineExpr());
        String filter = ExprToSql.toSqlWithoutTbl(expected.getWhereClause());
        Assertions.assertTrue(projection.contains("concat("), projection);
        Assertions.assertTrue(filter.contains("concat("), filter);
        assertSameDefinition(expected, actual);
    }

    private static void assertSameDefinition(MaterializedIndexMeta expected, MaterializedIndexMeta actual) {
        Assertions.assertNotNull(actual);
        Assertions.assertEquals(ExprToSql.toSqlWithoutTbl(expected.getSchema().get(1).getDefineExpr()),
                ExprToSql.toSqlWithoutTbl(actual.getSchema().get(1).getDefineExpr()));
        Assertions.assertEquals(ExprToSql.toSqlWithoutTbl(expected.getWhereClause()),
                ExprToSql.toSqlWithoutTbl(actual.getWhereClause()));
    }

    private static LakeRollupJob createConcatJob(String sql) throws Exception {
        long savedSqlMode = connectContext.getSessionVariable().getSqlMode();
        try {
            connectContext.getSessionVariable().setSqlMode(savedSqlMode | SqlModeHelper.MODE_PIPES_AS_CONCAT);
            return createJob(sql);
        } finally {
            connectContext.getSessionVariable().setSqlMode(savedSqlMode);
        }
    }

    // The entry as an FE journaled it before the definition record existed: the old definition object instead.
    private static LakeRollupJob toLegacyJournalEntry(LakeRollupJob entry, MaterializedIndexMeta mv) {
        JsonObject record = GsonUtils.GSON.toJsonTree(entry, AlterJobV2.class).getAsJsonObject();
        record.remove("syncMvRecord");
        JsonObject expressions = new JsonObject();
        JsonArray sources = new JsonArray();
        for (Column column : mv.getSchema()) {
            if (column.getDefineExpr() == null || column.getDefineExpr() instanceof SlotRef) {
                sources.add(column.getName());
            } else {
                expressions.addProperty(column.getName(), ExprToSql.toSqlWithoutTbl(column.getDefineExpr()));
            }
        }
        JsonObject definition = new JsonObject();
        definition.add("columnExprSql", expressions);
        definition.add("sourceColumnNames", sources);
        definition.addProperty("whereClauseSql", ExprToSql.toSqlWithoutTbl(mv.getWhereClause()));
        record.add("syncMvDefinition", definition);
        return (LakeRollupJob) GsonUtils.GSON.fromJson(record, AlterJobV2.class);
    }

    /**
     * A load that commits while the job builds the rollup takes a version below the one the job commits, so the
     * gtid that labels the job's version must be drawn after the load's: when the job reserves the version, and
     * journaled with the reservation so that a new leader publishes the same gtid. The WAITING_TXN entry carries
     * a gtid as well, so that an older FE resuming the job from it still publishes a positive one.
     */
    @Test
    public void testCommitVersionGtid() throws Exception {
        new MockUp<LakeRollupJob>() {
            @Mock
            public void sendAgentTask(AgentBatchTask batchTask) {
                batchTask.getAllTasks().forEach(t -> t.setFinished(true));
            }
        };
        List<TxnInfoPB> publishedTxns = new CopyOnWriteArrayList<>();
        List<Long> publishedVersions = new CopyOnWriteArrayList<>();
        new MockUp<Utils>() {
            @Mock
            public void publishVersion(List<Tablet> tablets, TxnInfoPB txnInfo, long baseVersion, long newVersion,
                                       ComputeResource computeResource, boolean useAggregatePublish,
                                       boolean isRetryPublish) {
                publishedTxns.add(txnInfo);
                publishedVersions.add(newVersion);
            }
        };
        ConcurrentLoad.holdPublishDaemon();
        starRocksAssert.withTable("CREATE TABLE base_table_gtid (k1 date, k2 int, k3 int) "
                + "DISTRIBUTED BY HASH(k2) BUCKETS 3 PROPERTIES('file_bundling' = 'false')");
        OlapTable baseTable = (OlapTable) db.getTable("base_table_gtid");
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        LakeRollupJob job = createJob("create materialized view mv_gtid as select k2, k1 from base_table_gtid order by k2;");

        job.runPendingJob();
        job.runWaitingTxnJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        TransactionState load = ConcurrentLoad.commit(db, baseTable);
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        ConcurrentLoad.makeVisible(db, load);
        runToFinished(job);

        long loadVersion = ConcurrentLoad.versionIn(load, baseTable,
                baseTable.getAllPhysicalPartitions().iterator().next().getId());
        Assertions.assertFalse(publishedTxns.isEmpty());
        Assertions.assertEquals(Set.of(loadVersion + 1), Set.copyOf(publishedVersions));
        // The rollup tablets and the base tablets advance to the same version under one gtid.
        Set<Long> publishedGtids = publishedTxns.stream().map(txn -> txn.gtid).collect(Collectors.toSet());
        Assertions.assertEquals(1, publishedGtids.size(), publishedGtids.toString());
        long commitGtid = publishedGtids.iterator().next();
        Assertions.assertTrue(load.getGlobalTransactionId() > 0);
        Assertions.assertTrue(commitGtid > load.getGlobalTransactionId(),
                "commit version gtid " + commitGtid + " is not after the gtid " + load.getGlobalTransactionId()
                        + " of the load committed below it");

        List<LakeRollupJob> entries = readJournaledEntries(job.getJobId());
        LakeRollupJob waitingTxnEntry = entries.stream()
                .filter(entry -> entry.getJobState() == AlterJobV2.JobState.WAITING_TXN).findFirst().orElseThrow();
        Assertions.assertTrue(waitingTxnEntry.commitGtid > 0);
        LakeRollupJob finishedRewritingEntry = entries.stream()
                .filter(entry -> entry.getJobState() == AlterJobV2.JobState.FINISHED_REWRITING)
                .findFirst().orElseThrow();
        Assertions.assertEquals(commitGtid, finishedRewritingEntry.commitGtid);
    }

    @Test
    public void testFailedAddRollupRemovesTabletsOfBuiltClauses() throws Exception {
        OlapTable baseTable = createBaseTable("base_table_add_rollup_fails");
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        long tabletCountBefore = invertedIndex.getTabletCount();

        // r1 is built (its shadow tablets are registered in the inverted index) before r2 fails.
        Exception e = Assertions.assertThrows(Exception.class, () -> starRocksAssert.alterTable(
                "ALTER TABLE base_table_add_rollup_fails ADD ROLLUP r1(k2, k1), r2(k2, no_such_col)"));
        Assertions.assertTrue(e.getMessage().contains("no_such_col"), e.getMessage());

        Assertions.assertEquals(tabletCountBefore, invertedIndex.getTabletCount());
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, baseTable.getState());
    }

    @Test
    public void testPublishRetrySetsIsRetryPublishPerPartition() throws Exception {
        createBaseTable("base_table_publish_retry");
        LakeRollupJob job = createJob("create materialized view mv_publish_retry as "
                + "select k2, k1 from base_table_publish_retry order by k2;");
        new MockUp<LakeRollupJob>() {
            @Mock
            public void sendAgentTask(AgentBatchTask batchTask) {
                batchTask.getAllTasks().forEach(t -> t.setFinished(true));
            }
        };
        job.runPendingJob();
        job.runWaitingTxnJob();
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());

        // The table has two partitions. The first attempt fails on the first partition's request, so the second
        // partition is never sent: the next attempt is a retry for the first partition only.
        List<Boolean> flags = new ArrayList<>();
        AtomicBoolean failSend = new AtomicBoolean(true);
        new MockUp<Utils>() {
            @Mock
            public void createSubRequestForAggregatePublish(List<com.starrocks.catalog.Tablet> tablets,
                    List<com.starrocks.proto.TxnInfoPB> txnInfos, long baseVersion, long newVersion,
                    Map<com.starrocks.system.ComputeNode, List<Long>> nodeToTablets, ComputeResource computeResource,
                    AggregatePublishVersionRequest request, boolean preferSharedInitialMetadata,
                    boolean isRetryPublish) {
                flags.add(isRetryPublish);
            }

            @Mock
            public void sendAggregatePublishVersionRequest(AggregatePublishVersionRequest request,
                    long baseVersion, ComputeResource computeResource,
                    Map<Long, Double> compactionScores,
                    Map<Long, com.starrocks.proto.TabletStatPB> tabletStats,
                    java.util.List<com.starrocks.proto.VectorIndexBuildInfoPB> vectorIndexBuildInfos) {
                if (failSend.getAndSet(false)) {
                    throw new RuntimeException("injected publish failure");
                }
            }
        };
        Assertions.assertFalse(job.lakePublishVersion());
        Assertions.assertTrue(job.lakePublishVersion());
        // Rollup tablets then origin tablets of each partition.
        Assertions.assertEquals(List.of(false, false, true, true, false, false), flags);
    }

    @Test
    public void testFinishInvalidatesPlansBeforeExposingTheRollup() throws Exception {
        completeTasksAndPublishOnSend();
        OlapTable baseTable = createBaseTable("base_table_invalidate_before_flip");
        LakeRollupJob job = createJob("create materialized view mv_invalidate_before_flip as "
                + "select k2, k1 from base_table_invalidate_before_flip order by k2;");
        job.runPendingJob();
        job.runWaitingTxnJob();
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());

        // A lock-free plan reads the versions its table copy recorded and the layout later: the invalidation has to be
        // in place when each rollup index is exposed, not only once the flip is done.
        long beforeFlip = baseTable.lastSchemaUpdateTime.get();
        List<Long> invalidationAtExposure = new CopyOnWriteArrayList<>();
        new MockUp<PhysicalPartition>() {
            @Mock
            public boolean visualiseShadowIndex(Invocation invocation, long shadowIndexId, boolean isBaseIndex) {
                invalidationAtExposure.add(baseTable.lastSchemaUpdateTime.get());
                return invocation.proceed(shadowIndexId, isBaseIndex);
            }
        };
        long deadlineMs = System.currentTimeMillis() + 60_000L;
        while (job.getJobState() != AlterJobV2.JobState.FINISHED) {
            Assertions.assertTrue(System.currentTimeMillis() < deadlineMs, "job is still " + job.getJobState());
            job.runFinishedRewritingJob();
            Thread.sleep(100);
        }

        Assertions.assertFalse(invalidationAtExposure.isEmpty(), "the flip exposed no rollup index");
        Assertions.assertTrue(invalidationAtExposure.stream().allMatch(time -> time > beforeFlip),
                "plans must be invalidated before the rollup index is exposed (before=" + beforeFlip
                        + ", at exposure=" + invalidationAtExposure + ")");
    }

    private static OlapTable createBaseTable(String tableName) throws Exception {
        starRocksAssert.withTable("CREATE TABLE " + tableName + "\n" +
                "(\n" +
                "    k1 date,\n" +
                "    k2 int,\n" +
                "    k3 int\n" +
                ")\n" +
                "PARTITION BY RANGE(k1)\n" +
                "(\n" +
                "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                "PROPERTIES(\n" +
                "    \"file_bundling\" = \"true\"\n" +
                ");");
        return (OlapTable) db.getTable(tableName);
    }

    /**
     * Marks every rollup task finished as soon as it is sent, and lets the publish succeed without reaching a node.
     */
    private static void completeTasksAndPublishOnSend() {
        new MockUp<LakeRollupJob>() {
            @Mock
            public void sendAgentTask(AgentBatchTask batchTask) {
                batchTask.getAllTasks().forEach(t -> t.setFinished(true));
            }
        };
        new MockUp<Utils>() {
            @Mock
            public static void sendAggregatePublishVersionRequest(AggregatePublishVersionRequest request,
                    long baseVersion, ComputeResource computeResource,
                    Map<Long, Double> compactionScores,
                    Map<Long, com.starrocks.proto.TabletStatPB> tabletStats,
                    java.util.List<com.starrocks.proto.VectorIndexBuildInfoPB> vectorIndexBuildInfos) {
            }
        };
    }

    @ParameterizedTest
    @CsvSource(value = {
            "add; id, id + 1 v;",
            "length; id, length(txt) v;",
            "bitmap; id, bitmap_union(to_bitmap(x)) v; GROUP BY id",
            "hll; id, hll_union(hll_hash(x)) v; GROUP BY id",
            "slot; id, x;",
            "predicate; id, txt; WHERE txt || 'x' = 'ax'",
            "pending; id, length(txt) v;"
    }, delimiter = ';')
    public void testJournalReplayAnalyzesSyncMv(String name, String projection, String groupBy) throws Exception {
        completeTasksAndPublishOnSend();
        long sqlMode = connectContext.getSessionVariable().getSqlMode();
        RollupJobV2Test.assertSyncMvReplay(starRocksAssert, name, projection, groupBy);
        Assertions.assertEquals(sqlMode, connectContext.getSessionVariable().getSqlMode());
    }

    private static void runToFinished(AlterJobV2 job) throws Exception {
        long deadlineMs = System.currentTimeMillis() + 60_000L;
        while (!job.isDone()) {
            Assertions.assertTrue(System.currentTimeMillis() < deadlineMs, "job is still " + job.getJobState());
            job.run();
            Thread.sleep(100);
        }
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, job.getJobState(), job.errMsg);
    }

    /**
     * Reads the journal entries of the job, from the one that submitted it to the one of its final state.
     */
    private static List<LakeRollupJob> readJournaledEntries(long jobId) throws Exception {
        List<LakeRollupJob> entries = new ArrayList<>();
        AlterJobV2 entry;
        do {
            entry = (AlterJobV2) UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_ALTER_JOB_V2);
            Assertions.assertEquals(jobId, entry.getJobId());
            entries.add((LakeRollupJob) entry);
        } while (!entry.isDone());
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, entries.get(0).getJobState());
        return entries;
    }

    private static void assertPruned(LakeRollupJob job) {
        Assertions.assertTrue(job.physicalPartitionIdToRollupIndex.isEmpty());
        Assertions.assertTrue(job.physicalPartitionIdToBaseRollupTabletIdMap.isEmpty());
        Assertions.assertEquals(0, job.rollupBatchTask.getTaskNum());
    }
}
