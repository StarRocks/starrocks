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

import com.google.common.collect.Table;
import com.staros.client.StarClientException;
import com.staros.proto.FilePathInfo;
import com.staros.proto.ShardInfo;
import com.staros.proto.StarStatus;
import com.staros.proto.StatusCode;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MvId;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.TableProperty;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.ListComparator;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.concurrent.MarkedCountDownLatch;
import com.starrocks.lake.LakeTable;
import com.starrocks.lake.LakeTableHelper;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.lake.Utils;
import com.starrocks.mv.MVRepairHandler;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.proto.TxnInfoPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DDLStmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.analyzer.AstToStringBuilder;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.CreateDbStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.ModifyTablePropertiesClause;
import com.starrocks.task.TabletMetadataUpdateAgentTask;
import com.starrocks.task.TabletMetadataUpdateAgentTaskFactory;
import com.starrocks.thrift.TCompactionStrategy;
import com.starrocks.thrift.TPersistentIndexType;
import com.starrocks.thrift.TTabletMetaInfo;
import com.starrocks.thrift.TTabletMetaType;
import com.starrocks.thrift.TTabletType;
import com.starrocks.thrift.TUpdateTabletMetaInfoReq;
import com.starrocks.transaction.TransactionState;
import com.starrocks.utframe.MockedWarehouseManager;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

public class LakeTableAlterMetaJobTest {
    private static final String DB_NAME = "test";
    private static Database db;
    private static ConnectContext connectContext;
    private LakeTable table;
    private LakeTableAlterMetaJob job;

    public LakeTableAlterMetaJobTest() {
    }

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        connectContext = UtFrameUtils.createDefaultCtx();
        UtFrameUtils.setUpForPersistTest();
    }

    @BeforeEach
    public void setUp() throws Exception {
        // Only the tests that read the journal drain the follower queue, so start every test from an empty one.
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        String createDbStmtStr = "create database " + DB_NAME;
        CreateDbStmt createDbStmt = (CreateDbStmt) UtFrameUtils.parseStmtWithNewParser(createDbStmtStr, connectContext);
        GlobalStateMgr.getCurrentState().getLocalMetastore().createDb(createDbStmt.getFullDbName());
        connectContext.setDatabase(DB_NAME);
        db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);

        table = createTable(connectContext,
                    "CREATE TABLE t0(c0 INT) PRIMARY KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1 " +
                                "PROPERTIES('enable_persistent_index'='true')");
        Assertions.assertTrue(table.enablePersistentIndex());
        job = new LakeTableAlterMetaJob(GlobalStateMgr.getCurrentState().getNextId(), db.getId(), table.getId(),
                    table.getName(), 60 * 1000, TTabletMetaType.ENABLE_PERSISTENT_INDEX, true, "CLOUD_NATIVE");
    }

    @AfterEach
    public void tearDown() throws DdlException, MetaNotFoundException {
        db.dropTable(table.getName());
        try {
            GlobalStateMgr.getCurrentState().getLocalMetastore().dropDb(connectContext, DB_NAME, true);
        } catch (MetaNotFoundException ignored) {
        }
    }

    private static LakeTable createTable(ConnectContext connectContext, String sql) throws Exception {
        CreateTableStmt createTableStmt = (CreateTableStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        GlobalStateMgr.getCurrentState().getLocalMetastore().createTable(createTableStmt);
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(createTableStmt.getDbName());
        return (LakeTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), createTableStmt.getTableName());
    }

    @Test
    public void testPublishRetrySetsIsRetryPublish() throws Exception {
        job.runPendingJob();
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());

        // The first attempt fails; the second one is a retry. Both publish paths are intercepted, whichever the
        // table's file_bundling selects.
        List<Boolean> flags = new ArrayList<>();
        java.util.concurrent.atomic.AtomicBoolean fail = new java.util.concurrent.atomic.AtomicBoolean(true);
        new MockUp<Utils>() {
            @Mock
            public void publishVersion(List<Tablet> tablets, TxnInfoPB txnInfo, long baseVersion, long newVersion,
                                       com.starrocks.warehouse.cngroup.ComputeResource computeResource,
                                       boolean useAggregatePublish, boolean isRetryPublish) {
                flags.add(isRetryPublish);
                if (fail.getAndSet(false)) {
                    throw new RuntimeException("injected publish failure");
                }
            }

            @Mock
            public void aggregatePublishVersion(List<Tablet> tablets, List<TxnInfoPB> txnInfos, long baseVersion,
                                                long newVersion, Map<Long, Double> compactionScores,
                                                Map<Long, com.starrocks.catalog.TabletRange> tabletRanges,
                                                Map<com.starrocks.system.ComputeNode, List<Long>> nodeToTablets,
                                                com.starrocks.warehouse.cngroup.ComputeResource computeResource,
                                                Map<Long, com.starrocks.proto.TabletStatPB> tabletStats,
                                                List<com.starrocks.proto.VectorIndexBuildInfoPB> vectorIndexBuildInfos,
                                                boolean preferSharedInitialMetadata, boolean isRetryPublish) {
                publishVersion(tablets, txnInfos.get(0), baseVersion, newVersion, computeResource, true,
                        isRetryPublish);
            }
        };
        Assertions.assertFalse(job.lakePublishVersion());
        Assertions.assertTrue(job.lakePublishVersion());
        Assertions.assertEquals(List.of(false, true), flags);
    }

    @Test
    public void testPublishAfterPartialForceNoOpPublishIsNotRetry() throws Exception {
        job.runPendingJob();
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());

        // A normal publish is sent and fails, then a FORCE cancel's no-op publish fails too, leaving the job in
        // FINISHED_REWRITING. The no-op publish may have written the commit version with the job's gtid, so the
        // normal publish that resumes must not be a retry: it would take that version for the alter's own.
        List<Boolean> normalFlags = new ArrayList<>();
        new MockUp<Utils>() {
            @Mock
            public void publishVersion(List<Tablet> tablets, TxnInfoPB txnInfo, long baseVersion, long newVersion,
                                       com.starrocks.warehouse.cngroup.ComputeResource computeResource,
                                       boolean useAggregatePublish, boolean isRetryPublish) {
                if (Boolean.TRUE.equals(txnInfo.noOpPublish)) {
                    throw new RuntimeException("injected no-op publish failure");
                }
                normalFlags.add(isRetryPublish);
                if (normalFlags.size() == 1) {
                    throw new RuntimeException("injected publish failure");
                }
            }

            @Mock
            public void aggregatePublishVersion(List<Tablet> tablets, List<TxnInfoPB> txnInfos, long baseVersion,
                                                long newVersion, Map<Long, Double> compactionScores,
                                                Map<Long, com.starrocks.catalog.TabletRange> tabletRanges,
                                                Map<com.starrocks.system.ComputeNode, List<Long>> nodeToTablets,
                                                com.starrocks.warehouse.cngroup.ComputeResource computeResource,
                                                Map<Long, com.starrocks.proto.TabletStatPB> tabletStats,
                                                List<com.starrocks.proto.VectorIndexBuildInfoPB> vectorIndexBuildInfos,
                                                boolean preferSharedInitialMetadata, boolean isRetryPublish) {
                publishVersion(tablets, txnInfos.get(0), baseVersion, newVersion, computeResource, true,
                        isRetryPublish);
            }
        };
        Assertions.assertFalse(job.lakePublishVersion());
        Assertions.assertFalse(job.cancel("force cancel", /*force=*/ true));
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        Assertions.assertTrue(job.lakePublishVersion());
        Assertions.assertEquals(List.of(false, false), normalFlags);
    }

    // Intercepts both publish paths: the no-op publish fails until noOpFails is cleared, and a normal publish
    // succeeds, as it does on BE when it finds the version the no-op publish wrote in the metacache.
    private static void mockPublishWithFailingNoOp(java.util.concurrent.atomic.AtomicBoolean noOpFails,
                                                   java.util.concurrent.atomic.AtomicInteger normalPublishes,
                                                   java.util.concurrent.CountDownLatch normalPublishGate) {
        new MockUp<Utils>() {
            @Mock
            public void publishVersion(List<Tablet> tablets, TxnInfoPB txnInfo, long baseVersion, long newVersion,
                                       com.starrocks.warehouse.cngroup.ComputeResource computeResource,
                                       boolean useAggregatePublish, boolean isRetryPublish) throws Exception {
                if (Boolean.TRUE.equals(txnInfo.noOpPublish)) {
                    if (noOpFails.get()) {
                        throw new RuntimeException("injected no-op publish failure");
                    }
                    return;
                }
                normalPublishes.incrementAndGet();
                normalPublishGate.await();
            }

            @Mock
            public void aggregatePublishVersion(List<Tablet> tablets, List<TxnInfoPB> txnInfos, long baseVersion,
                                                long newVersion, Map<Long, Double> compactionScores,
                                                Map<Long, com.starrocks.catalog.TabletRange> tabletRanges,
                                                Map<com.starrocks.system.ComputeNode, List<Long>> nodeToTablets,
                                                com.starrocks.warehouse.cngroup.ComputeResource computeResource,
                                                Map<Long, com.starrocks.proto.TabletStatPB> tabletStats,
                                                List<com.starrocks.proto.VectorIndexBuildInfoPB> vectorIndexBuildInfos,
                                                boolean preferSharedInitialMetadata, boolean isRetryPublish)
                    throws Exception {
                publishVersion(tablets, txnInfos.get(0), baseVersion, newVersion, computeResource, true,
                        isRetryPublish);
            }
        };
    }

    // Runs the FINISHED_REWRITING step until its publish, if it sends one, has finished and been consumed.
    private void runFinishedRewritingJobToCompletion() throws Exception {
        for (int i = 0; i < 3 && job.getJobState() == AlterJobV2.JobState.FINISHED_REWRITING; i++) {
            job.runFinishedRewritingJob();
            if (job.publishVersionFuture != null) {
                job.publishVersionFuture.get();
            }
        }
    }

    @Test
    public void testNoNormalPublishAfterPartialForceNoOpPublish() throws Exception {
        job.runPendingJob();
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());

        java.util.concurrent.atomic.AtomicBoolean noOpFails = new java.util.concurrent.atomic.AtomicBoolean(true);
        java.util.concurrent.atomic.AtomicInteger normalPublishes = new java.util.concurrent.atomic.AtomicInteger();
        mockPublishWithFailingNoOp(noOpFails, normalPublishes, new java.util.concurrent.CountDownLatch(0));

        // The no-op publish fails part way, so the job stays in FINISHED_REWRITING. A normal publish would succeed on
        // the versions the no-op publish wrote and finish the job without the alter, so none may be sent.
        Assertions.assertFalse(job.cancel("force cancel", /*force=*/ true));
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        runFinishedRewritingJobToCompletion();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        Assertions.assertEquals(0, normalPublishes.get());

        // Only a FORCE cancel retry finishes the job.
        noOpFails.set(false);
        Assertions.assertTrue(job.cancel("force cancel", /*force=*/ true));
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        Assertions.assertTrue(job.isForceSkippedAtCommitted());
        Assertions.assertEquals(0, normalPublishes.get());
    }

    @Test
    public void testInFlightNormalPublishDroppedAfterPartialForceNoOpPublish() throws Exception {
        job.runPendingJob();
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());

        java.util.concurrent.atomic.AtomicBoolean noOpFails = new java.util.concurrent.atomic.AtomicBoolean(true);
        java.util.concurrent.atomic.AtomicInteger normalPublishes = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.CountDownLatch gate = new java.util.concurrent.CountDownLatch(1);
        mockPublishWithFailingNoOp(noOpFails, normalPublishes, gate);

        // A normal publish is running when the FORCE cancel's no-op publish fails part way. The normal publish then
        // succeeds, possibly on a version the no-op publish wrote, so its result must not finish the job.
        job.runFinishedRewritingJob();
        Assertions.assertNotNull(job.publishVersionFuture);
        Assertions.assertFalse(job.cancel("force cancel", /*force=*/ true));
        gate.countDown();
        Assertions.assertTrue(job.publishVersionFuture.get());
        runFinishedRewritingJobToCompletion();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        Assertions.assertEquals(1, normalPublishes.get());

        noOpFails.set(false);
        Assertions.assertTrue(job.cancel("force cancel", /*force=*/ true));
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
    }

    @Test
    public void testJobState() throws Exception {
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, job.getJobState());
        job.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        Assertions.assertNotEquals(-1L, job.getTransactionId().orElse(-1L).longValue());
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        while (job.getJobState() != AlterJobV2.JobState.FINISHED) {
            job.runFinishedRewritingJob();
            Thread.sleep(100);
        }
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, job.getJobState());

        Assertions.assertTrue(table.enablePersistentIndex());
    }

    @Test
    public void testForceCancelAtFinishedRewriting() throws Exception {
        // Phase 2: CANCEL ALTER TABLE ... FORCE must bypass the FINISHED_REWRITING
        // guard. Lake AlterMeta has no shadow tablets to clean up — pure state
        // transition + persisted edit log.
        //
        // Stub the no-op publish RPC so this unit test does not need a live
        // BE. Production force-cancel sends publish_version(no_op=true) to
        // advance the partition version chain past the cancelled alter; the
        // BE-side short-circuit behaviour is exercised by integration tests.
        new MockUp<LakeTableAlterMetaJobBase>() {
            @Mock
            public boolean lakePublishVersionWithSkip(String reason) {
                return true;
            }
        };
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, job.getJobState());
        job.runPendingJob();
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());

        // Non-force cancel is a no-op in FINISHED_REWRITING (existing behavior).
        Assertions.assertFalse(job.cancel("non-force-cancel"));
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        Assertions.assertFalse(job.isForceSkippedAtCommitted());

        // Capture each partition's commitVersion as (VisibleVersion + 1).
        Map<Long, Long> expectedCommitVersion = new HashMap<>();
        for (PhysicalPartition pp : table.getPhysicalPartitions()) {
            expectedCommitVersion.put(pp.getId(), pp.getVisibleVersion() + 1);
        }

        // Force cancel succeeds; catalog reverts so the alter property does NOT
        // take effect (operator opted-in to discard the half-applied change).
        Assertions.assertTrue(job.cancel("force-cancel-from-stuck-publish", /*force=*/ true));
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        Assertions.assertTrue(job.isForceSkippedAtCommitted(),
                "forceSkippedAtCommitted must record the force-cancel for audit");
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());

        // copyForPersist must propagate the marker so the edit log records it.
        AlterJobV2 persistCopy = job.copyForPersist();
        Assertions.assertTrue(persistCopy.isForceSkippedAtCommitted(),
                "copyForPersist must propagate forceSkippedAtCommitted");

        // Replay regression: simulate FE recovering from a pre-cancel image
        // by replaying the persisted CANCELLED entry onto a SEPARATE in-memory
        // job that still looks pre-cancel (state=FINISHED_REWRITING, marker
        // cleared, VisibleVersion reset to commitVersion-1). The copy-block in
        // replay() must propagate forceSkippedAtCommitted from the persisted
        // entry onto `this` before the CANCELLED branch reads it — otherwise
        // the version bump is silently skipped and FE stays stuck at
        // commitVersion-1 against BE metadata already advanced by the no-op
        // publish. (staleInMemory must NOT be the same object as persistCopy,
        // else replay's `this != other` copy-block is skipped.)
        LakeTableAlterMetaJob staleInMemory = (LakeTableAlterMetaJob) job.copyForPersist();
        staleInMemory.forceSkippedAtCommitted = false;
        staleInMemory.setJobState(AlterJobV2.JobState.FINISHED_REWRITING);
        for (PhysicalPartition pp : table.getPhysicalPartitions()) {
            pp.setVisibleVersion(expectedCommitVersion.get(pp.getId()) - 1, 0);
        }
        staleInMemory.replay(persistCopy);
        Assertions.assertTrue(staleInMemory.isForceSkippedAtCommitted(),
                "replay must copy forceSkippedAtCommitted from the persisted entry");
        for (PhysicalPartition pp : table.getPhysicalPartitions()) {
            Assertions.assertEquals(expectedCommitVersion.get(pp.getId()).longValue(),
                    pp.getVisibleVersion(),
                    "replay must bump VisibleVersion to commitVersion when forceSkippedAtCommitted=true");
        }
    }

    @Test
    public void testForceCancelRefusedUntilEarlierLoadIsVisible() throws Exception {
        // A load committed at C-1 and not yet finished on FE (it may already be published on BE), then the job
        // reserved C. The force cancel must be refused before any no-op publish: otherwise the FE visible bump
        // to C is skipped and C never becomes visible. Once the load is visible the force cancel goes through.
        AtomicInteger noOpPublishes = new AtomicInteger();
        new MockUp<LakeTableAlterMetaJobBase>() {
            @Mock
            public boolean lakePublishVersionWithSkip(String reason) {
                noOpPublishes.incrementAndGet();
                return true;
            }
        };
        job.runPendingJob();
        PhysicalPartition partition = table.getPhysicalPartitions().iterator().next();
        long loadVersion = partition.getNextVersion();
        partition.setNextVersion(loadVersion + 1);
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        long commitVersion = loadVersion + 1;
        Assertions.assertEquals(commitVersion + 1, partition.getNextVersion());
        Assertions.assertEquals(commitVersion - 2, partition.getVisibleVersion());

        Assertions.assertFalse(job.cancel("force cancel", /*force=*/ true));
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        Assertions.assertFalse(job.isForceSkippedAtCommitted());
        Assertions.assertEquals(0, noOpPublishes.get());

        // The load finishes.
        partition.setVisibleVersion(loadVersion, System.currentTimeMillis());
        Assertions.assertTrue(job.cancel("force cancel", /*force=*/ true));
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        Assertions.assertEquals(1, noOpPublishes.get());
        Assertions.assertEquals(commitVersion, partition.getVisibleVersion());
    }

    @Test
    public void testLakePublishVersionWithSkipSingleDispatch() throws Exception {
        // Current (pre-alter) format is per-tablet (file_bundling=false), so the
        // no-op publish must use the per-tablet (non-aggregate) publish_version
        // path — dispatch keys off the table's CURRENT format, not the alter's
        // target.
        LakeTable single = createTable(connectContext,
                "CREATE TABLE t_single(c0 INT) PRIMARY KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1 "
                        + "PROPERTIES('enable_persistent_index'='true', 'file_bundling'='false')");
        LakeTableAlterMetaJob job = new LakeTableAlterMetaJob(GlobalStateMgr.getCurrentState().getNextId(),
                db.getId(), single.getId(), single.getName(), 60 * 1000, TTabletMetaType.ENABLE_PERSISTENT_INDEX,
                true, "CLOUD_NATIVE");
        runForceCancelNoOpPublishBody(job, /*expectAggregate=*/ false);
    }

    @Test
    public void testLakePublishVersionWithSkipAggregateDispatch() throws Exception {
        // Current (pre-alter) format is bundled (file_bundling=true), so the
        // no-op publish must use the aggregate publish_version path (BE expects
        // one bundle file per partition) — again keyed off the table's CURRENT
        // format.
        LakeTable bundled = createTable(connectContext,
                "CREATE TABLE t_bundled(c0 INT) PRIMARY KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1 "
                        + "PROPERTIES('enable_persistent_index'='true', 'file_bundling'='true')");
        LakeTableAlterMetaJob job = new LakeTableAlterMetaJob(GlobalStateMgr.getCurrentState().getNextId(),
                db.getId(), bundled.getId(), bundled.getName(), 60 * 1000, TTabletMetaType.ENABLE_PERSISTENT_INDEX,
                true, "CLOUD_NATIVE");
        runForceCancelNoOpPublishBody(job, /*expectAggregate=*/ true);
    }

    @Test
    public void testForceCancelFileBundlingAlterDoesNotSetMetadataSwitchVersion() throws Exception {
        // Regression for the leader/replay divergence: force-cancelling a
        // file_bundling alter must NOT record a metadataSwitchVersion. The alter
        // is discarded (no-op publish writes V-1 content as V), so no format
        // switch happened at commitVersion; recording one would diverge from the
        // replay path (which never sets it) and needlessly pin vacuum's retain
        // version.
        LakeTable bundled = createTable(connectContext,
                "CREATE TABLE t_switch(c0 INT) PRIMARY KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1 "
                        + "PROPERTIES('enable_persistent_index'='true', 'file_bundling'='false')");
        // ENABLE_FILE_BUNDLING alter (enable): updateVisibleVersion's old code
        // would have set metadataSwitchVersion for exactly this metaType.
        LakeTableAlterMetaJob job = new LakeTableAlterMetaJob(GlobalStateMgr.getCurrentState().getNextId(),
                db.getId(), bundled.getId(), bundled.getName(), 60 * 1000, TTabletMetaType.ENABLE_FILE_BUNDLING,
                true, "CLOUD_NATIVE", /*enableFileBundling=*/ true, "DEFAULT");
        new MockUp<Utils>() {
            @Mock
            public void publishVersion(List<Tablet> tablets, TxnInfoPB txnInfo, long baseVersion,
                                       long newVersion, com.starrocks.warehouse.cngroup.ComputeResource computeResource,
                                       boolean useAggregatePublish, boolean isRetryPublish) {
            }
        };
        job.runPendingJob();
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());

        Assertions.assertTrue(job.cancel("force-cancel-switch-version", /*force=*/ true));
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        for (PhysicalPartition pp : bundled.getPhysicalPartitions()) {
            Assertions.assertEquals(0L, pp.getMetadataSwitchVersion(),
                    "force-cancel must not record a metadataSwitchVersion");
        }
    }

    // Runs the REAL lakePublishVersionWithSkip body (the other force-cancel
    // tests stub it out) by intercepting Utils.publishVersion, and asserts the
    // helper builds a TxnInfoPB with noOpPublish=true and dispatches via the
    // expected single-vs-aggregate path so BE's transactions.cpp short-circuit
    // fires and writes V-1 content as V.
    private void runForceCancelNoOpPublishBody(LakeTableAlterMetaJob localJob, boolean expectAggregate)
            throws Exception {
        java.util.concurrent.atomic.AtomicInteger publishCalls = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicBoolean lastNoOp = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.concurrent.atomic.AtomicBoolean lastAggregate = new java.util.concurrent.atomic.AtomicBoolean();
        new MockUp<Utils>() {
            @Mock
            public void publishVersion(List<Tablet> tablets, TxnInfoPB txnInfo, long baseVersion,
                                       long newVersion, com.starrocks.warehouse.cngroup.ComputeResource computeResource,
                                       boolean useAggregatePublish, boolean isRetryPublish) {
                publishCalls.incrementAndGet();
                lastNoOp.set(txnInfo.noOpPublish);
                lastAggregate.set(useAggregatePublish);
            }
        };

        localJob.runPendingJob();
        localJob.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, localJob.getJobState());

        Assertions.assertTrue(localJob.cancel("force-cancel-meta-publish-body", /*force=*/ true));
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, localJob.getJobState());
        Assertions.assertTrue(publishCalls.get() > 0,
                "lakePublishVersionWithSkip must invoke Utils.publishVersion at least once");
        Assertions.assertTrue(lastNoOp.get(),
                "TxnInfoPB.noOpPublish must be set so BE short-circuits the txn-log apply");
        Assertions.assertEquals(expectAggregate, lastAggregate.get(),
                "no-op publish must follow the expected single-vs-aggregate dispatch");
        Assertions.assertTrue(localJob.isForceSkippedAtCommitted(),
                "marker must be set after the no-op publish actually ran");
    }

    @Test
    public void testJobStateEnableFileBundling() throws Exception {
        LakeTable table1 = createTable(connectContext,
                    "CREATE TABLE t1(c0 INT) PRIMARY KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1 " +
                                "PROPERTIES('enable_persistent_index'='true', " + 
                                "'file_bundling'='true')");
        LakeTableAlterMetaJob job1 = new LakeTableAlterMetaJob(GlobalStateMgr.getCurrentState().getNextId(), db.getId(), 
                        table1.getId(), table1.getName(), 60 * 1000, TTabletMetaType.ENABLE_PERSISTENT_INDEX, true, 
                        "CLOUD_NATIVE");

        Assertions.assertEquals(AlterJobV2.JobState.PENDING, job1.getJobState());
        job1.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job1.getJobState());
        Assertions.assertNotEquals(-1L, job1.getTransactionId().orElse(-1L).longValue());
        job1.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job1.getJobState());
        while (job1.getJobState() != AlterJobV2.JobState.FINISHED) {
            job1.runFinishedRewritingJob();
            Thread.sleep(100);
        }
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, job1.getJobState());

        Assertions.assertTrue(table1.enablePersistentIndex());
    }

    @Test
    public void testSetEnablePersistentWithoutType() throws Exception {
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, job.getJobState());
        job.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        Assertions.assertNotEquals(-1L, job.getTransactionId().orElse(-1L).longValue());
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        while (job.getJobState() != AlterJobV2.JobState.FINISHED) {
            job.runFinishedRewritingJob();
            Thread.sleep(100);
        }
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, job.getJobState());
        Assertions.assertTrue(table.enablePersistentIndex());
        // check persistent index type been set
        Assertions.assertTrue(table.getPersistentIndexType() == (Config.enable_cloud_native_persistent_index_by_default
                ? TPersistentIndexType.CLOUD_NATIVE : TPersistentIndexType.LOCAL));
    }

    @Test
    public void testSetEnablePersistentWithLocalindex() throws Exception {
        LakeTableAlterMetaJob job2 = new LakeTableAlterMetaJob(GlobalStateMgr.getCurrentState().getNextId(),
                    db.getId(), table.getId(), table.getName(), 60 * 1000,
                    TTabletMetaType.ENABLE_PERSISTENT_INDEX, true, "LOCAL");
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, job2.getJobState());
        job2.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job2.getJobState());
        Assertions.assertNotEquals(-1L, job2.getTransactionId().orElse(-1L).longValue());
        job2.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job2.getJobState());
        while (job2.getJobState() != AlterJobV2.JobState.FINISHED) {
            job2.runFinishedRewritingJob();
            Thread.sleep(100);
        }
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, job2.getJobState());
        Assertions.assertTrue(table.enablePersistentIndex());
        // check persistent index type been set
        Assertions.assertTrue(table.getPersistentIndexType() == TPersistentIndexType.LOCAL);
    }

    @Test
    public void testSetDisblePersistentIndex() throws Exception {
        LakeTable table2 = createTable(connectContext,
                    "CREATE TABLE t1(c0 INT) PRIMARY KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1 " +
                                "PROPERTIES('enable_persistent_index'='true')");
        // Simulate a legacy LOCAL persistent index table: creating one with LOCAL is no longer
        // allowed, but existing tables must still be handled by the alter-meta job path.
        table2.setPersistentIndexType(TPersistentIndexType.LOCAL);
        LakeTableAlterMetaJob job2 = new LakeTableAlterMetaJob(GlobalStateMgr.getCurrentState().getNextId(),
                    db.getId(), table2.getId(), table2.getName(), 60 * 1000,
                    TTabletMetaType.ENABLE_PERSISTENT_INDEX, false, "LOCAL");
        Assertions.assertTrue(table2.enablePersistentIndex());
        Assertions.assertTrue(table2.getPersistentIndexType() == TPersistentIndexType.LOCAL);
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, job2.getJobState());
        job2.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job2.getJobState());
        Assertions.assertNotEquals(-1L, job2.getTransactionId().orElse(-1L).longValue());
        job2.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job2.getJobState());
        while (job2.getJobState() != AlterJobV2.JobState.FINISHED) {
            job2.runFinishedRewritingJob();
            Thread.sleep(100);
        }
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, job2.getJobState());
        Assertions.assertFalse(table2.enablePersistentIndex());

        db.dropTable(table2.getName());
    }

    @Test
    public void testUpdatePartitonMetaFailed() {
        MockedWarehouseManager mockedWarehouseManager = new MockedWarehouseManager();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return mockedWarehouseManager;
            }
        };
        mockedWarehouseManager.setComputeNodeId(null);
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, job.getJobState());
        job.run();
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        System.err.println(job.errMsg);
        Assertions.assertTrue(job.errMsg.contains("no alive node"));
    }

    @Test
    public void testCancelPendingJob() {
        job.cancel("cancel test");
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
    }

    @Test
    public void testDropTable01() {
        db.dropTable(table.getId());
        job.run();
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
    }

    @Test
    public void testDropDb01() throws DdlException, MetaNotFoundException {
        GlobalStateMgr.getCurrentState().getLocalMetastore().dropDb(connectContext, db.getFullName(), true);
        job.run();
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
    }

    @Test
    public void testDropTable02() throws AlterCancelException {
        job.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());

        db.dropTable(table.getId());
        job.run();
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
    }

    @Test
    public void testDropDb02() throws DdlException, MetaNotFoundException {
        job.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());

        GlobalStateMgr.getCurrentState().getLocalMetastore().dropDb(connectContext, db.getFullName(), true);
        job.run();
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
    }

    @Test
    public void testDropTable03() throws AlterCancelException {
        job.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());

        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());

        db.dropTable(table.getId());
        job.run();
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
    }

    @Test
    public void testDropDb03() throws DdlException, MetaNotFoundException {
        job.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());

        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());

        GlobalStateMgr.getCurrentState().getLocalMetastore().dropDb(connectContext, db.getFullName(), true);
        job.run();
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
    }

    @Test
    public void testReplay() throws Exception {
        job.run();
        while (job.getJobState() != AlterJobV2.JobState.FINISHED) {
            job.run();
            Thread.sleep(100);
        }
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, job.getJobState());
        // The done job no longer keeps its partition indexes, so replay the FINISHED entry it journaled.
        LakeTableAlterMetaJob finishedEntry = lastJournaledEntry(job.getJobId());
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, finishedEntry.getJobState());

        LakeTableAlterMetaJob replayAlterMetaJob = new LakeTableAlterMetaJob(job.jobId,
                    job.dbId, job.tableId, job.tableName,
                    job.timeoutMs, TTabletMetaType.ENABLE_PERSISTENT_INDEX, true, "CLOUD_NATIVE");

        Table<Long, Long, MaterializedIndex> partitionIndexMap = finishedEntry.getPartitionIndexMap();
        Map<Long, Long> commitVersionMap = finishedEntry.getCommitVersionMap();
        Assertions.assertFalse(partitionIndexMap.isEmpty());

        // for replay will check partition.getVisibleVersion()
        // here we reduce the visibleVersion for test
        for (long partitionId : partitionIndexMap.rowKeySet()) {
            PhysicalPartition physicalPartition = table.getPhysicalPartition(partitionId);
            long commitVersion = commitVersionMap.get(partitionId);
            Assertions.assertEquals(physicalPartition.getVisibleVersion(), commitVersion);
            physicalPartition.updateVisibleVersion(commitVersion - 1);
        }

        replayAlterMetaJob.replay(finishedEntry);

        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, replayAlterMetaJob.getJobState());
        Assertions.assertEquals(job.getFinishedTimeMs(), replayAlterMetaJob.getFinishedTimeMs());
        Assertions.assertEquals(job.getTransactionId(), replayAlterMetaJob.getTransactionId());
        Assertions.assertEquals(job.getJobId(), replayAlterMetaJob.getJobId());
        Assertions.assertEquals(job.getTableId(), replayAlterMetaJob.getTableId());
        Assertions.assertEquals(job.getDbId(), replayAlterMetaJob.getDbId());
        Assertions.assertEquals(job.getCommitVersionMap(), replayAlterMetaJob.getCommitVersionMap());
        Assertions.assertEquals(partitionIndexMap, replayAlterMetaJob.getPartitionIndexMap());

        for (long partitionId : partitionIndexMap.rowKeySet()) {
            PhysicalPartition physicalPartition = table.getPhysicalPartition(partitionId);
            long commitVersion = commitVersionMap.get(partitionId);
            Assertions.assertEquals(physicalPartition.getVisibleVersion(), commitVersion);
        }
    }

    /**
     * A load that commits while the job updates the tablet metadata takes a version below the one the job
     * commits, so the gtid that labels the job's version must be drawn after the load's: when the job reserves
     * the version, and journaled with the reservation so that a job resumed from that entry publishes the same
     * gtid.
     */
    @Test
    public void testCommitVersionGtid() throws Exception {
        LakeTable gtidTable = createTable(connectContext,
                "CREATE TABLE t_gtid(c0 INT) PRIMARY KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 2 "
                        + "PROPERTIES('enable_persistent_index'='true', 'file_bundling'='false')");
        LakeTableAlterMetaJob gtidJob = new LakeTableAlterMetaJob(GlobalStateMgr.getCurrentState().getNextId(),
                db.getId(), gtidTable.getId(), gtidTable.getName(), 60 * 1000, TTabletMetaType.ENABLE_PERSISTENT_INDEX,
                true, "CLOUD_NATIVE");
        List<TxnInfoPB> publishedTxns = new CopyOnWriteArrayList<>();
        List<Long> publishedVersions = new CopyOnWriteArrayList<>();
        new MockUp<Utils>() {
            @Mock
            public void publishVersion(List<Tablet> tablets, TxnInfoPB txnInfo, long baseVersion, long newVersion,
                                       com.starrocks.warehouse.cngroup.ComputeResource computeResource,
                                       boolean useAggregatePublish, boolean isRetryPublish) {
                publishedTxns.add(txnInfo);
                publishedVersions.add(newVersion);
            }
        };
        ConcurrentLoad.holdPublishDaemon();

        gtidJob.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, gtidJob.getJobState());
        TransactionState load = ConcurrentLoad.commit(db, gtidTable);
        gtidJob.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, gtidJob.getJobState());
        ConcurrentLoad.makeVisible(db, load);
        long deadlineMs = System.currentTimeMillis() + 60_000L;
        while (gtidJob.getJobState() != AlterJobV2.JobState.FINISHED) {
            Assertions.assertTrue(System.currentTimeMillis() < deadlineMs, "job is still " + gtidJob.getJobState());
            gtidJob.runFinishedRewritingJob();
            Thread.sleep(100);
        }

        long loadVersion = ConcurrentLoad.versionIn(load, gtidTable,
                gtidTable.getAllPhysicalPartitions().iterator().next().getId());
        Assertions.assertFalse(publishedTxns.isEmpty());
        Assertions.assertEquals(Set.of(loadVersion + 1), Set.copyOf(publishedVersions));
        Set<Long> publishedGtids = publishedTxns.stream().map(txn -> txn.gtid).collect(Collectors.toSet());
        Assertions.assertEquals(1, publishedGtids.size(), publishedGtids.toString());
        long commitGtid = publishedGtids.iterator().next();
        Assertions.assertTrue(load.getGlobalTransactionId() > 0);
        Assertions.assertTrue(commitGtid > load.getGlobalTransactionId(),
                "commit version gtid " + commitGtid + " is not after the gtid " + load.getGlobalTransactionId()
                        + " of the load committed below it");

        LakeTableAlterMetaJob finishedRewritingEntry = readJournaledEntries(gtidJob.getJobId()).stream()
                .filter(entry -> entry.getJobState() == AlterJobV2.JobState.FINISHED_REWRITING)
                .findFirst().orElseThrow();
        publishedTxns.clear();
        Assertions.assertTrue(finishedRewritingEntry.lakePublishVersion());
        Assertions.assertEquals(Set.of(commitGtid),
                publishedTxns.stream().map(txn -> txn.gtid).collect(Collectors.toSet()));
    }

    @Test
    public void testUpdateTabletMetaInfoTaskToThrift() throws AlterCancelException {
        long backend = 1L;
        long txnId = 1L;
        Set<Long> tabletSet = new HashSet<>();
        tabletSet.add(1L);
        MarkedCountDownLatch<Long, Set<Long>> latch = new MarkedCountDownLatch<>(1);
        TabletMetadataUpdateAgentTask task = TabletMetadataUpdateAgentTaskFactory.createEnablePersistentIndexUpdateTask(
                    backend, tabletSet, true);
        task.setLatch(latch);
        task.setTxnId(txnId);
        TUpdateTabletMetaInfoReq result = task.toThrift();
        Assertions.assertEquals(result.txn_id, txnId);
        Assertions.assertEquals(result.tablet_type, TTabletType.TABLET_TYPE_LAKE);
    }

    @Test
    public void testSetPropertyNotSupport() {
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_WRITE_QUORUM, "all");
        ModifyTablePropertiesClause modify = new ModifyTablePropertiesClause(properties);
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();
        Assertions.assertThrows(DdlException.class,
                    () -> schemaChangeHandler.createAlterMetaJob(modify, db, table));
    }

    @Test
    public void testModifyPropertyWithIndex() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put("enable_persistent_index", "true");
        ModifyTablePropertiesClause modify = new ModifyTablePropertiesClause(properties);
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();
        AlterJobV2 job = schemaChangeHandler.createAlterMetaJob(modify, db, table);
        Assertions.assertNull(job);
    }

    @Test
    public void testModifyPropertyWithIndexType() throws Exception {
        LakeTable table2 = createTable(connectContext,
                    "CREATE TABLE t11(c0 INT) PRIMARY KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1 " +
                                "PROPERTIES('enable_persistent_index'='true')");
        // Simulate a legacy LOCAL persistent index table; migrating it to CLOUD_NATIVE must succeed.
        table2.setPersistentIndexType(TPersistentIndexType.LOCAL);
        Map<String, String> properties = new HashMap<>();
        properties.put("persistent_index_type", "CLOUD_NATIVE");
        ModifyTablePropertiesClause modify = new ModifyTablePropertiesClause(properties);
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();

        // success
        AlterJobV2 job2 = schemaChangeHandler.createAlterMetaJob(modify, db, table2);
        Assertions.assertNotNull(job2);
    }

    @Test
    public void testModifyPropertyWithIndexTypeFailure() throws Exception {
        LakeTable table2 = createTable(connectContext,
                    "CREATE TABLE t11(c0 INT) PRIMARY KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1 " +
                                "PROPERTIES('enable_persistent_index'='true')");
        Map<String, String> properties = new HashMap<>();
        properties.put("enable_persistent_index", "false");
        properties.put("persistent_index_type", "CLOUD_NATIVE");
        ModifyTablePropertiesClause modify = new ModifyTablePropertiesClause(properties);
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();
        // disabling the persistent index is no longer supported for shared-data primary key tables
        ExceptionChecker.expectThrows(DdlException.class,
                () -> schemaChangeHandler.createAlterMetaJob(modify, db, table2));

    }

    @Test
    public void testModifyEnablePersistentIndexOnNonPkTableNoop() throws Exception {
        LakeTable dupTable = createTable(connectContext,
                    "CREATE TABLE t_dup(c0 INT, c1 INT) DUPLICATE KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1");
        Map<String, String> properties = new HashMap<>();
        properties.put("enable_persistent_index", "false");
        ModifyTablePropertiesClause modify = new ModifyTablePropertiesClause(properties);
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();
        // enable_persistent_index is a no-op for non-primary-key tables and must not be rejected by the
        // shared-data primary key restriction.
        AlterJobV2 job2 = schemaChangeHandler.createAlterMetaJob(modify, db, dupTable);
        Assertions.assertNull(job2);

        db.dropTable(dupTable.getName());
    }

    @Test
    public void testModifyPropertyToLocalIndexRejected() {
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();

        // switching persistent_index_type to LOCAL is deprecated for shared-data primary key tables
        Map<String, String> typeProps = new HashMap<>();
        typeProps.put("persistent_index_type", "LOCAL");
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "Only cloud native persistent index",
                () -> schemaChangeHandler.createAlterMetaJob(new ModifyTablePropertiesClause(typeProps), db, table));
    }

    @Test
    public void testModifyPropertyFileBundling() throws Exception {
        LakeTable table2 = createTable(connectContext,
                    "CREATE TABLE t12(c0 INT) PRIMARY KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1 " +
                                "PROPERTIES('file_bundling'='false')");
        Assertions.assertFalse(table2.isFileBundling());
        try {
            String alterStmtStr = "alter table test.t12 set ('file_bundling'='true')";
            List<ShardInfo> shardInfos = new ArrayList<>();
            new MockUp<StarOSAgent>() {
                @Mock
                public List<ShardInfo> getShardInfo(List<Long> shardIds, long workerGroupId)
                        throws StarClientException {
                    throw new StarClientException(
                        StarStatus.newBuilder().setStatusCode(StatusCode.INTERNAL).setErrorMsg("injected error")
                                .build());
                }
            };
            Assertions.assertFalse(LakeTableHelper.checkLakeRollupAllowFileBundling(table2));
            new MockUp<StarOSAgent>() {
                @Mock
                public List<ShardInfo> getShardInfo(List<Long> shardIds, long workerGroupId)
                        throws StarClientException {
                    return shardInfos;
                }
            };

            Assertions.assertTrue(LakeTableHelper.checkLakeRollupAllowFileBundling(table2));
            ShardInfo shardInfo1 = ShardInfo.newBuilder().setFilePath(FilePathInfo.newBuilder().setFullPath("oss://1/10002/")).build();
            shardInfos.add(shardInfo1);
            Assertions.assertFalse(LakeTableHelper.checkLakeRollupAllowFileBundling(table2));
            shardInfos.clear();

            ShardInfo shardInfo2 = ShardInfo.newBuilder().setFilePath(FilePathInfo.newBuilder().setFullPath("oss://1/10003")).build();
            ShardInfo shardInfo3 = ShardInfo.newBuilder().setFilePath(FilePathInfo.newBuilder().setFullPath("oss://1/10002")).build();
            shardInfos.add(shardInfo2);
            shardInfos.add(shardInfo3);
    
            AlterTableStmt alterTableStmt = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(alterStmtStr, connectContext);
            DDLStmtExecutor.execute(alterTableStmt, connectContext);
        } catch (Exception e) {
            Assertions.assertFalse(table2.isFileBundling());
        }

        new MockUp<StarOSAgent>() {
            @Mock
            public List<ShardInfo> getShardInfo(List<Long> shardIds, long workerGroupId)
                    throws StarClientException {
                return new ArrayList<>();
            }
        };

        Map<String, String> properties = new HashMap<>();
        properties.put("file_bundling", "true");
        ModifyTablePropertiesClause modify = new ModifyTablePropertiesClause(properties);
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();
        AlterJobV2 job = schemaChangeHandler.createAlterMetaJob(modify, db, table2);
        Assertions.assertNotNull(job);
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, job.getJobState());
        job.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        Assertions.assertNotEquals(-1L, job.getTransactionId().orElse(-1L).longValue());
        Assertions.assertTrue(((LakeTableAlterMetaJob) job).enableFileBundling());
        Assertions.assertFalse(((LakeTableAlterMetaJob) job).disableFileBundling());
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        while (job.getJobState() != AlterJobV2.JobState.FINISHED) {
            job.runFinishedRewritingJob();
            Thread.sleep(100);
        }
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, job.getJobState());
        Assertions.assertTrue(table2.isFileBundling());
        Assertions.assertFalse(table2.allowUpdateFileBundling());

        properties.put("file_bundling", "true");
        ModifyTablePropertiesClause modify1 = new ModifyTablePropertiesClause(properties);
        AlterJobV2 job1 = schemaChangeHandler.createAlterMetaJob(modify1, db, table2);
        Assertions.assertNull(job1);
        Assertions.assertFalse(table2.allowUpdateFileBundling());

        try {
            String alterStmtStr = "alter table test.t12 set ('file_bundling'='true')";
            AlterTableStmt alterTableStmt = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(alterStmtStr, connectContext);
            DDLStmtExecutor.execute(alterTableStmt, connectContext);
        } catch (Exception e) {
            Assertions.assertTrue(table2.isFileBundling());
        }

        try {
            String alterStmtStr = "alter table test.t12 set ('file_bundling'='false')";
            AlterTableStmt alterTableStmt = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(alterStmtStr, connectContext);
            DDLStmtExecutor.execute(alterTableStmt, connectContext);
        } catch (Exception e) {
            Assertions.assertFalse(table2.allowUpdateFileBundling());
            Assertions.assertTrue(table2.isFileBundling());
        }

        properties.clear();
        properties.put("file_bundling", "false");
        ModifyTablePropertiesClause modify2 = new ModifyTablePropertiesClause(properties);
        AlterJobV2 job2 = schemaChangeHandler.createAlterMetaJob(modify2, db, table2);
        Assertions.assertNotNull(job2);
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, job2.getJobState());
        job2.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job2.getJobState());
        Assertions.assertNotEquals(-1L, job2.getTransactionId().orElse(-1L).longValue());
        Assertions.assertTrue(((LakeTableAlterMetaJob) job2).disableFileBundling());
        Assertions.assertFalse(((LakeTableAlterMetaJob) job2).enableFileBundling());
        job2.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job2.getJobState());
        while (job2.getJobState() != AlterJobV2.JobState.FINISHED) {
            job2.runFinishedRewritingJob();
            Thread.sleep(100);
        }
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, job2.getJobState());
        Assertions.assertFalse(table2.isFileBundling());
    }

    @Test
    public void testModifyPropertyCompactionStrategy() throws Exception {
        try {
            createTable(connectContext,
                        "CREATE TABLE non_pk(c0 INT) DUPLICATE KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1 " +
                        "PROPERTIES('compaction_strategy'='real_time')");
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().contains("Only default compaction strategy is allowed"));
        }

        try {
            createTable(connectContext,
                        "CREATE TABLE non_pk(c0 INT) DUPLICATE KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1");
            String alterStmtStr = "alter table test.non_pk set ('compaction_strategy'='real_time')";
            AlterTableStmt alterTableStmt = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(alterStmtStr, connectContext);
            DDLStmtExecutor.execute(alterTableStmt, connectContext);
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().contains("can be only update for a primary key table"));
        }
    
        LakeTable table2 = createTable(connectContext,
                    "CREATE TABLE t13(c0 INT) PRIMARY KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1");
        Assertions.assertEquals(table2.getCompactionStrategy(), TCompactionStrategy.DEFAULT);
        try {
            String alterStmtStr = "alter table test.t13 set ('compaction_strategy'='unknown')";
            AlterTableStmt alterTableStmt = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(alterStmtStr, connectContext);
            DDLStmtExecutor.execute(alterTableStmt, connectContext);
        } catch (Exception e) {
            Assertions.assertEquals(table2.getCompactionStrategy(), TCompactionStrategy.DEFAULT);
        }

        Map<String, String> properties = new HashMap<>();
        properties.put("compaction_strategy", "real_time");
        ModifyTablePropertiesClause modify = new ModifyTablePropertiesClause(properties);
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();
        AlterJobV2 job = schemaChangeHandler.createAlterMetaJob(modify, db, table2);
        Assertions.assertNotNull(job);
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, job.getJobState());
        job.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        Assertions.assertNotEquals(-1L, job.getTransactionId().orElse(-1L).longValue());
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        while (job.getJobState() != AlterJobV2.JobState.FINISHED) {
            job.runFinishedRewritingJob();
            Thread.sleep(100);
        }
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, job.getJobState());
        Assertions.assertEquals(table2.getCompactionStrategy(), TCompactionStrategy.REAL_TIME);
        try {
            String alterStmtStr = "alter table test.t13 set ('compaction_strategy'='DEFAULT')";
            AlterTableStmt alterTableStmt = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(alterStmtStr, connectContext);
            DDLStmtExecutor.execute(alterTableStmt, connectContext);
        } catch (Exception e) {
            Assertions.assertEquals(table2.getCompactionStrategy(), TCompactionStrategy.REAL_TIME);
        }
        while (table2.getState() != OlapTable.OlapTableState.NORMAL) {
            Thread.sleep(100);
        }
        Assertions.assertEquals(table2.getCompactionStrategy(), TCompactionStrategy.DEFAULT);
    }

    private static String showCreateTable(OlapTable table) {
        List<String> ddl = new ArrayList<>();
        AstToStringBuilder.getDdlStmt(table, ddl, null, null, false, true /* hide password */);
        return ddl.get(0);
    }

    private static void runToFinished(AlterJobV2 job) throws Exception {
        job.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        job.runRunningJob();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED_REWRITING, job.getJobState());
        while (job.getJobState() != AlterJobV2.JobState.FINISHED) {
            job.runFinishedRewritingJob();
            Thread.sleep(100);
        }
    }

    @Test
    public void testPrimaryIndexMemorySaving() throws Exception {
        String printed = "\"" + PropertyAnalyzer.PROPERTIES_ENABLE_PRIMARY_INDEX_MEMORY_SAVING + "\" = \"true\"";

        // Only shared-data primary key tables accept it.
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "can only be set for shared-data primary key tables",
                () -> createTable(connectContext,
                        "CREATE TABLE ms_dup(c0 INT) DUPLICATE KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1 " +
                                "PROPERTIES('enable_primary_index_memory_saving'='true')"));
        LakeTable dupTable = createTable(connectContext,
                "CREATE TABLE ms_dup(c0 INT) DUPLICATE KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1");
        ExceptionChecker.expectThrowsWithMsg(Exception.class, "can only be set for shared-data primary key tables",
                () -> UtFrameUtils.parseStmtWithNewParser(
                        "alter table test.ms_dup set ('enable_primary_index_memory_saving'='true')", connectContext));
        Assertions.assertFalse(dupTable.enablePrimaryIndexMemorySaving());

        // CREATE TABLE sets it, and SHOW CREATE TABLE prints it.
        LakeTable created = createTable(connectContext,
                "CREATE TABLE ms_on(c0 INT) PRIMARY KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1 " +
                        "PROPERTIES('enable_primary_index_memory_saving'='true')");
        Assertions.assertTrue(created.enablePrimaryIndexMemorySaving());
        Assertions.assertTrue(showCreateTable(created).contains(printed));

        // Off by default, and not printed then.
        LakeTable table2 = createTable(connectContext,
                "CREATE TABLE ms_off(c0 INT) PRIMARY KEY(c0) DISTRIBUTED BY HASH(c0) BUCKETS 1");
        Assertions.assertFalse(table2.enablePrimaryIndexMemorySaving());
        Assertions.assertFalse(showCreateTable(table2).contains(PropertyAnalyzer.PROPERTIES_ENABLE_PRIMARY_INDEX_MEMORY_SAVING));

        // Setting the current value creates no job.
        Map<String, String> sameValue = new HashMap<>();
        sameValue.put(PropertyAnalyzer.PROPERTIES_ENABLE_PRIMARY_INDEX_MEMORY_SAVING, "false");
        Assertions.assertNull(new SchemaChangeHandler().createAlterMetaJob(
                new ModifyTablePropertiesClause(sameValue), db, table2));
        // Building the job leaves the parsed clause's properties intact.
        Assertions.assertEquals("false", sameValue.get(PropertyAnalyzer.PROPERTIES_ENABLE_PRIMARY_INDEX_MEMORY_SAVING));

        // ALTER TABLE SET: the tablet task carries the flag, and the catalog takes it once the job finishes.
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_ENABLE_PRIMARY_INDEX_MEMORY_SAVING, "true");
        LakeTableAlterMetaJob alterJob = (LakeTableAlterMetaJob) new SchemaChangeHandler().createAlterMetaJob(
                new ModifyTablePropertiesClause(properties), db, table2);
        Assertions.assertNotNull(alterJob);
        Assertions.assertEquals("true", properties.get(PropertyAnalyzer.PROPERTIES_ENABLE_PRIMARY_INDEX_MEMORY_SAVING));
        PhysicalPartition partition = table2.getPhysicalPartitions().iterator().next();
        MaterializedIndex index = partition.getLatestBaseIndex();
        Set<Long> tablets = index.getTablets().stream().map(Tablet::getId).collect(Collectors.toSet());
        TabletMetadataUpdateAgentTask task = alterJob.createTask(partition, index, 1L, tablets);
        List<TTabletMetaInfo> metaInfos = task.getTTabletMetaInfoList();
        Assertions.assertEquals(tablets.size(), metaInfos.size());
        for (TTabletMetaInfo metaInfo : metaInfos) {
            Assertions.assertEquals(TTabletMetaType.ENABLE_PRIMARY_INDEX_MEMORY_SAVING, metaInfo.getMeta_type());
            Assertions.assertTrue(metaInfo.isSetEnable_primary_index_memory_saving());
            Assertions.assertTrue(metaInfo.isEnable_primary_index_memory_saving());
        }
        runToFinished(alterJob);
        Assertions.assertTrue(table2.enablePrimaryIndexMemorySaving());
        Assertions.assertTrue(showCreateTable(table2).contains(printed));

        // Persisted: rebuilt from the property map when the image is loaded.
        String json = GsonUtils.GSON.toJson(table2.getTableProperty());
        Assertions.assertTrue(GsonUtils.GSON.fromJson(json, TableProperty.class).enablePrimaryIndexMemorySaving());

        // And back off through ALTER TABLE.
        properties.put(PropertyAnalyzer.PROPERTIES_ENABLE_PRIMARY_INDEX_MEMORY_SAVING, "false");
        runToFinished(new SchemaChangeHandler().createAlterMetaJob(new ModifyTablePropertiesClause(properties), db, table2));
        Assertions.assertFalse(table2.enablePrimaryIndexMemorySaving());
    }

    @Test
    public void testGetInfo() {
        // The meta job is in PENDING right after setUp().
        List<List<Comparable>> infos = new ArrayList<>();
        job.getInfo(infos);

        // Exactly one row, matching the shared-data SHOW ALTER TABLE COLUMN schema (the 13 common
        // columns plus the trailing Warehouse column present in shared-data mode).
        Assertions.assertEquals(1, infos.size());
        List<Comparable> row = infos.get(0);
        Assertions.assertEquals(14, row.size());

        // Key fields are populated (column order matches SchemaChangeProcDir.TITLE_NAMES).
        Assertions.assertEquals(job.getJobId(), row.get(0));                        // JobId
        Assertions.assertEquals(table.getName(), row.get(1));                       // TableName
        Assertions.assertEquals(AlterJobV2.JobState.PENDING.name(), row.get(9));    // State
        Assertions.assertEquals(job.getTimeoutMs() / 1000, row.get(12));            // Timeout

        // A meta-only change has no shadow index / schema version, so the numeric index columns
        // use placeholders. They MUST stay numeric (Long), not NULL_STRING, otherwise the cross-job
        // sort in SchemaChangeHandler.getAlterJobInfosByDb mixes String and Long comparables.
        Assertions.assertTrue(row.get(0) instanceof Long);    // JobId
        Assertions.assertTrue(row.get(5) instanceof Long);    // IndexId
        Assertions.assertTrue(row.get(6) instanceof Long);    // OriginIndexId
        Assertions.assertTrue(row.get(8) instanceof Long);    // TransactionId
        Assertions.assertTrue(row.get(12) instanceof Long);   // Timeout
        Assertions.assertEquals(-1L, row.get(5));
        Assertions.assertEquals(-1L, row.get(6));

        // Regression guard: the meta-job row must sort together with a regular schema-change row
        // (which carries real Long IndexId / OriginIndexId and a String SchemaVersion) without
        // throwing. Keep columns 0-4 equal so the comparator actually reaches the IndexId column.
        List<Comparable> schemaChangeRow = new ArrayList<>(row);
        schemaChangeRow.set(5, 10001L);   // real IndexId, like SchemaChangeJobV2
        schemaChangeRow.set(6, 10001L);   // real OriginIndexId
        schemaChangeRow.set(7, "1:0");    // real SchemaVersion
        List<List<Comparable>> combined = new ArrayList<>();
        combined.add(schemaChangeRow);
        combined.add(row);
        combined.sort(new ListComparator<>(0, 1, 2, 3, 4, 5));
        Assertions.assertEquals(2, combined.size());
    }

    /**
     * Regression: the MV version-map repair at the tail of this job family must actually run.
     *
     * Every LakeTableAlterMetaJobBase job advances the visible version and visible version time of every
     * physical partition without rewriting a single row. MV staleness detection
     * (OlapPartitionTraits#isBaseTableChanged) keys off exactly those two fields, so a dependent
     * materialized view would re-materialize its entire history after a metadata-only ALTER. The
     * compensation is handleMVRepair -> MVMetaVersionRepairer, which advances the MV watermark in place.
     *
     * commitVersionMap is keyed by PHYSICAL partition id, while MaterializedView.BasePartitionInfo is keyed
     * on the LOGICAL partition (name + id). Feeding the physical id straight to OlapTable#getPartition(),
     * which only resolves logical ids, returned null for every entry, so the repair list came out empty and
     * the compensation silently never ran.
     */
    @Test
    public void testMVVersionMapRepairUsesLogicalPartitionId() throws Exception {
        // Without a dependent MV, handleMVRepair returns before building the repair list.
        table.addRelatedMaterializedView(new MvId(db.getId(), GlobalStateMgr.getCurrentState().getNextId()));

        Partition partition = table.getPartitions().iterator().next();
        PhysicalPartition physicalPartition = partition.getDefaultPhysicalPartition();
        // Premise: the logical partition and its physical partition carry DIFFERENT ids. If that ever stops
        // holding, the assertions below would pass for the wrong reason.
        Assertions.assertNotEquals(partition.getId(), physicalPartition.getId());
        long versionBefore = physicalPartition.getVisibleVersion();
        long versionTimeBefore = physicalPartition.getVisibleVersionTime();

        List<MVRepairHandler.PartitionRepairInfo> captured = new ArrayList<>();
        new MockUp<LocalMetastore>() {
            @Mock
            public void handleMVRepair(Database database, com.starrocks.catalog.Table changedTable,
                                       List<MVRepairHandler.PartitionRepairInfo> partitionRepairInfos) {
                captured.addAll(partitionRepairInfos);
            }
        };

        job.runPendingJob();
        job.runRunningJob();
        while (job.getJobState() != AlterJobV2.JobState.FINISHED) {
            job.runFinishedRewritingJob();
            Thread.sleep(100);
        }

        // The metadata-only job advanced the partition version ...
        Assertions.assertEquals(versionBefore + 1, physicalPartition.getVisibleVersion());
        // ... so the MV watermark repair must have been handed exactly one entry, carrying the LOGICAL
        // partition id and name, and the version the MV will read back.
        Assertions.assertEquals(1, captured.size());
        MVRepairHandler.PartitionRepairInfo repairInfo = captured.get(0);
        Assertions.assertEquals(partition.getId(), repairInfo.getPartitionId());
        Assertions.assertEquals(partition.getName(), repairInfo.getPartitionName());
        Assertions.assertEquals(versionBefore, repairInfo.getLastVersion());
        // The pre-alter visible version time has to be reported, otherwise MVMetaVersionRepairer cannot
        // tell an up-to-date MV from one that is already stale through isBaseTableChanged's time disjunct.
        Assertions.assertEquals(versionTimeBefore, repairInfo.getLastVersionTime());
        Assertions.assertEquals(versionBefore + 1, repairInfo.getNewVersion());
        Assertions.assertEquals(partition.getLatestPhysicalPartition().getVisibleVersion(),
                repairInfo.getNewVersion());
    }

    /**
     * A logical partition with several physical sub-partitions (the shape automatic bucketing produces)
     * involves TWO different physical partitions, and the repair owes each of them something different:
     *
     *   * the new watermark must be the version the MV reads back, i.e. the version of whichever
     *     sub-partition getLatestPhysicalPartition() resolves to AFTER updateVisibleVersion() gave every
     *     sub-partition the same version time and thereby turned that call into a tie;
     *   * the validation values handed to MVMetaVersionRepairer must describe the sub-partition that
     *     decided staleness BEFORE the alter, because that is the one the MV's recorded watermark was
     *     compared against. Validating against the post-alter winner accepts an MV that was already stale
     *     on the pre-alter latest sub-partition and silently erases that change.
     *
     * With a single physical partition the two coincide, so only this shape can tell them apart.
     */
    @Test
    public void testMVRepairValidatesPreAlterLatestAndRecordsPostAlterWinner() throws Exception {
        // Sub-partitions can only be added to a randomly distributed table
        // (LocalMetastore#addSubPartitions), which is exactly the shape the review finding named.
        LakeTable multiSubTable = createTable(connectContext,
                "CREATE TABLE t_multi_sub(c0 INT) DUPLICATE KEY(c0) DISTRIBUTED BY RANDOM BUCKETS 1");
        multiSubTable.addRelatedMaterializedView(
                new MvId(db.getId(), GlobalStateMgr.getCurrentState().getNextId()));

        Partition partition = multiSubTable.getPartitions().iterator().next();
        GlobalStateMgr.getCurrentState().getLocalMetastore()
                .addSubPartitions(db, multiSubTable, partition, 1, WarehouseManager.DEFAULT_RESOURCE);
        Assertions.assertEquals(2, partition.getSubPartitions().size());

        // Distinct versions AND distinct version times, so reading either value off the wrong
        // sub-partition is observable.
        List<PhysicalPartition> subPartitions = new ArrayList<>(partition.getSubPartitions());
        subPartitions.sort(Comparator.comparingLong(PhysicalPartition::getId));
        subPartitions.get(0).updateVisibleVersion(5L, 100L);
        subPartitions.get(1).updateVisibleVersion(7L, 200L);

        // Pre-alter, staleness is decided by the sub-partition with the newest version time.
        PhysicalPartition preAlterLatest = partition.getLatestPhysicalPartition();
        Assertions.assertEquals(subPartitions.get(1).getId(), preAlterLatest.getId());
        long preAlterLatestVersion = preAlterLatest.getVisibleVersion();
        long preAlterLatestVersionTime = preAlterLatest.getVisibleVersionTime();

        LakeTableAlterMetaJob multiJob = new LakeTableAlterMetaJob(
                GlobalStateMgr.getCurrentState().getNextId(), db.getId(), multiSubTable.getId(),
                multiSubTable.getName(), 60 * 1000, TTabletMetaType.ENABLE_PERSISTENT_INDEX, true,
                "CLOUD_NATIVE");
        Map<Long, Long> commitVersions = new HashMap<>();
        for (PhysicalPartition subPartition : subPartitions) {
            commitVersions.put(subPartition.getId(), subPartition.getVisibleVersion() + 1);
            MaterializedIndex baseIndex = subPartition.getLatestBaseIndex();
            multiJob.addDirtyPartitionIndex(subPartition.getId(), baseIndex.getId(), baseIndex);
        }
        Deencapsulation.setField(multiJob, "commitVersionMap", commitVersions);
        Deencapsulation.setField(multiJob, "finishedTimeMs", 900L);

        List<MVRepairHandler.PartitionRepairInfo> captured = new ArrayList<>();
        new MockUp<LocalMetastore>() {
            @Mock
            public void handleMVRepair(Database database, com.starrocks.catalog.Table changedTable,
                                       List<MVRepairHandler.PartitionRepairInfo> partitionRepairInfos) {
                captured.addAll(partitionRepairInfos);
            }
        };

        multiJob.capturePreAlterLatestPartitions(multiSubTable);
        multiJob.updateVisibleVersion(multiSubTable);
        // Every sub-partition now carries finishedTimeMs, so this resolves a tie.
        PhysicalPartition postAlterLatest = partition.getLatestPhysicalPartition();
        Assertions.assertEquals(900L, postAlterLatest.getVisibleVersionTime());
        multiJob.handleMVRepair(db, multiSubTable);

        // One slot per logical partition.
        Assertions.assertEquals(1, captured.size());
        MVRepairHandler.PartitionRepairInfo repairInfo = captured.get(0);
        Assertions.assertEquals(partition.getId(), repairInfo.getPartitionId());
        Assertions.assertEquals(partition.getName(), repairInfo.getPartitionName());
        // Validation describes the PRE-alter latest sub-partition ...
        Assertions.assertEquals(preAlterLatestVersion, repairInfo.getLastVersion());
        Assertions.assertEquals(preAlterLatestVersionTime, repairInfo.getLastVersionTime());
        // ... while the watermark carries the version the reader compares against afterwards.
        Assertions.assertEquals(commitVersions.get(postAlterLatest.getId()).longValue(),
                repairInfo.getNewVersion());
        Assertions.assertEquals(900L, repairInfo.getNewVersionTime());
    }

    @Test
    public void testLeaderPrunesFinishedJob() throws Exception {
        runToFinished(job);

        assertPruned(job);
        Assertions.assertFalse(job.getCommitVersionMap().isEmpty());
        List<LakeTableAlterMetaJob> entries = readJournaledEntries(job.getJobId());
        // The first entry is journaled before the job collects the partition indexes.
        for (LakeTableAlterMetaJob entry : entries.subList(1, entries.size())) {
            assertHasTabletData(entry);
        }
        LakeTableAlterMetaJob finishedEntry = entries.get(entries.size() - 1);
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, finishedEntry.getJobState());
        assertShowAlterUnchangedByPrune(finishedEntry);
    }

    @Test
    public void testLeaderPrunesCancelledJob() throws Exception {
        job.runPendingJob();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, job.getJobState());
        assertHasTabletData(job);
        Assertions.assertNotNull(job.batchTask);

        Assertions.assertTrue(job.cancel("cancel"));

        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, job.getJobState());
        assertPruned(job);
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
        LakeTableAlterMetaJob cancelledEntry = lastJournaledEntry(job.getJobId());
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, cancelledEntry.getJobState());
        assertHasTabletData(cancelledEntry);
        assertShowAlterUnchangedByPrune(cancelledEntry);
    }

    @Test
    public void testFollowerReplayPrunesFinishedJob() throws Exception {
        LakeTableAlterMetaJob disableIndexJob = new LakeTableAlterMetaJob(
                GlobalStateMgr.getCurrentState().getNextId(), db.getId(), table.getId(), table.getName(),
                60 * 1000, TTabletMetaType.ENABLE_PERSISTENT_INDEX, false, "CLOUD_NATIVE");
        // The follower starts from the catalog as it was before the alter.
        UtFrameUtils.PseudoImage initialImage = saveMetastore();
        runToFinished(disableIndexJob);
        Assertions.assertFalse(table.enablePersistentIndex());
        List<LakeTableAlterMetaJob> entries = readJournaledEntries(disableIndexJob.getJobId());

        LocalMetastore followerMetastore = loadMetastore(initialImage);
        OlapTable followerTable = (OlapTable) followerMetastore.getTable(DB_NAME, table.getName());
        // The alter bumps the visible version of every partition, which only the replay brings to the follower.
        for (PhysicalPartition physicalPartition : table.getPhysicalPartitions()) {
            Assertions.assertNotEquals(physicalPartition.getVisibleVersion(),
                    followerTable.getPhysicalPartition(physicalPartition.getId()).getVisibleVersion());
        }
        SchemaChangeHandler followerHandler = new SchemaChangeHandler();
        for (LakeTableAlterMetaJob entry : entries) {
            replayOn(followerMetastore, followerHandler, entry);
        }

        // The handler keeps the first replayed entry and copies the data of each later one into it.
        LakeTableAlterMetaJob retained = entries.get(0);
        Assertions.assertSame(retained, followerHandler.getAlterJobsV2().get(disableIndexJob.getJobId()));
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, retained.getJobState());
        assertPruned(retained);
        for (LakeTableAlterMetaJob entry : entries.subList(1, entries.size())) {
            assertHasTabletData(entry);
        }
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, followerTable.getState());
        for (PhysicalPartition physicalPartition : table.getPhysicalPartitions()) {
            Assertions.assertEquals(physicalPartition.getVisibleVersion(),
                    followerTable.getPhysicalPartition(physicalPartition.getId()).getVisibleVersion());
        }
    }

    @Test
    public void testLoadPrunesDoneJobFromImage() throws Exception {
        runToFinished(job);
        // Images written by older versions hold the done job with its per-tablet data, as the journal entry does.
        LakeTableAlterMetaJob doneJob = lastJournaledEntry(job.getJobId());
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, doneJob.getJobState());
        assertHasTabletData(doneJob);
        AlterJobMgr alterJobMgr = new AlterJobMgr(new SchemaChangeHandler(), new MaterializedViewHandler(),
                new SystemHandler());
        alterJobMgr.getSchemaChangeHandler().addAlterJobV2(doneJob);
        // SHOW ALTER of the loaded job must match that of a job that went through the same serialization.
        List<List<Comparable>> expectedRows = new ArrayList<>();
        gsonCopy(doneJob).getInfo(expectedRows);

        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        alterJobMgr.save(image.getImageWriter());
        AlterJobMgr restoredMgr = new AlterJobMgr(new SchemaChangeHandler(), new MaterializedViewHandler(),
                new SystemHandler());
        SRMetaBlockReader reader = new SRMetaBlockReaderV2(image.getJsonReader());
        restoredMgr.load(reader);
        reader.close();

        LakeTableAlterMetaJob restored =
                (LakeTableAlterMetaJob) restoredMgr.getSchemaChangeHandler().getAlterJobsV2().get(job.getJobId());
        assertPruned(restored);
        List<List<Comparable>> restoredRows = new ArrayList<>();
        restored.getInfo(restoredRows);
        Assertions.assertFalse(expectedRows.isEmpty());
        Assertions.assertEquals(expectedRows, restoredRows);
    }

    private static void runToFinished(LakeTableAlterMetaJob alterMetaJob) throws Exception {
        long deadlineMs = System.currentTimeMillis() + 60_000L;
        while (!alterMetaJob.isDone()) {
            Assertions.assertTrue(System.currentTimeMillis() < deadlineMs, "job is still " + alterMetaJob.getJobState());
            alterMetaJob.run();
            Thread.sleep(10);
        }
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, alterMetaJob.getJobState(), alterMetaJob.errMsg);
    }

    /**
     * Reads the journal entries of the job, from its first one to the one of its final state. Entries of other jobs
     * are skipped: the schema change daemon keeps running in this class.
     */
    private static List<LakeTableAlterMetaJob> readJournaledEntries(long jobId) throws Exception {
        List<LakeTableAlterMetaJob> entries = new ArrayList<>();
        while (entries.isEmpty() || !entries.get(entries.size() - 1).isDone()) {
            AlterJobV2 entry =
                    (AlterJobV2) UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_ALTER_JOB_V2);
            if (entry.getJobId() == jobId) {
                entries.add((LakeTableAlterMetaJob) entry);
            }
        }
        Assertions.assertEquals(AlterJobV2.JobState.PENDING, entries.get(0).getJobState());
        return entries;
    }

    private static LakeTableAlterMetaJob lastJournaledEntry(long jobId) throws Exception {
        List<LakeTableAlterMetaJob> entries = readJournaledEntries(jobId);
        return entries.get(entries.size() - 1);
    }

    private static AlterJobV2 gsonCopy(AlterJobV2 alterJob) {
        return GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(alterJob, AlterJobV2.class), AlterJobV2.class);
    }

    private static UtFrameUtils.PseudoImage saveMetastore() throws Exception {
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        GlobalStateMgr.getCurrentState().getLocalMetastore().save(image.getImageWriter());
        return image;
    }

    private static LocalMetastore loadMetastore(UtFrameUtils.PseudoImage image) throws Exception {
        LocalMetastore metastore = new LocalMetastore(GlobalStateMgr.getCurrentState(), null, null);
        SRMetaBlockReader reader = new SRMetaBlockReaderV2(image.getJsonReader());
        metastore.load(reader);
        reader.close();
        return metastore;
    }

    /**
     * Replays the journal entry into the handler against the given catalog, as a follower does.
     */
    private static void replayOn(LocalMetastore metastore, SchemaChangeHandler handler, AlterJobV2 entry) {
        LocalMetastore leaderMetastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        GlobalStateMgr.getCurrentState().setLocalMetastore(metastore);
        try {
            handler.replayAlterJobV2(entry);
        } finally {
            GlobalStateMgr.getCurrentState().setLocalMetastore(leaderMetastore);
        }
    }

    /**
     * SHOW ALTER of a done job reads none of the data the prune drops.
     */
    private static void assertShowAlterUnchangedByPrune(LakeTableAlterMetaJob doneJob) {
        List<List<Comparable>> rowsBefore = new ArrayList<>();
        doneJob.getInfo(rowsBefore);
        doneJob.pruneMeta();
        assertPruned(doneJob);
        List<List<Comparable>> rowsAfter = new ArrayList<>();
        doneJob.getInfo(rowsAfter);
        Assertions.assertFalse(rowsBefore.isEmpty());
        Assertions.assertEquals(rowsBefore, rowsAfter);
    }

    private static void assertHasTabletData(LakeTableAlterMetaJob alterMetaJob) {
        Assertions.assertFalse(alterMetaJob.getPartitionIndexMap().isEmpty());
    }

    private static void assertPruned(LakeTableAlterMetaJob alterMetaJob) {
        Assertions.assertTrue(alterMetaJob.getPartitionIndexMap().isEmpty());
        Assertions.assertNull(alterMetaJob.batchTask);
    }
}
