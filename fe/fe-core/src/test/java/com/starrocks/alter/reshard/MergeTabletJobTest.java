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

package com.starrocks.alter.reshard;

import com.google.common.base.Preconditions;
import com.staros.proto.FileCacheInfo;
import com.staros.proto.FilePathInfo;
import com.starrocks.alter.ConcurrentLoad;
import com.starrocks.catalog.ColocateRangeUtils;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndex.IndexState;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.catalog.TabletRange;
import com.starrocks.catalog.Tuple;
import com.starrocks.catalog.Variant;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.Range;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.lock.LockTestUtils;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.concurrent.lock.LockHoldDepth;
import com.starrocks.lake.LakeTable;
import com.starrocks.lake.LakeTableHelper;
import com.starrocks.lake.LakeTablet;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.lake.Utils;
import com.starrocks.lake.compaction.CompactionMgr;
import com.starrocks.metric.LongCounterMetric;
import com.starrocks.metric.Metric.MetricUnit;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.proto.AggregatePublishVersionRequest;
import com.starrocks.proto.PublishVersionRequest;
import com.starrocks.proto.PublishVersionResponse;
import com.starrocks.proto.ReshardingTabletInfoPB;
import com.starrocks.proto.StatusPB;
import com.starrocks.proto.TabletStatPB;
import com.starrocks.proto.TxnInfoPB;
import com.starrocks.proto.VectorIndexBuildInfoPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.MergeTabletClause;
import com.starrocks.sql.ast.SplitTabletClause;
import com.starrocks.sql.ast.TabletGroupList;
import com.starrocks.sql.ast.TabletList;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.transaction.DatabaseTransactionMgr;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.LakeTableTxnStateListener;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TransactionIdGenerator;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.MockedBackend.MockLakeService;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public class MergeTabletJobTest {
    protected static ConnectContext connectContext;
    protected static StarRocksAssert starRocksAssert;
    private static Database db;
    private static OlapTable table;
    // Names the isolated tables newMergeCandidateFixture creates, one per call, so concurrent fixtures
    // never collide.
    private static int mergeCandidateFixtureSeq = 0;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);
        Config.enable_range_distribution = true;

        starRocksAssert.withDatabase("merge_test").useDatabase("merge_test");
        db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("merge_test");

        String sql = "create table merge_test_table (key1 int, key2 varchar(10))\n" +
                "order by(key1)\n" +
                "properties('replication_num' = '1'); ";
        starRocksAssert.withTable(sql);
        table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "merge_test_table");

        LockTestUtils.fakeSynchronousExecutorOffTheCallersThread();

        new MockUp<MockLakeService>() {
            @Mock
            public Future<PublishVersionResponse> publishVersion(PublishVersionRequest request) {
                PublishVersionResponse response = new PublishVersionResponse();
                response.status = new StatusPB();
                response.status.statusCode = TStatusCode.OK.getValue();
                if (request.reshardingTabletInfos == null) {
                    return CompletableFuture.completedFuture(response);
                }

                response.tabletRanges = new HashMap<>();
                for (ReshardingTabletInfoPB reshardingTabletInfoPB : request.reshardingTabletInfos) {
                    if (reshardingTabletInfoPB.splittingTabletInfo != null) {
                        Map<Long, TabletRange> ranges = createSplitTabletRanges(
                                reshardingTabletInfoPB.splittingTabletInfo.oldTabletId,
                                reshardingTabletInfoPB.splittingTabletInfo.newTabletIds);
                        for (Map.Entry<Long, TabletRange> entry : ranges.entrySet()) {
                            response.tabletRanges.put(entry.getKey(), entry.getValue().toProto());
                        }
                    } else if (reshardingTabletInfoPB.mergingTabletInfo != null) {
                        response.tabletRanges.put(reshardingTabletInfoPB.mergingTabletInfo.newTabletId,
                                createMergedTabletRange(reshardingTabletInfoPB.mergingTabletInfo.oldTabletIds)
                                        .toProto());
                    }
                }

                return CompletableFuture.completedFuture(response);
            }

            @Mock
            public Future<PublishVersionResponse> aggregatePublishVersion(AggregatePublishVersionRequest request) {
                PublishVersionResponse response = new PublishVersionResponse();
                response.status = new StatusPB();
                response.status.statusCode = TStatusCode.OK.getValue();
                response.tabletRanges = new HashMap<>();

                for (PublishVersionRequest publishRequest : request.publishReqs) {
                    if (publishRequest.reshardingTabletInfos == null) {
                        continue;
                    }

                    for (ReshardingTabletInfoPB reshardingTabletInfoPB : publishRequest.reshardingTabletInfos) {
                        if (reshardingTabletInfoPB.splittingTabletInfo != null) {
                            Map<Long, TabletRange> ranges = createSplitTabletRanges(
                                    reshardingTabletInfoPB.splittingTabletInfo.oldTabletId,
                                    reshardingTabletInfoPB.splittingTabletInfo.newTabletIds);
                            for (Map.Entry<Long, TabletRange> entry : ranges.entrySet()) {
                                response.tabletRanges.put(entry.getKey(), entry.getValue().toProto());
                            }
                        } else if (reshardingTabletInfoPB.mergingTabletInfo != null) {
                            response.tabletRanges.put(reshardingTabletInfoPB.mergingTabletInfo.newTabletId,
                                    createMergedTabletRange(reshardingTabletInfoPB.mergingTabletInfo.oldTabletIds)
                                            .toProto());
                        }
                    }
                }

                return CompletableFuture.completedFuture(response);
            }
        };
    }

    @Test
    public void testRunMergeTabletReshardJob() throws Exception {
        TabletReshardJob splitJob = createSplitTabletReshardJob();
        splitJob.init();
        splitJob.run();
        splitJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, splitJob.getJobState());

        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex beforeMergeIndex = physicalPartition.getLatestBaseIndex();
        List<Long> oldTabletIds = new ArrayList<>();
        for (Tablet tablet : beforeMergeIndex.getTablets()) {
            oldTabletIds.add(tablet.getId());
        }
        Assertions.assertTrue(oldTabletIds.size() >= 2);

        long oldVersion = physicalPartition.getVisibleVersion();

        TabletReshardJob mergeJob = createMergeTabletReshardJob();
        Assertions.assertNotNull(mergeJob);

        // Admission reserves the table.
        mergeJob.init();
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, table.getState());

        mergeJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, mergeJob.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, table.getState());
        Assertions.assertEquals(0, mergeJob.getEndTransactionId(), "no layout installed yet");

        mergeJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, mergeJob.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
        Assertions.assertTrue(mergeJob.getEndTransactionId() > 0, "the new layout was installed");

        long newVersion = physicalPartition.getVisibleVersion();
        Assertions.assertEquals(oldVersion + 1, newVersion);

        MaterializedIndex afterMergeIndex = physicalPartition.getLatestBaseIndex();
        Assertions.assertNotEquals(beforeMergeIndex, afterMergeIndex);
        Assertions.assertTrue(afterMergeIndex.getTablets().size() < beforeMergeIndex.getTablets().size());

        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        // The superseded (old) merge-child index is parked in the recycle bin rather than deleted
        // immediately (issue #75993), so its tablets are retained until the retention expires and an
        // in-flight query planned against it can finish reading.
        for (Long tabletId : oldTabletIds) {
            Assertions.assertNotNull(invertedIndex.getTabletMeta(tabletId));
        }
        for (Tablet tablet : afterMergeIndex.getTablets()) {
            Assertions.assertNotNull(invertedIndex.getTabletMeta(tablet.getId()));
        }

        // Symmetric to SplitTabletJobTest: the superseded index is scheduled for removal in the recycle
        // bin but left installed on the partition until the retention expires.
        Assertions.assertNotNull(physicalPartition.getIndex(beforeMergeIndex.getId()));
        Assertions.assertTrue(GlobalStateMgr.getCurrentState().getRecycleBin()
                .isMaterializedIndexRecycled(beforeMergeIndex.getId()));
    }

    /**
     * A load that commits while the job creates the merged shards takes a version below the one the job
     * commits, so the gtid that labels the job's version must be drawn after the load's, when the job reserves
     * the version.
     */
    @Test
    public void testCommitVersionGtid() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        ConcurrentLoad.holdPublishDaemon();
        List<TxnInfoPB> publishedTxns = new CopyOnWriteArrayList<>();
        List<Long> publishedVersions = new CopyOnWriteArrayList<>();
        new MockUp<Utils>() {
            @Mock
            public void publishVersion(Invocation invocation, List<Tablet> tablets, TxnInfoPB txnInfo,
                                       long baseVersion, long newVersion, Map<Long, Double> compactionScores,
                                       Map<Long, TabletRange> tabletRanges, ComputeResource computeResource,
                                       Map<Long, TabletStatPB> tabletStats, boolean useAggregatePublish,
                                       List<VectorIndexBuildInfoPB> vectorIndexBuildInfos,
                                       boolean preferSharedInitialMetadata) {
                publishedTxns.add(txnInfo);
                publishedVersions.add(newVersion);
                invocation.proceed();
            }
        };
        AtomicReference<TransactionState> load = new AtomicReference<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public void createShardsForMerge(Invocation invocation, Map<Long, List<Long>> newToOldShardIds,
                                             Map<Long, List<Long>> newShardIdToGroupIds, FilePathInfo pathInfo,
                                             FileCacheInfo cacheInfo, Map<String, String> properties,
                                             ComputeResource computeResource) throws Exception {
                load.set(ConcurrentLoad.commit(db, table));
                invocation.proceed();
            }
        };

        mergeJob.init();
        mergeJob.run();
        // The job waits for the load, which holds the version below the one the job reserved.
        Assertions.assertEquals(TabletReshardJob.JobState.PREPARING, mergeJob.getJobState());
        ConcurrentLoad.makeVisible(db, load.get());
        long deadlineMs = System.currentTimeMillis() + 60_000L;
        while (mergeJob.getJobState() != TabletReshardJob.JobState.FINISHED) {
            Assertions.assertTrue(System.currentTimeMillis() < deadlineMs,
                    "job is still " + mergeJob.getJobState());
            mergeJob.run();
            Thread.sleep(10);
        }

        long loadVersion = ConcurrentLoad.versionIn(load.get(), table, physicalPartition.getId());
        Assertions.assertFalse(publishedTxns.isEmpty());
        Assertions.assertEquals(Set.of(loadVersion + 1), Set.copyOf(publishedVersions));
        Set<Long> publishedGtids = publishedTxns.stream().map(txn -> txn.gtid).collect(Collectors.toSet());
        Assertions.assertEquals(1, publishedGtids.size(), publishedGtids.toString());
        long commitGtid = publishedGtids.iterator().next();
        Assertions.assertTrue(load.get().getGlobalTransactionId() > 0);
        Assertions.assertTrue(commitGtid > load.get().getGlobalTransactionId(),
                "commit version gtid " + commitGtid + " is not after the gtid " + load.get().getGlobalTransactionId()
                        + " of the load committed below it");
    }

    /**
     * A load that committed after the job reserved its version but before the job journaled the reservation would
     * reach the journal first, so a leader change in between would leave the reserved version to no one and the
     * partition stuck behind it. Such a load has to wait for the reservation's journal entry, then takes the next
     * version.
     */
    @Test
    public void testCommitVersionJournaledBeforeNextLoad() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        ConcurrentLoad.holdPublishDaemon();
        long loadId = ConcurrentLoad.begin(db, table);
        AtomicLong nextVersionWhenJournaled = new AtomicLong();
        new MockUp<EditLog>() {
            @Mock
            public void logUpdateTabletReshardJob(Invocation invocation, TabletReshardJob job) {
                boolean reservationEntry = job.getJobState() == TabletReshardJob.JobState.PREPARING;
                if (reservationEntry) {
                    ConcurrentLoad.tryCommit(db, table, loadId, 100);
                }
                invocation.proceed();
                if (reservationEntry) {
                    nextVersionWhenJournaled.set(physicalPartition.getNextVersion());
                }
            }
        };
        long reservedVersion = physicalPartition.getNextVersion();

        mergeJob.init();
        mergeJob.runPendingJob();

        GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        Assertions.assertEquals(TransactionStatus.PREPARE,
                txnMgr.getTransactionState(db.getId(), loadId).getTransactionStatus());
        Assertions.assertEquals(reservedVersion + 1, nextVersionWhenJournaled.get());
        TransactionState load = ConcurrentLoad.commit(db, table, loadId);
        Assertions.assertEquals(reservedVersion + 1, ConcurrentLoad.versionIn(load, table, physicalPartition.getId()));

        // The job publishes the version it reserved, then waits in CLEANING for the load above it.
        long deadlineMs = System.currentTimeMillis() + 60_000L;
        while (mergeJob.getJobState() != TabletReshardJob.JobState.CLEANING) {
            Assertions.assertTrue(System.currentTimeMillis() < deadlineMs, "job is still " + mergeJob.getJobState());
            mergeJob.run();
            Thread.sleep(10);
        }
        ConcurrentLoad.makeVisible(db, load);
        mergeJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, mergeJob.getJobState());
    }

    /**
     * A load committed right above the merge's version finishes as soon as the merge makes its version visible, so the
     * merge's CLEANING record, which makes that version visible on replay, has to be journaled first. Otherwise every FE
     * replaying the journal fails on the load's VISIBLE record.
     */
    @Test
    public void testCleaningJournaledBeforeNextLoadIsVisible() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();

        ReshardJournalReplay.checkCleaningJournaledBeforeNextLoadIsVisible(db, table, mergeJob);
    }

    @Test
    public void testFailedCleaningJournalLeavesLayoutUnchanged() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        ReshardJournalReplay.checkFailedCleaningJournalLeavesLayoutUnchanged(mergeJob,
                table.getAllPhysicalPartitions().iterator().next());
    }


    @Test
    public void testRunMergeBumpsOptimisticVersion() throws Exception {
        TabletReshardJob splitJob = createSplitTabletReshardJob();
        splitJob.init();
        splitJob.run();
        splitJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, splitJob.getJobState());

        long beforeMerge = table.lastSchemaUpdateTime.get();

        TabletReshardJob mergeJob = createMergeTabletReshardJob();
        Assertions.assertNotNull(mergeJob);
        mergeJob.init();
        mergeJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, mergeJob.getJobState());

        // The plan invalidation has to be in place when the merged index is installed, not only once the job
        // is done: a lock-free plan reads the visible version its table copy recorded and the layout later.
        long beforeInstall = table.lastSchemaUpdateTime.get();
        List<Long> invalidationAtInstall = new ArrayList<>();
        new MockUp<PhysicalPartition>() {
            @Mock
            public void addMaterializedIndex(Invocation invocation, MaterializedIndex index, boolean isBaseIndex) {
                invalidationAtInstall.add(table.lastSchemaUpdateTime.get());
                invocation.proceed(index, isBaseIndex);
            }
        };

        // runRunningJob() -> addNewMaterializedIndexes() installs the merged index and changes the
        // partition tablet layout. It must bump lastSchemaUpdateTime so a query planned concurrently
        // is re-planned by StatementPlanner's retry loop against the new layout, instead of failing with
        // "Invalid tablet id ... The tablet may have been dropped". This runs on the RUNNING step.
        mergeJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, mergeJob.getJobState());

        long afterMerge = table.lastSchemaUpdateTime.get();
        Assertions.assertTrue(afterMerge > beforeMerge,
                "merge must bump lastSchemaUpdateTime (before=" + beforeMerge + ", after=" + afterMerge + ")");
        Assertions.assertFalse(invalidationAtInstall.isEmpty(), "the merge installed no index");
        Assertions.assertTrue(invalidationAtInstall.stream().allMatch(time -> time > beforeInstall),
                "plans must be invalidated before the merged index is installed (before=" + beforeInstall
                        + ", at install=" + invalidationAtInstall + ")");
    }

    @Test
    public void testGettersAndParallelTablets() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        Assertions.assertEquals(db.getId(), mergeJob.getDbId());
        Assertions.assertEquals(table.getId(), mergeJob.getTableId());
        Assertions.assertNotNull(mergeJob.getReshardingPhysicalPartitions());
        Assertions.assertEquals(0, mergeJob.getTransactionId());
        Assertions.assertTrue(mergeJob.getParallelTablets() > 0);
    }

    @Test
    public void testRunPreparingNotReady() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        mergeJob.setJobState(TabletReshardJob.JobState.PREPARING);
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        ReshardingPhysicalPartition reshardingPhysicalPartition =
                mergeJob.getReshardingPhysicalPartitions().values().iterator().next();
        reshardingPhysicalPartition.setCommitVersion(physicalPartition.getVisibleVersion() + 2);

        mergeJob.runPreparingJob();
        Assertions.assertEquals(TabletReshardJob.JobState.PREPARING, mergeJob.getJobState());
    }

    @Test
    public void testRunPreparingMissingPartition() throws Exception {
        Map<Long, ReshardingPhysicalPartition> reshardingPartitions = new HashMap<>();
        reshardingPartitions.put(-1L, new ReshardingPhysicalPartition(-1L, new HashMap<>()));
        MergeTabletJob mergeJob = new MergeTabletJob(GlobalStateMgr.getCurrentState().getNextId(),
                db.getId(), table.getId(), reshardingPartitions);
        mergeJob.setJobState(TabletReshardJob.JobState.PREPARING);

        mergeJob.runPreparingJob();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, mergeJob.getJobState());
    }

    @Test
    public void testRunPendingMissingPartition() throws Exception {
        Map<Long, ReshardingPhysicalPartition> reshardingPartitions = new HashMap<>();
        reshardingPartitions.put(-1L, new ReshardingPhysicalPartition(-1L, new HashMap<>()));
        MergeTabletJob mergeJob = new MergeTabletJob(GlobalStateMgr.getCurrentState().getNextId(),
                db.getId(), table.getId(), reshardingPartitions);
        OlapTable.OlapTableState original = table.getState();
        try {
            mergeJob.runPendingJob();
            Assertions.assertEquals(TabletReshardJob.JobState.PREPARING, mergeJob.getJobState());
        } finally {
            table.setState(original);
        }
    }

    @Test
    public void testRunRunningMissingPartition() throws Exception {
        Map<Long, ReshardingPhysicalPartition> reshardingPartitions = new HashMap<>();
        reshardingPartitions.put(-1L, new ReshardingPhysicalPartition(-1L, new HashMap<>()));
        MergeTabletJob mergeJob = new MergeTabletJob(GlobalStateMgr.getCurrentState().getNextId(),
                db.getId(), table.getId(), reshardingPartitions);
        mergeJob.setJobState(TabletReshardJob.JobState.RUNNING);

        mergeJob.runRunningJob();
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, mergeJob.getJobState());
    }

    @Test
    public void testRunRunningInProgress() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        mergeJob.setJobState(TabletReshardJob.JobState.RUNNING);
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        ReshardingPhysicalPartition reshardingPhysicalPartition =
                mergeJob.getReshardingPhysicalPartitions().values().iterator().next();
        reshardingPhysicalPartition.setCommitVersion(physicalPartition.getVisibleVersion() + 1);
        reshardingPhysicalPartition.setPublishFuture(new CompletableFuture<>());

        mergeJob.runRunningJob();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, mergeJob.getJobState());
    }

    /**
     * A publish that fails leaves the job retrying -- once the reshard transaction has committed there
     * is no rollback path -- but the retry has to be paced. While the backoff runs, a publish pass must
     * neither resubmit the doomed publish nor lose the reason it failed, which is what a job stuck in
     * RUNNING reports as its ERROR_MESSAGE.
     */
    @Test
    public void testRunRunningDefersRetryOfFailedPublish() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        mergeJob.setJobState(TabletReshardJob.JobState.RUNNING);
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        ReshardingPhysicalPartition reshardingPhysicalPartition =
                mergeJob.getReshardingPhysicalPartitions().values().iterator().next();
        reshardingPhysicalPartition.setCommitVersion(physicalPartition.getVisibleVersion() + 1);

        CompletableFuture<Map<Long, TabletRange>> failedPublish = new CompletableFuture<>();
        failedPublish.completeExceptionally(
                new TabletReshardException("Segment id overflow during tablet merge"));
        reshardingPhysicalPartition.setPublishFuture(failedPublish);

        // The pass that observes the failure is already subject to the backoff it stamps, so this one
        // pass covers what every later pass within the backoff does too.
        mergeJob.runRunningJob();

        // Still retrying, not wedged into a terminal state...
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, mergeJob.getJobState());
        // ...and the failed attempt is still the one in place: the pass did not resubmit it.
        Assertions.assertSame(failedPublish, reshardingPhysicalPartition.publishFuture);
        Assertions.assertEquals(1, reshardingPhysicalPartition.consecutivePublishFailures);
        Assertions.assertFalse(reshardingPhysicalPartition.isPublishRetryDue());
        Assertions.assertEquals("Segment id overflow during tablet merge",
                reshardingPhysicalPartition.getPublishFailureReason());
    }

    @Test
    public void testRunRunningUnknownState() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        mergeJob.setJobState(TabletReshardJob.JobState.RUNNING);
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        ReshardingPhysicalPartition reshardingPhysicalPartition =
                mergeJob.getReshardingPhysicalPartitions().values().iterator().next();
        reshardingPhysicalPartition.setCommitVersion(physicalPartition.getVisibleVersion() + 1);

        new MockUp<ReshardingPhysicalPartition>() {
            @Mock
            public ReshardingPhysicalPartition.PublishResult getPublishResult() {
                return new ReshardingPhysicalPartition.PublishResult(null, null);
            }
        };

        Assertions.assertThrows(TabletReshardException.class, mergeJob::runRunningJob);
    }

    @Test
    public void testRunCleaningNotFinished() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        mergeJob.setJobState(TabletReshardJob.JobState.CLEANING);

        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public boolean isPreviousTransactionsFinishedForReshard(
                    long endTransactionId, long dbId, List<Long> tableIds,
                    Set<Long> excludeTransactionIds) {
                return false;
            }
        };

        mergeJob.runCleaningJob();
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, mergeJob.getJobState());
    }

    @Test
    public void testRunCleaningIgnoreAnalysisException() throws Exception {
        Map<Long, ReshardingPhysicalPartition> reshardingPartitions = new HashMap<>();
        reshardingPartitions.put(-1L, new ReshardingPhysicalPartition(-1L, new HashMap<>()));
        MergeTabletJob mergeJob = new MergeTabletJob(GlobalStateMgr.getCurrentState().getNextId(),
                db.getId(), table.getId(), reshardingPartitions);
        mergeJob.setJobState(TabletReshardJob.JobState.CLEANING);
        OlapTable.OlapTableState original = table.getState();
        table.setState(OlapTable.OlapTableState.TABLET_RESHARD);

        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public boolean isPreviousTransactionsFinishedForReshard(
                    long endTransactionId, long dbId, List<Long> tableIds,
                    Set<Long> excludeTransactionIds) throws AnalysisException {
                throw new AnalysisException("mock");
            }
        };

        try {
            mergeJob.runCleaningJob();
            Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, mergeJob.getJobState());
        } finally {
            table.setState(original);
        }
    }

    @Test
    public void testRunCleaningCancelsPreviousCompactions() throws Exception {
        Map<Long, ReshardingPhysicalPartition> reshardingPartitions = new HashMap<>();
        reshardingPartitions.put(-1L, new ReshardingPhysicalPartition(-1L, new HashMap<>()));
        MergeTabletJob mergeJob = new MergeTabletJob(GlobalStateMgr.getCurrentState().getNextId(),
                db.getId(), table.getId(), reshardingPartitions);
        mergeJob.setJobState(TabletReshardJob.JobState.CLEANING);
        mergeJob.endTransactionId = 5000L;
        OlapTable.OlapTableState original = table.getState();
        table.setState(OlapTable.OlapTableState.TABLET_RESHARD);

        Set<Long> ignoredCompactionTxnIds = Set.of(7L, 8L);
        AtomicReference<Set<Long>> includePartitionIdsArg = new AtomicReference<>();
        AtomicReference<Set<Long>> excludeTxnIdsArg = new AtomicReference<>();
        boolean[] waitFinished = {false};
        new MockUp<CompactionMgr>() {
            @Mock
            public Set<Long> cancelPreviousCompactions(long endTransactionId, long dbId, long tableId,
                    Set<Long> includePartitionIds) {
                Assertions.assertEquals(5000L, endTransactionId);
                Assertions.assertEquals(db.getId(), dbId);
                Assertions.assertEquals(table.getId(), tableId);
                includePartitionIdsArg.set(includePartitionIds);
                return ignoredCompactionTxnIds;
            }
        };
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public boolean isPreviousTransactionsFinishedForReshard(
                    long endTransactionId, long dbId, List<Long> tableIds,
                    Set<Long> excludeTransactionIds) {
                excludeTxnIdsArg.set(excludeTransactionIds);
                return waitFinished[0];
            }
        };

        try {
            // Cycle 1: cancel is invoked with the reshard job's physical partitions, its returned ignored
            // txn ids are forwarded to the wait, and while the wait is unsatisfied the job stays CLEANING.
            mergeJob.runCleaningJob();
            Assertions.assertEquals(mergeJob.getReshardingPhysicalPartitions().keySet(), includePartitionIdsArg.get());
            Assertions.assertEquals(ignoredCompactionTxnIds, excludeTxnIdsArg.get());
            Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, mergeJob.getJobState());

            // Cycle 2: once the remaining transactions have drained, CLEANING completes.
            waitFinished[0] = true;
            mergeJob.runCleaningJob();
            Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, mergeJob.getJobState());
        } finally {
            table.setState(original);
        }
    }

    @Test
    public void testRunAbortingJobCatch() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        new MockUp<MergeTabletJob>() {
            @Mock
            protected void unregisterReshardingTablets() {
                throw new RuntimeException("mock");
            }
        };
        mergeJob.setJobState(TabletReshardJob.JobState.ABORTING);
        mergeJob.runAbortingJob();
        Assertions.assertEquals(TabletReshardJob.JobState.ABORTED, mergeJob.getJobState());
    }

    @Test
    public void testReplayAbortingAndAborted() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        mergeJob.replayAbortingJob();
        mergeJob.setJobState(TabletReshardJob.JobState.ABORTED);
        mergeJob.replayAbortedJob();
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
    }

    @Test
    public void testRegisterReshardingTabletsOnRestart() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();

        mergeJob.setJobState(TabletReshardJob.JobState.PENDING);
        mergeJob.registerReshardingTabletsOnRestart();
        ReshardingTablet sample = mergeJob.getReshardingPhysicalPartitions().values().iterator().next()
                .getReshardingIndexes().values().iterator().next().getReshardingTablets().get(0);
        GlobalStateMgr.getCurrentState().getTabletReshardJobMgr()
                .unregisterReshardingTablet(sample.getOldTabletIds().get(0));
        Assertions.assertNull(GlobalStateMgr.getCurrentState().getTabletReshardJobMgr()
                .getReshardingTablet(sample.getOldTabletIds().get(0), 1));

        mergeJob.setJobState(TabletReshardJob.JobState.RUNNING);
        mergeJob.registerReshardingTabletsOnRestart();
        Assertions.assertNotNull(GlobalStateMgr.getCurrentState().getTabletReshardJobMgr()
                .getReshardingTablet(sample.getOldTabletIds().get(0), 1));

        mergeJob.unregisterReshardingTablets();
    }

    @Test
    public void testToStringAndGetInfo() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        mergeJob.errorMessage = "err";
        mergeJob.transactionId = 7;
        mergeJob.endTransactionId = 9;
        mergeJob.setJobState(TabletReshardJob.JobState.FINISHED);
        String desc = mergeJob.toString();
        Assertions.assertTrue(desc.contains("error_message"));
        Assertions.assertNotNull(mergeJob.getInfo());

        MergeTabletJob runningJob = createMergeTabletReshardJob();
        String runningDesc = runningJob.toString();
        Assertions.assertTrue(runningDesc.contains("state_started_time"));

        MergeTabletJob invalidJob = new MergeTabletJob(1, -1, -1, new HashMap<>());
        Assertions.assertNotNull(invalidJob.getInfo());

        MergeTabletJob invalidTableJob = new MergeTabletJob(2, db.getId(), -1, new HashMap<>());
        Assertions.assertNotNull(invalidTableJob.getInfo());
    }

    @Test
    public void testSetTableStateMismatch() throws Exception {
        // The table-state reservation moved to init() (admission). When the table is not NORMAL,
        // init() fail-fasts with a StarRocksException instead of admitting a doomed job.
        OlapTable.OlapTableState original = table.getState();
        table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
        try {
            MergeTabletJob mergeJob = new MergeTabletJob(GlobalStateMgr.getCurrentState().getNextId(),
                    db.getId(), table.getId(), new HashMap<>());
            Assertions.assertThrows(StarRocksException.class, mergeJob::init);
        } finally {
            table.setState(original);
        }
    }

    @Test
    public void testPublishVersionThrows() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        new MockUp<Utils>() {
            @Mock
            public void publishVersion(List<Tablet> tablets, TxnInfoPB txnInfo,
                                       long baseVersion, long newVersion, Map<Long, Double> compactionScores,
                                       Map<Long, TabletRange> tabletRanges,
                                       ComputeResource computeResource,
                                       Map<Long, com.starrocks.proto.TabletStatPB> tabletStats,
                                       boolean useAggregatePublish,
                                       List<VectorIndexBuildInfoPB> vectorIndexBuildInfos,
                                       boolean preferSharedInitialMetadata) throws Exception {
                throw new RuntimeException("mock");
            }
        };

        Assertions.assertThrows(TabletReshardException.class,
                () -> Deencapsulation.invoke(mergeJob, "publishVersion", List.of(), 2L, false,
                        WarehouseManager.DEFAULT_RESOURCE, false));
    }

    @Test
    public void testRunRunningUsesBackgroundComputeResource() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        mergeJob.init();
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        ComputeResource expectedResource = WarehouseComputeResource.of(10010L);
        AtomicReference<ComputeResource> actualResource = new AtomicReference<>();

        new MockUp<WarehouseManager>() {
            @Mock
            public ComputeResource getBackgroundComputeResource(long tableId) {
                Assertions.assertEquals(table.getId(), tableId);
                return expectedResource;
            }
        };

        AtomicReference<Boolean> actualPreferSharedInitialMetadata = new AtomicReference<>();
        new MockUp<Utils>() {
            @Mock
            public void publishVersion(List<Tablet> tablets, TxnInfoPB txnInfo,
                                       long baseVersion, long newVersion, Map<Long, Double> compactionScores,
                                       Map<Long, TabletRange> tabletRanges,
                                       ComputeResource computeResource,
                                       Map<Long, com.starrocks.proto.TabletStatPB> tabletStats,
                                       boolean useAggregatePublish,
                                       List<VectorIndexBuildInfoPB> vectorIndexBuildInfos,
                                       boolean preferSharedInitialMetadata) {
                actualResource.set(computeResource);
                actualPreferSharedInitialMetadata.set(preferSharedInitialMetadata);
            }
        };

        // Isolate the publish-resource assertion from StarOS shard creation (which would otherwise run
        // against the mocked synthetic warehouse and fail).
        new MockUp<StarOSAgent>() {
            @Mock
            public void createShardsForMerge(Map<Long, List<Long>> newToOldShardIds,
                                             Map<Long, List<Long>> newShardIdToGroupIds, FilePathInfo pathInfo,
                                             FileCacheInfo cacheInfo, Map<String, String> properties,
                                             ComputeResource computeResource) {
            }
        };

        try {
            mergeJob.run();
            Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, mergeJob.getJobState());
            Assertions.assertSame(expectedResource, actualResource.get());
            // The job must forward exactly what the predicate says for THIS partition at the publish's base
            // version (visibleVersion == commitVersion - 1). The shared test table may already be past
            // version 1 here. This only checks that the publish forwards what the predicate computes; the
            // predicate's own cases live in UtilsTest.
            Assertions.assertEquals(
                    Utils.preferSharedInitialMetadata(table, physicalPartition, physicalPartition.getVisibleVersion()),
                    actualPreferSharedInitialMetadata.get());
        } finally {
            mergeJob.replayAbortedJob();
            physicalPartition.setNextVersion(physicalPartition.getVisibleVersion() + 1);
        }
    }

    @Test
    public void testPrivateHelpersWithMissingPartitions() throws Exception {
        Map<Long, ReshardingPhysicalPartition> missingPartition = new HashMap<>();
        missingPartition.put(-1L, new ReshardingPhysicalPartition(-1L, new HashMap<>()));
        MergeTabletJob addIndexJob = new MergeTabletJob(GlobalStateMgr.getCurrentState().getNextId(),
                db.getId(), table.getId(), missingPartition);
        Deencapsulation.invoke(addIndexJob, "addNewMaterializedIndexes");

        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();
        ReshardingMaterializedIndex badIndex = new ReshardingMaterializedIndex(-1L,
                new MaterializedIndex(GlobalStateMgr.getCurrentState().getNextId(),
                        oldIndex.getMetaId(), IndexState.NORMAL, oldIndex.getShardGroupId()),
                new ArrayList<>());
        Map<Long, ReshardingMaterializedIndex> reshardingIndexes = new HashMap<>();
        reshardingIndexes.put(badIndex.getMaterializedIndexId(), badIndex);
        Map<Long, ReshardingPhysicalPartition> reshardingPartitions = new HashMap<>();
        reshardingPartitions.put(-1L, new ReshardingPhysicalPartition(-1L, new HashMap<>()));
        reshardingPartitions.put(physicalPartition.getId(),
                new ReshardingPhysicalPartition(physicalPartition.getId(), reshardingIndexes));
        MergeTabletJob removeIndexJob = new MergeTabletJob(GlobalStateMgr.getCurrentState().getNextId(),
                db.getId(), table.getId(), reshardingPartitions);
        Deencapsulation.invoke(removeIndexJob, "removeOldMaterializedIndexes");
    }

    @Test
    public void testGetLockedTableNotFound() throws Exception {
        // A dropped table follows the existing abort path, preserving the original failure context. The table id
        // is a real one that no table holds: the job takes the table lock before it looks the table up, and the
        // lock-target check rejects a placeholder id such as -1.
        MergeTabletJob mergeJob = new MergeTabletJob(GlobalStateMgr.getCurrentState().getNextId(),
                db.getId(), GlobalStateMgr.getCurrentState().getNextId(), new HashMap<>());
        mergeJob.run();
        String originalError = mergeJob.getErrorMessage();
        Assertions.assertTrue(originalError.startsWith("Table not found"));
        mergeJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.ABORTED, mergeJob.getJobState());
        Assertions.assertEquals(originalError, mergeJob.getErrorMessage());
    }

    @Test
    public void testReplayMergeTabletReshardJob() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        Assertions.assertNotNull(mergeJob);

        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex materializedIndex = physicalPartition.getLatestBaseIndex();
        long oldVersion = physicalPartition.getVisibleVersion();

        // Replay paths do not call createShardsOnStarOS, but in production the original
        // leader's runPendingJob did. Mirror that here so every tablet inserted into the
        // FE catalog by replay has a backing staros shard for the subsequent tests
        // sharing the static table fixture.
        mergeJob.createShardsOnStarOS();

        Assertions.assertEquals(TabletReshardJob.JobState.PENDING, mergeJob.getJobState());
        mergeJob.replay();
        // replayPendingJob now performs the table reservation (moved here from replayPreparingJob).
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, table.getState());

        mergeJob.setJobState(TabletReshardJob.JobState.PREPARING);
        mergeJob.replay();
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, table.getState());

        mergeJob.setJobState(TabletReshardJob.JobState.RUNNING);
        mergeJob.replay();

        mergeJob.setJobState(TabletReshardJob.JobState.CLEANING);
        mergeJob.replay();

        mergeJob.setJobState(TabletReshardJob.JobState.FINISHED);
        mergeJob.replay();
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());

        long newVersion = physicalPartition.getVisibleVersion();
        Assertions.assertEquals(oldVersion + 1, newVersion);

        MaterializedIndex newMaterializedIndex = physicalPartition.getLatestBaseIndex();
        Assertions.assertNotEquals(materializedIndex, newMaterializedIndex);
    }

    @Test
    public void testAbortMergeTabletReshardJob() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        Assertions.assertNotNull(mergeJob);

        // Admission reserves the table; abort must release it back to NORMAL.
        mergeJob.init();
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, table.getState());

        mergeJob.abort("test abort");
        Assertions.assertEquals(TabletReshardJob.JobState.ABORTING, mergeJob.getJobState());

        mergeJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.ABORTED, mergeJob.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
    }

    @Test
    public void testMergeTabletJobFactoryWithTabletGroups() throws Exception {
        ensureTabletCount(3);
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();

        List<Tablet> orderedTablets = new ArrayList<>(oldIndex.getTablets());
        long firstTabletId = orderedTablets.get(0).getId();
        long secondTabletId = orderedTablets.get(1).getId();

        TabletGroupList tabletGroupList = new TabletGroupList(List.of(List.of(firstTabletId, secondTabletId)));
        MergeTabletClause clause = new MergeTabletClause(null, tabletGroupList, null);
        MergeTabletJobFactory factory = new MergeTabletJobFactory(db, table, clause);
        MergeTabletJob mergeJob = (MergeTabletJob) factory.createTabletReshardJob();

        ReshardingPhysicalPartition reshardingPartition =
                mergeJob.getReshardingPhysicalPartitions().get(physicalPartition.getId());
        Assertions.assertNotNull(reshardingPartition);
        ReshardingMaterializedIndex reshardingIndex =
                reshardingPartition.getReshardingIndexes().get(oldIndex.getId());
        Assertions.assertNotNull(reshardingIndex);

        MergingTablet mergingTablet = null;
        for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
            if (reshardingTablet.getMergingTablet() != null) {
                mergingTablet = reshardingTablet.getMergingTablet();
                break;
            }
        }
        Assertions.assertNotNull(mergingTablet);
        Assertions.assertEquals(List.of(firstTabletId, secondTabletId), mergingTablet.getOldTabletIds());

        int oldTabletCount = oldIndex.getTablets().size();
        int newTabletCount = reshardingIndex.getMaterializedIndex().getTablets().size();
        Assertions.assertEquals(oldTabletCount - 1, newTabletCount);
    }

    @Test
    public void testCleaningClearsPlacementPreferenceBeforeFinishing() throws Exception {
        ensureTabletCount(3);
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();
        List<Tablet> orderedTablets = new ArrayList<>(oldIndex.getTablets());
        TabletGroupList tabletGroupList = new TabletGroupList(
                List.of(List.of(orderedTablets.get(0).getId(), orderedTablets.get(1).getId())));
        MergeTabletClause clause = new MergeTabletClause(null, tabletGroupList, null);
        MergeTabletJobFactory factory = new MergeTabletJobFactory(db, table, clause);
        MergeTabletJob mergeJob = (MergeTabletJob) factory.createTabletReshardJob();

        mergeJob.init();   // reserves the table: NORMAL -> TABLET_RESHARD
        try {
            mergeJob.setJobState(TabletReshardJob.JobState.CLEANING);
            mergeJob.endTransactionId = 5000L;

            new MockUp<CompactionMgr>() {
                @Mock
                public Set<Long> cancelPreviousCompactions(long endTransactionId, long dbId, long tableId,
                        Set<Long> includePartitionIds) {
                    return Set.of();
                }
            };
            new MockUp<GlobalTransactionMgr>() {
                @Mock
                public boolean isPreviousTransactionsFinishedForReshard(long endTransactionId, long dbId,
                        List<Long> tableIds, Set<Long> excludeTransactionIds) {
                    return true;
                }
            };

            AtomicReference<List<List<Long>>> cleared = new AtomicReference<>();
            AtomicReference<TabletReshardJob.JobState> stateAtCall = new AtomicReference<>();
            AtomicInteger calls = new AtomicInteger();
            new MockUp<StarOSAgent>() {
                @Mock
                public void clearPlacementPreference(List<List<Long>> preferenceMembers) {
                    calls.incrementAndGet();
                    cleared.set(new ArrayList<>(preferenceMembers));
                    stateAtCall.set(mergeJob.getJobState());
                }
            };

            List<List<Long>> expected = new ArrayList<>();
            for (ReshardingPhysicalPartition partition : mergeJob.getReshardingPhysicalPartitions().values()) {
                for (ReshardingMaterializedIndex index : partition.getReshardingIndexes().values()) {
                    for (ReshardingTablet tablet : index.getReshardingTablets()) {
                        for (long oldId : tablet.getOldTabletIds()) {
                            for (long newId : tablet.getNewTabletIds()) {
                                expected.add(List.of(oldId, newId));
                            }
                        }
                    }
                }
            }
            Assertions.assertFalse(expected.isEmpty(), "test fixture must produce preference members");

            mergeJob.runCleaningJob();

            Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, mergeJob.getJobState());
            Assertions.assertEquals(1, calls.get(), "the finish path must clear the pin exactly once");
            Assertions.assertEquals(expected, cleared.get());
            Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, stateAtCall.get(),
                    "the pin must be cleared before the job is marked FINISHED");
        } finally {
            if (table.getState() == OlapTable.OlapTableState.TABLET_RESHARD) {
                mergeJob.replayAbortedJob();   // restores NORMAL on the shared table fixture
            }
        }
    }

    @Test
    public void testMergeTabletJobFactoryAutoMergeBySize() throws Exception {
        ensureTabletCount(3);
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();

        List<Tablet> orderedTablets = new ArrayList<>(oldIndex.getTablets());
        long visibleVersionTime = physicalPartition.getVisibleVersionTime();
        for (int i = 0; i < orderedTablets.size(); i++) {
            LakeTablet tablet = (LakeTablet) orderedTablets.get(i);
            if (i == 0) {
                tablet.setDataSize(40L);
            } else if (i == 1) {
                tablet.setDataSize(60L);
            } else {
                tablet.setDataSize(200L);
            }
            tablet.setDataSizeUpdateTime(visibleVersionTime);
        }

        MergeTabletClause clause = new MergeTabletClause();
        clause.setTabletReshardTargetSize(100L);
        MergeTabletJobFactory factory = new MergeTabletJobFactory(db, table, clause);
        MergeTabletJob mergeJob = (MergeTabletJob) factory.createTabletReshardJob();

        ReshardingPhysicalPartition reshardingPartition =
                mergeJob.getReshardingPhysicalPartitions().get(physicalPartition.getId());
        Assertions.assertNotNull(reshardingPartition);
        ReshardingMaterializedIndex reshardingIndex =
                reshardingPartition.getReshardingIndexes().get(oldIndex.getId());
        Assertions.assertNotNull(reshardingIndex);

        MergingTablet mergingTablet = null;
        for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
            if (reshardingTablet.getMergingTablet() != null) {
                mergingTablet = reshardingTablet.getMergingTablet();
                break;
            }
        }
        Assertions.assertNotNull(mergingTablet);
        Assertions.assertEquals(List.of(orderedTablets.get(0).getId(), orderedTablets.get(1).getId()),
                mergingTablet.getOldTabletIds());
    }

    @Test
    public void testMergeTabletJobFactoryAutoMergeStopsAtTargetSize() throws Exception {
        ensureTabletCount(4);
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();

        List<Tablet> orderedTablets = new ArrayList<>(oldIndex.getTablets());
        long visibleVersionTime = physicalPartition.getVisibleVersionTime();
        for (Tablet orderedTablet : orderedTablets) {
            LakeTablet tablet = (LakeTablet) orderedTablet;
            tablet.setDataSize(40L);
            tablet.setDataSizeUpdateTime(visibleVersionTime);
        }

        MergeTabletClause clause = new MergeTabletClause();
        clause.setTabletReshardTargetSize(100L);
        MergeTabletJobFactory factory = new MergeTabletJobFactory(db, table, clause);
        MergeTabletJob mergeJob = (MergeTabletJob) factory.createTabletReshardJob();

        ReshardingPhysicalPartition reshardingPartition =
                mergeJob.getReshardingPhysicalPartitions().get(physicalPartition.getId());
        Assertions.assertNotNull(reshardingPartition);
        ReshardingMaterializedIndex reshardingIndex =
                reshardingPartition.getReshardingIndexes().get(oldIndex.getId());
        Assertions.assertNotNull(reshardingIndex);

        List<List<Long>> mergedTabletGroups = new ArrayList<>();
        for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
            if (reshardingTablet.getMergingTablet() != null) {
                mergedTabletGroups.add(reshardingTablet.getMergingTablet().getOldTabletIds());
            }
        }

        Assertions.assertEquals(List.of(
                List.of(orderedTablets.get(0).getId(), orderedTablets.get(1).getId()),
                List.of(orderedTablets.get(2).getId(), orderedTablets.get(3).getId())),
                mergedTabletGroups);
    }

    @Test
    public void testMergeTabletJobFactoryAutoMergeSkipsStaleTablet() throws Exception {
        ensureTabletCount(3);
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();

        List<Tablet> orderedTablets = new ArrayList<>(oldIndex.getTablets());
        long visibleVersionTime = physicalPartition.getVisibleVersionTime();
        for (int i = 0; i < orderedTablets.size(); i++) {
            LakeTablet tablet = (LakeTablet) orderedTablets.get(i);
            if (i == 0) {
                tablet.setDataSize(40L);
                tablet.setDataSizeUpdateTime(visibleVersionTime);
            } else if (i == 1) {
                tablet.setDataSize(40L);
                tablet.setDataSizeUpdateTime(visibleVersionTime - 1);
            } else {
                tablet.setDataSize(200L);
                tablet.setDataSizeUpdateTime(visibleVersionTime);
            }
        }

        MergeTabletClause clause = new MergeTabletClause();
        clause.setTabletReshardTargetSize(100L);
        MergeTabletJobFactory factory = new MergeTabletJobFactory(db, table, clause);
        // An empty plan caused by STALE statistics is transient, not deterministic: a compaction
        // publish advances visibleVersionTime without touching dataVersion, so the next statistics
        // pass can make this very same plan non-empty. It must therefore NOT be an
        // EmptyReshardPlanException, which TabletReshardJobMgr latches -- latching it would suppress
        // the merge until the layout or configuration changed, which a stats refresh does not do.
        StarRocksException thrown =
                Assertions.assertThrows(StarRocksException.class, factory::createTabletReshardJob);
        Assertions.assertFalse(thrown instanceof EmptyReshardPlanException,
                "a stale-statistics empty plan must stay retriable, got: " + thrown);
        Assertions.assertTrue(thrown.getMessage().contains("statistics are stale"),
                "expected the stale-stats reason, got: " + thrown.getMessage());
    }

    /**
     * pairThresh = ceil(0.8 * targetSize) is now distinct from mergeGroupCap = targetSize.
     * A tablet whose size is in [pairThresh, targetSize) must be excluded from merging
     * (it's already close enough to the target band that merging it produces an output that
     * would land near or above splitThreshold = ceil(1.5 * targetSize)).
     */
    @Test
    public void testMergeTabletJobFactoryExcludesTabletAtPairThreshold() throws Exception {
        ensureTabletCount(4);
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();

        List<Tablet> orderedTablets = new ArrayList<>(oldIndex.getTablets());
        long visibleVersionTime = physicalPartition.getVisibleVersionTime();
        // targetSize = 100, pairThresh = 80, mergeCap = 100
        // sizes: [40, 90, 30, 30]
        // - 40 < 80, group=[40] size=40
        // - 90 >= 80 (pairThresh), flush group of size 1 (dropped), reset
        // - 30 < 80, group=[30] size=30
        // - 30 < 80, group=[30,30] size=60
        // - end: flush [30,30]
        // Expected merge groups: [[30, 30]]; the 90-byte tablet is the exclusion under test.
        long[] sizes = {40L, 90L, 30L, 30L};
        for (int i = 0; i < orderedTablets.size(); i++) {
            LakeTablet tablet = (LakeTablet) orderedTablets.get(i);
            // Tablets beyond the first 4 get a large size so they are excluded from merging
            // (>= pairThresh = 80) and do not affect the expected merge groups.
            tablet.setDataSize(i < sizes.length ? sizes[i] : 200L);
            tablet.setDataSizeUpdateTime(visibleVersionTime);
        }

        MergeTabletClause clause = new MergeTabletClause();
        clause.setTabletReshardTargetSize(100L);
        MergeTabletJobFactory factory = new MergeTabletJobFactory(db, table, clause);
        MergeTabletJob mergeJob = (MergeTabletJob) factory.createTabletReshardJob();

        ReshardingPhysicalPartition reshardingPartition =
                mergeJob.getReshardingPhysicalPartitions().get(physicalPartition.getId());
        Assertions.assertNotNull(reshardingPartition);
        ReshardingMaterializedIndex reshardingIndex =
                reshardingPartition.getReshardingIndexes().get(oldIndex.getId());
        Assertions.assertNotNull(reshardingIndex);

        List<List<Long>> mergedTabletGroups = new ArrayList<>();
        for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
            if (reshardingTablet.getMergingTablet() != null) {
                mergedTabletGroups.add(reshardingTablet.getMergingTablet().getOldTabletIds());
            }
        }

        Assertions.assertEquals(List.of(
                        List.of(orderedTablets.get(2).getId(), orderedTablets.get(3).getId())),
                mergedTabletGroups);
    }

    @Test
    public void testMergeTabletJobFactoryRejectNegativeTargetSize() throws Exception {
        MergeTabletClause clause = new MergeTabletClause();
        clause.setTabletReshardTargetSize(-1L);
        MergeTabletJobFactory factory = new MergeTabletJobFactory(db, table, clause);
        Assertions.assertThrows(StarRocksException.class, factory::createTabletReshardJob);
    }

    @Test
    public void testMergeTabletJobFactoryStopsAtParallelismFloor() throws Exception {
        ensureTabletCount(5);
        // floor = parallelismFloor(4, 1024) = max(2, min(4, 1024)) = 4; 5 tiny fresh tablets
        // => budget = 5 - 4 = 1 => exactly one adjacent pair may merge, the rest must stay split.
        new MockUp<TabletReshardUtils>() {
            @Mock
            public static int computeNodeCount(ComputeResource computeResource) {
                return 4;
            }
        };

        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();
        List<Tablet> orderedTablets = new ArrayList<>(oldIndex.getTablets());
        long visibleVersionTime = physicalPartition.getVisibleVersionTime();
        for (Tablet orderedTablet : orderedTablets) {
            LakeTablet tablet = (LakeTablet) orderedTablet;
            tablet.setDataSize(10L);
            tablet.setDataSizeUpdateTime(visibleVersionTime);
        }

        MergeTabletClause clause = new MergeTabletClause();
        clause.setTabletReshardTargetSize(100L);
        MergeTabletJobFactory factory = new MergeTabletJobFactory(db, table, clause);
        MergeTabletJob mergeJob = (MergeTabletJob) factory.createTabletReshardJob();

        ReshardingMaterializedIndex reshardingIndex = mergeJob.getReshardingPhysicalPartitions()
                .get(physicalPartition.getId()).getReshardingIndexes().get(oldIndex.getId());
        Assertions.assertNotNull(reshardingIndex);

        List<List<Long>> mergedTabletGroups = new ArrayList<>();
        for (ReshardingTablet reshardingTablet : reshardingIndex.getReshardingTablets()) {
            if (reshardingTablet.getMergingTablet() != null) {
                mergedTabletGroups.add(reshardingTablet.getMergingTablet().getOldTabletIds());
            }
        }
        Assertions.assertEquals(
                List.of(List.of(orderedTablets.get(0).getId(), orderedTablets.get(1).getId())),
                mergedTabletGroups);
    }

    @Test
    public void testMergeTabletJobFactoryNoMergeBelowParallelismFloor() throws Exception {
        ensureTabletCount(3);
        // floor = parallelismFloor(5, 1024) = max(2, min(5, 1024)) = 5 > 3 tablets
        // => budget = 3 - 5 <= 0 => nothing merges.
        new MockUp<TabletReshardUtils>() {
            @Mock
            public static int computeNodeCount(ComputeResource computeResource) {
                return 5;
            }
        };

        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();
        long visibleVersionTime = physicalPartition.getVisibleVersionTime();
        for (Tablet orderedTablet : oldIndex.getTablets()) {
            LakeTablet tablet = (LakeTablet) orderedTablet;
            tablet.setDataSize(10L);
            tablet.setDataSizeUpdateTime(visibleVersionTime);
        }

        MergeTabletClause clause = new MergeTabletClause();
        clause.setTabletReshardTargetSize(100L);
        MergeTabletJobFactory factory = new MergeTabletJobFactory(db, table, clause);
        Assertions.assertThrows(StarRocksException.class, factory::createTabletReshardJob);
    }

    @Test
    public void testManualTabletGroupMergeSkipsParallelismFloorLookup() throws Exception {
        ensureTabletCount(3);
        // Explicit tablet-group merges must NOT consult the warehouse CN count; even if the lookup
        // throws, the manual merge still succeeds (the floor only applies to size-based auto-merge).
        new MockUp<TabletReshardUtils>() {
            @Mock
            public static int computeNodeCount(ComputeResource computeResource) {
                throw new RuntimeException("CN lookup must not be called for manual tablet-group merge");
            }
        };

        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();
        List<Tablet> orderedTablets = new ArrayList<>(oldIndex.getTablets());
        long firstTabletId = orderedTablets.get(0).getId();
        long secondTabletId = orderedTablets.get(1).getId();

        TabletGroupList tabletGroupList = new TabletGroupList(List.of(List.of(firstTabletId, secondTabletId)));
        MergeTabletClause clause = new MergeTabletClause(null, tabletGroupList, null);
        MergeTabletJobFactory factory = new MergeTabletJobFactory(db, table, clause);
        MergeTabletJob mergeJob = (MergeTabletJob) factory.createTabletReshardJob();

        Assertions.assertNotNull(mergeJob.getReshardingPhysicalPartitions().get(physicalPartition.getId()));
    }

    @Test
    public void testTabletHoldingSharedFilesSeparatesItsNeighbours() throws Exception {
        // Fixture: three small, fresh, adjacent tablets on an isolated table -- each independently a
        // merge candidate, so only the shared-file state under test decides whether the middle one is
        // admitted.
        MergeCandidateFixture fx = newMergeCandidateFixture(3);
        List<Tablet> tablets = fx.index().getTablets();
        ((LakeTablet) tablets.get(1)).setHasSharedFiles(true);
        ((LakeTablet) tablets.get(0)).setHasSharedFiles(false);
        ((LakeTablet) tablets.get(2)).setHasSharedFiles(false);

        List<List<Long>> groups = Deencapsulation.invoke(
                fx.factory(), "createMergeTabletGroups", fx.physicalPartition(), fx.index(), fx.targetSize(),
                fx.parallelismFloor(), ColocateRangeUtils.Classifier.class);

        // The blocked tablet must not just be absent from every group -- its two neighbours, which are
        // NOT adjacent to each other once the blocked tablet sits between them, must never end up
        // bridged into the same group either. A regression that dropped the group flush on the blocked
        // branch would still pass a check for "group excludes tablets.get(1)" while doing exactly that.
        long firstNeighbourId = tablets.get(0).getId();
        long secondNeighbourId = tablets.get(2).getId();
        for (List<Long> group : groups) {
            Assertions.assertFalse(group.contains(tablets.get(1).getId()));
            Assertions.assertFalse(group.contains(firstNeighbourId) && group.contains(secondNeighbourId),
                    "group must not bridge the blocked tablet's two neighbours: " + group);
        }
        // For this fixture the flush leaves both neighbours as singleton runs, and
        // flushMergeTabletGroup drops any group under two members, so the correct result here is no
        // groups at all.
        Assertions.assertTrue(groups.isEmpty());
    }

    @Test
    public void testUnknownSharedFileStateIsNotAMergeCandidate() throws Exception {
        // No collection has reported yet. Missing evidence must fail closed: a planned merge job's
        // transaction is already committed by publish time, so an admitted bad merge has no fallback.
        MergeCandidateFixture fx = newMergeCandidateFixture(3);

        List<List<Long>> groups = Deencapsulation.invoke(
                fx.factory(), "createMergeTabletGroups", fx.physicalPartition(), fx.index(), fx.targetSize(),
                fx.parallelismFloor(), ColocateRangeUtils.Classifier.class);

        Assertions.assertTrue(groups.isEmpty());
    }

    @Test
    public void testCleanTabletsStillFormAGroup() throws Exception {
        // Guard against the filter being too aggressive.
        MergeCandidateFixture fx = newMergeCandidateFixture(3);
        for (Tablet t : fx.index().getTablets()) {
            ((LakeTablet) t).setHasSharedFiles(false);
        }

        List<List<Long>> groups = Deencapsulation.invoke(
                fx.factory(), "createMergeTabletGroups", fx.physicalPartition(), fx.index(), fx.targetSize(),
                fx.parallelismFloor(), ColocateRangeUtils.Classifier.class);

        Assertions.assertFalse(groups.isEmpty());
    }

    @Test
    public void testExplicitMergeRejectsTabletHoldingSharedFiles() throws Exception {
        // ALTER ... MERGE TABLETS takes the tabletGroupList branch and never reaches
        // createMergeTabletGroups. Silently dropping the group would be worse than an error: the user
        // asked for this specific merge.
        MergeCandidateFixture fx = newMergeCandidateFixture(2);
        List<Tablet> tablets = fx.index().getTablets();
        ((LakeTablet) tablets.get(0)).setHasSharedFiles(true);
        ((LakeTablet) tablets.get(1)).setHasSharedFiles(false);

        MergeTabletClause clause = newExplicitMergeClause(
                List.of(List.of(tablets.get(0).getId(), tablets.get(1).getId())));
        MergeTabletJobFactory explicitFactory = new MergeTabletJobFactory(db, fx.table(), clause);

        StarRocksException e = Assertions.assertThrows(StarRocksException.class,
                explicitFactory::createTabletReshardJob);
        Assertions.assertTrue(e.getMessage().contains(String.valueOf(tablets.get(0).getId())));
    }

    @Test
    public void testExplicitMergeRejectsUnknownSharedFileState() throws Exception {
        MergeCandidateFixture fx = newMergeCandidateFixture(2);
        List<Tablet> tablets = fx.index().getTablets();
        // Leave both at UNKNOWN.
        MergeTabletClause clause = newExplicitMergeClause(
                List.of(List.of(tablets.get(0).getId(), tablets.get(1).getId())));
        MergeTabletJobFactory explicitFactory = new MergeTabletJobFactory(db, fx.table(), clause);

        Assertions.assertThrows(StarRocksException.class, explicitFactory::createTabletReshardJob);
    }

    @Test
    public void testInitRejectsSourceThatRegainedSharedFilesAfterSelection() throws Exception {
        // MergeTabletJobFactory proves each source clean while holding only a READ lock, and
        // releases it before init() takes the WRITE lock that reserves the table. Simulate
        // something setting a source's shared-file flag in that window: the job must not be
        // admitted, and the table must not be left in TABLET_RESHARD, because this merge's
        // transaction is already committed by publish time and a wrongly admitted group has no
        // fallback.
        MergeCandidateFixture fx = newMergeCandidateFixture(2);
        List<Tablet> tablets = fx.index().getTablets();
        for (Tablet t : tablets) {
            ((LakeTablet) t).setHasSharedFiles(false);
        }

        MergeTabletClause clause = newExplicitMergeClause(
                List.of(List.of(tablets.get(0).getId(), tablets.get(1).getId())));
        MergeTabletJobFactory factory = new MergeTabletJobFactory(db, fx.table(), clause);
        MergeTabletJob mergeJob = (MergeTabletJob) factory.createTabletReshardJob();

        ((LakeTablet) tablets.get(0)).setHasSharedFiles(true);

        Assertions.assertThrows(StarRocksException.class, mergeJob::init);
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, fx.table().getState());
    }

    @Test
    public void testSharedFilesEmptyPlanStaysRetriable() throws Exception {
        // Compaction clears shared flags without changing layout or dataVersion, so an empty plan
        // caused by shared/unknown state must NOT be latched as deterministic -- otherwise merge is
        // never re-armed after compaction.
        MergeCandidateFixture fx = newMergeCandidateFixture(3);
        for (Tablet t : fx.index().getTablets()) {
            ((LakeTablet) t).setHasSharedFiles(true);
        }

        Exception e = Assertions.assertThrows(Exception.class, fx.factory()::createTabletReshardJob);
        Assertions.assertFalse(e instanceof EmptyReshardPlanException);
        Assertions.assertInstanceOf(StarRocksException.class, e);
    }

    @Test
    public void testMetricCountsOnlyOtherwiseEligibleTablets() throws Exception {
        boolean savedHasInit = MetricRepo.hasInit;
        LongCounterMetric savedCounter = MetricRepo.COUNTER_TABLET_RESHARD_MERGE_CANDIDATE_BLOCKED;
        MetricRepo.COUNTER_TABLET_RESHARD_MERGE_CANDIDATE_BLOCKED = new LongCounterMetric(
                "tablet_reshard_merge_candidate_blocked", MetricUnit.NOUNIT, "test");
        MetricRepo.hasInit = true;
        try {
            // The counter means "otherwise-eligible tablets blocked by merge-blocking shared files or
            // a missing observation". Without this test, moving the increment above the size/staleness
            // gates would go undetected and the number would silently become uninterpretable.
            MergeCandidateFixture fx = newMergeCandidateFixture(3);
            List<Tablet> tablets = fx.index().getTablets();
            ((LakeTablet) tablets.get(0)).setHasSharedFiles(true);   // blocked, otherwise eligible
            ((LakeTablet) tablets.get(1)).setHasSharedFiles(true);
            ((LakeTablet) tablets.get(1)).setDataSizeUpdateTime(0L);  // ALSO stale -> must not count
            ((LakeTablet) tablets.get(2)).setHasSharedFiles(false);

            Deencapsulation.invoke(fx.factory(), "createMergeTabletGroups", fx.physicalPartition(), fx.index(),
                    fx.targetSize(), fx.parallelismFloor(), ColocateRangeUtils.Classifier.class);

            Assertions.assertEquals(1L,
                    MetricRepo.COUNTER_TABLET_RESHARD_MERGE_CANDIDATE_BLOCKED.getValue().longValue());
        } finally {
            MetricRepo.hasInit = savedHasInit;
            MetricRepo.COUNTER_TABLET_RESHARD_MERGE_CANDIDATE_BLOCKED = savedCounter;
        }
    }

    @Test
    public void testMetricSkipsDirtyTabletAfterBudgetExhausted() throws Exception {
        boolean savedHasInit = MetricRepo.hasInit;
        LongCounterMetric savedCounter = MetricRepo.COUNTER_TABLET_RESHARD_MERGE_CANDIDATE_BLOCKED;
        MetricRepo.COUNTER_TABLET_RESHARD_MERGE_CANDIDATE_BLOCKED = new LongCounterMetric(
                "tablet_reshard_merge_candidate_blocked", MetricUnit.NOUNIT, "test");
        MetricRepo.hasInit = true;
        try {
            // 5 tablets with a parallelism floor of 3 => mergeBudget = 5 - 3 = 2. The first clean
            // tablet is a free first member; the second and third each cost one unit of budget, which
            // exhausts it exactly when the group [t0, t1, t2] reaches 3 members. Tablet 3 (dirty) then
            // hits the group non-empty, budget-exhausted case and flushes that group. Tablet 4 (dirty)
            // is reached with the group reset to empty and the budget still exhausted -- the case the
            // old (currentTabletGroup.isEmpty() || mergeBudget > 0) guard got wrong, since an empty
            // group made it count a tablet that could never have joined an emitted (>=2) group. Neither
            // tablet may inflate the counter.
            MergeCandidateFixture fx = newMergeCandidateFixture(5);
            List<Tablet> tablets = fx.index().getTablets();
            ((LakeTablet) tablets.get(0)).setHasSharedFiles(false);
            ((LakeTablet) tablets.get(1)).setHasSharedFiles(false);
            ((LakeTablet) tablets.get(2)).setHasSharedFiles(false);
            ((LakeTablet) tablets.get(3)).setHasSharedFiles(true);
            ((LakeTablet) tablets.get(4)).setHasSharedFiles(true);

            Deencapsulation.invoke(fx.factory(), "createMergeTabletGroups", fx.physicalPartition(), fx.index(),
                    fx.targetSize(), 3, ColocateRangeUtils.Classifier.class);

            Assertions.assertEquals(0L,
                    MetricRepo.COUNTER_TABLET_RESHARD_MERGE_CANDIDATE_BLOCKED.getValue().longValue());
        } finally {
            MetricRepo.hasInit = savedHasInit;
            MetricRepo.COUNTER_TABLET_RESHARD_MERGE_CANDIDATE_BLOCKED = savedCounter;
        }
    }

    /**
     * A fresh, isolated table with {@code tabletCount} small, fresh LakeTablet objects: independent of
     * the class's shared merge_test_table fixture, so one test's shared-file observations can never
     * leak into another (this class's db/table fields are static with no per-test reset, so a shared
     * fixture's observations would otherwise persist across tests).
     */
    private record MergeCandidateFixture(OlapTable table, PhysicalPartition physicalPartition,
            MaterializedIndex index, MergeTabletJobFactory factory, long targetSize, int parallelismFloor) {
    }

    private MergeCandidateFixture newMergeCandidateFixture(int tabletCount) throws Exception {
        String tableName = "merge_shared_file_test_" + (++mergeCandidateFixtureSeq);
        starRocksAssert.withTable("create table " + tableName + " (key1 int, key2 varchar(10))\n"
                + "order by(key1)\n"
                + "properties('replication_num' = '1'); ");
        OlapTable freshTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), tableName);
        PhysicalPartition physicalPartition = freshTable.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex index = physicalPartition.getLatestBaseIndex();
        for (long tabletId : new ArrayList<>(index.getTabletIdsInOrder())) {
            index.removeTablet(tabletId);
        }

        long visibleVersionTime = physicalPartition.getVisibleVersionTime();
        for (int i = 0; i < tabletCount; i++) {
            LakeTablet tablet = new LakeTablet(GlobalStateMgr.getCurrentState().getNextId());
            tablet.setDataSize(10L);
            tablet.setDataSizeUpdateTime(visibleVersionTime);
            index.addTablet(tablet, new TabletMeta(db.getId(), freshTable.getId(), physicalPartition.getId(),
                    index.getId(), TStorageMedium.HDD, true));
        }

        long targetSize = 100L;
        MergeTabletClause clause = new MergeTabletClause();
        clause.setTabletReshardTargetSize(targetSize);
        MergeTabletJobFactory factory = new MergeTabletJobFactory(db, freshTable, clause);
        // Direct createMergeTabletGroups calls pass this floor explicitly, so it need not match what
        // createTabletReshardJob would compute from the (unrelated) cluster CN count.
        return new MergeCandidateFixture(freshTable, physicalPartition, index, factory, targetSize, 0);
    }

    private static MergeTabletClause newExplicitMergeClause(List<List<Long>> tabletIdGroups) {
        return new MergeTabletClause(null, new TabletGroupList(tabletIdGroups), null);
    }

    private TabletReshardJob createSplitTabletReshardJob() throws Exception {
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex materializedIndex = physicalPartition.getLatestBaseIndex();

        long tabletId = materializedIndex.getTablets().get(0).getId();
        TabletList tabletList = new TabletList(List.of(tabletId));

        Map<String, String> properties = Map.of(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE, "-2");
        SplitTabletClause clause = new SplitTabletClause(null, tabletList, properties);
        clause.setTabletReshardTargetSize(-2);

        TabletReshardJobFactory factory = new SplitTabletJobFactory(db, table, clause);
        return factory.createTabletReshardJob();
    }

    private static Tuple createTuple(int value) {
        return new Tuple(List.of(Variant.of(IntegerType.INT, String.valueOf(value))));
    }

    private static TabletRange createTabletRange(int lowerValue, int upperValue) {
        Range<Tuple> range = Range.of(createTuple(lowerValue), createTuple(upperValue), true, false);
        return new TabletRange(range);
    }

    private static Integer extractBoundValue(TabletRange range, boolean lower) {
        if (range == null) {
            return null;
        }
        Tuple tuple = lower ? range.getRange().getLowerBound() : range.getRange().getUpperBound();
        if (tuple == null || tuple.getValues() == null || tuple.getValues().isEmpty()) {
            return null;
        }
        try {
            return Integer.parseInt(tuple.getValues().get(0).getStringValue());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static TabletRange getTabletRangeFromOldTablet(long oldTabletId) {
        for (PhysicalPartition partition : table.getAllPhysicalPartitions()) {
            for (MaterializedIndex index : partition
                    .getLatestMaterializedIndices(MaterializedIndex.IndexExtState.ALL)) {
                for (Tablet tablet : index.getTablets()) {
                    if (tablet.getId() == oldTabletId) {
                        TabletRange tabletRange = tablet.getRange();
                        return (tabletRange == null || tabletRange.getRange().isAll()) ? null : tabletRange;
                    }
                }
            }
        }
        return null;
    }

    /**
     * Creates split ranges the way the compute node does: contiguous children that exactly cover the
     * old tablet's range, the first keeping its lower bound and the last its upper bound.
     */
    private static Map<Long, TabletRange> createSplitTabletRanges(long oldTabletId, List<Long> newTabletIds) {
        TabletRange oldTabletRange = getTabletRangeFromOldTablet(oldTabletId);
        Range<Tuple> oldRange = oldTabletRange == null ? Range.all() : oldTabletRange.getRange();
        Integer oldLower = extractBoundValue(oldTabletRange, true);
        Integer oldUpper = extractBoundValue(oldTabletRange, false);
        int count = newTabletIds.size();
        int step = 100;
        int lowerValue = oldLower != null ? oldLower : (oldUpper != null ? oldUpper - step * count : 0);
        int upperValue = oldUpper != null ? oldUpper : lowerValue + step * count;
        int width = Math.max(1, (upperValue - lowerValue) / count);
        Map<Long, TabletRange> result = new HashMap<>();
        for (int i = 0; i < count; i++) {
            boolean first = i == 0;
            boolean last = i == count - 1;
            Tuple lower = first ? oldRange.getLowerBound() : createTuple(lowerValue + i * width);
            Tuple upper = last ? oldRange.getUpperBound() : createTuple(lowerValue + (i + 1) * width);
            result.put(newTabletIds.get(i), new TabletRange(Range.of(lower, upper,
                    first ? oldRange.isLowerBoundIncluded() : true,
                    last ? oldRange.isUpperBoundIncluded() : false)));
        }
        return result;
    }

    private static TabletRange createMergedTabletRange(List<Long> oldTabletIds) {
        if (oldTabletIds == null || oldTabletIds.isEmpty()) {
            return createTabletRange(0, 100);
        }
        TabletRange firstRange = getTabletRangeFromOldTablet(oldTabletIds.get(0));
        TabletRange lastRange = getTabletRangeFromOldTablet(oldTabletIds.get(oldTabletIds.size() - 1));
        if (firstRange == null || lastRange == null) {
            return createTabletRange(0, oldTabletIds.size() * 100);
        }

        // The merged tablet spans the old tablets, including an unbounded first or last end.
        return new TabletRange(Range.of(firstRange.getRange().getLowerBound(), lastRange.getRange().getUpperBound(),
                firstRange.getRange().isLowerBoundIncluded(),
                lastRange.getRange().isUpperBoundIncluded()));
    }

    private void ensureTabletCount(int count) throws Exception {
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex materializedIndex = physicalPartition.getLatestBaseIndex();
        int maxTries = 5;
        while (materializedIndex.getTablets().size() < count && maxTries-- > 0) {
            TabletReshardJob splitJob = createSplitTabletReshardJob();
            splitJob.init();
            splitJob.run();
            splitJob.run();
            Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, splitJob.getJobState());
            materializedIndex = physicalPartition.getLatestBaseIndex();
        }
        Preconditions.checkState(materializedIndex.getTablets().size() >= count,
                "Not enough tablets for merge");
        // These legacy fixtures predate the shared-file filter and assert merge behaviour that
        // has nothing to do with shared files. Mark them observed-clean so the filter admits
        // them; the shared-file tests build their own tablets and are unaffected.
        for (Tablet tablet : materializedIndex.getTablets()) {
            ((LakeTablet) tablet).setHasSharedFiles(false);
        }
    }

    private MergeTabletJob createMergeTabletReshardJob() throws Exception {
        ensureTabletCount(2);
        return createMergeTabletReshardJob(table);
    }

    // Merges the first two tablets of the table's base index; every other tablet stays identical.
    private MergeTabletJob createMergeTabletReshardJob(OlapTable targetTable) {
        PhysicalPartition physicalPartition = targetTable.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();
        List<Tablet> oldTablets = oldIndex.getTablets();
        Preconditions.checkState(oldTablets.size() >= 2, "Not enough tablets for merge");

        List<Long> mergeOldTabletIds = new ArrayList<>();
        mergeOldTabletIds.add(oldTablets.get(0).getId());
        mergeOldTabletIds.add(oldTablets.get(1).getId());
        MergingTablet mergingTablet = new MergingTablet(mergeOldTabletIds, GlobalStateMgr.getCurrentState().getNextId());

        List<ReshardingTablet> reshardingTablets = new ArrayList<>();
        reshardingTablets.add(mergingTablet);
        for (int i = 2; i < oldTablets.size(); i++) {
            long oldTabletId = oldTablets.get(i).getId();
            reshardingTablets.add(new IdenticalTablet(oldTabletId, GlobalStateMgr.getCurrentState().getNextId()));
        }

        MaterializedIndex newIndex = new MaterializedIndex(GlobalStateMgr.getCurrentState().getNextId(),
                oldIndex.getMetaId(), IndexState.NORMAL, oldIndex.getShardGroupId());
        for (ReshardingTablet reshardingTablet : reshardingTablets) {
            for (long newTabletId : reshardingTablet.getNewTabletIds()) {
                newIndex.addTablet(new LakeTablet(newTabletId), null, false);
            }
        }

        Map<Long, ReshardingMaterializedIndex> reshardingIndexes = new HashMap<>();
        reshardingIndexes.put(oldIndex.getId(),
                new ReshardingMaterializedIndex(oldIndex.getId(), newIndex, reshardingTablets));
        Map<Long, ReshardingPhysicalPartition> reshardingPartitions = new HashMap<>();
        reshardingPartitions.put(physicalPartition.getId(),
                new ReshardingPhysicalPartition(physicalPartition.getId(), reshardingIndexes));

        // Do not pre-create new shards on StarOS here; MergeTabletJob.runPendingJob calls
        // createShardsOnStarOS as part of the run-state machine. Tests that bypass run()
        // (replay-only) must call mergeJob.createShardsOnStarOS() explicitly to simulate
        // the original leader's PENDING step.
        return new MergeTabletJob(GlobalStateMgr.getCurrentState().getNextId(),
                db.getId(), targetTable.getId(), reshardingPartitions);
    }

    private void createNewShards(PhysicalPartition physicalPartition,
            MaterializedIndex newIndex,
            List<ReshardingTablet> reshardingTablets) throws Exception {
        Map<Long, List<Long>> newToOldTabletIds = new HashMap<>();
        for (ReshardingTablet reshardingTablet : reshardingTablets) {
            List<Long> oldTabletIds = reshardingTablet.getOldTabletIds();
            for (long newTabletId : reshardingTablet.getNewTabletIds()) {
                newToOldTabletIds.put(newTabletId, oldTabletIds);
            }
        }

        Map<String, String> properties = new HashMap<>();
        properties.put(LakeTablet.PROPERTY_KEY_TABLE_ID, Long.toString(table.getId()));
        properties.put(LakeTablet.PROPERTY_KEY_PARTITION_ID, Long.toString(physicalPartition.getId()));
        properties.put(LakeTablet.PROPERTY_KEY_INDEX_ID, Long.toString(newIndex.getId()));

        Map<Long, List<Long>> newTabletIdToGroupIds = new HashMap<>();
        for (long newTabletId : newToOldTabletIds.keySet()) {
            newTabletIdToGroupIds.put(newTabletId, List.of(newIndex.getShardGroupId()));
        }
        GlobalStateMgr.getCurrentState().getStarOSAgent().createShardsForMerge(
                newToOldTabletIds,
                newTabletIdToGroupIds,
                table.getPartitionFilePathInfo(physicalPartition.getId()),
                table.getPartitionFileCacheInfo(physicalPartition.getId()),
                properties, WarehouseManager.DEFAULT_RESOURCE);
    }

    /**
     * createShardsOnStarOS wraps any StarRocksException from the StarOS RPC as a
     * TabletReshardException so the run() catch-and-abort wrapper can fire cleanly.
     */
    @Test
    public void testCreateShardsOnStarOSWrapsStarRocksException() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();

        new MockUp<StarOSAgent>() {
            @Mock
            public void createShardsForMerge(Map<Long, List<Long>> newToOldTabletIds,
                                             Map<Long, List<Long>> newShardIdToGroupIds,
                                             FilePathInfo pathInfo,
                                             FileCacheInfo cacheInfo,
                                             Map<String, String> properties,
                                             ComputeResource computeResource) throws DdlException {
                throw new DdlException("simulated StarOS failure");
            }
        };

        TabletReshardException thrown = Assertions.assertThrows(TabletReshardException.class,
                mergeJob::createShardsOnStarOS);
        Assertions.assertTrue(thrown.getMessage().contains("Failed to create new shards on StarOS"),
                "expected wrap message, got: " + thrown.getMessage());
        Assertions.assertTrue(thrown.getMessage().contains("simulated StarOS failure"),
                "expected original cause message, got: " + thrown.getMessage());
    }

    /**
     * The factory releases the table lock before the job reaches the manager, so another reshard job
     * can complete in that gap and supersede the very index this job was built against -- the
     * creation-time check cannot see it. init() re-checks under the write lock that reserves the
     * table, so the job is rejected at admission instead of publishing against tablets that are no
     * longer part of the table and then spinning in RUNNING forever.
     */
    @Test
    public void testInitRejectsSupersededIndex() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();

        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex sourceIndex = physicalPartition.getLatestBaseIndex();
        MaterializedIndex supersedingIndex = new MaterializedIndex(
                GlobalStateMgr.getCurrentState().getNextId(), sourceIndex.getMetaId(),
                IndexState.NORMAL, sourceIndex.getShardGroupId());
        supersedingIndex.addTablet(new LakeTablet(GlobalStateMgr.getCurrentState().getNextId()), null, false);
        physicalPartition.addMaterializedIndex(supersedingIndex, true);
        try {
            StarRocksException e = Assertions.assertThrows(StarRocksException.class, mergeJob::init);
            Assertions.assertTrue(e.getMessage().contains("superseded by index " + supersedingIndex.getId()),
                    e.getMessage());
            // Rejected before the reservation, so the table is left available to whoever can still use it.
            Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
        } finally {
            // Tests in this class share a single static table.
            physicalPartition.deleteMaterializedIndexByIndexId(supersedingIndex.getId());
        }
    }


    // A publish failure is always retried, never terminal, so it must be reported WITHOUT being
    // written into the journaled errorMessage: a job whose retry later succeeds would otherwise
    // reach FINISHED still advertising an error, and the next state transition would persist it.
    // getInfo() therefore renders publishFailureReason only while the job is RUNNING and has no
    // terminal errorMessage.
    @Test
    public void testGetInfoReportsRetriedPublishFailureWithoutJournalingIt() {
        Map<Long, ReshardingPhysicalPartition> partitions = new HashMap<>();
        ReshardingPhysicalPartition p1 = new ReshardingPhysicalPartition(1L, new HashMap<>());
        ReshardingPhysicalPartition p2 = new ReshardingPhysicalPartition(2L, new HashMap<>());
        partitions.put(1L, p1);
        partitions.put(2L, p2);
        MergeTabletJob job = new MergeTabletJob(GlobalStateMgr.getCurrentState().getNextId(),
                db.getId(), table.getId(), partitions);
        job.jobState = TabletReshardJob.JobState.RUNNING;

        // healthy: nothing to report
        Assertions.assertEquals("", job.getInfo().getError_message());

        // one partition is retrying a failed publish: surfaced, but errorMessage (the journaled
        // field) stays null, and it keeps being reported for as long as that partition holds the
        // reason -- an IN_PROGRESS retry must not blank the diagnostic after a single tick
        p1.setPublishFailureReason("link rpc channel failed");
        Assertions.assertEquals("publish version failed (retrying): link rpc channel failed",
                job.getInfo().getError_message());
        Assertions.assertEquals("publish version failed (retrying): link rpc channel failed",
                job.getInfo().getError_message());
        Assertions.assertNull(job.errorMessage);

        // that partition recovered while the sibling is still publishing: reporting stops even
        // though not every partition has finished
        p1.setPublishFailureReason(null);
        Assertions.assertEquals("", job.getInfo().getError_message());

        // a failure on any partition is reported
        p2.setPublishFailureReason("no alive node");
        Assertions.assertEquals("publish version failed (retrying): no alive node",
                job.getInfo().getError_message());

        // only RUNNING retries a publish, so a reason left on a partition stops being reported once
        // the job moves on -- this is what keeps a partition dropped mid-job, which runRunningJob
        // skips so that no publish result can clear its reason, from making a finished job advertise
        // a failure that is no longer being retried
        for (TabletReshardJob.JobState state : TabletReshardJob.JobState.values()) {
            job.jobState = state;
            Assertions.assertEquals(state == TabletReshardJob.JobState.RUNNING
                            ? "publish version failed (retrying): no alive node" : "",
                    job.getInfo().getError_message(), "job state " + state);
        }

        // a terminal error always wins over a transient publish failure, in any state
        job.jobState = TabletReshardJob.JobState.RUNNING;
        job.errorMessage = "Table not found";
        Assertions.assertEquals("Table not found", job.getInfo().getError_message());
    }

    // runRunningJob() skips a partition that has been dropped mid-job (DROP PARTITION / TRUNCATE are
    // permitted while the table is in TABLET_RESHARD) without marking the job unfinished, so nothing
    // would ever clear a publish failure reason that partition left behind. Clear it on the skip, so
    // the job does not keep attributing a failure to a partition whose publish is no longer retried.
    @Test
    public void testRunRunningJobClearsPublishFailureReasonOfDroppedPartition() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        mergeJob.init();
        mergeJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, mergeJob.getJobState());

        ReshardingPhysicalPartition droppedPartition = new ReshardingPhysicalPartition(
                GlobalStateMgr.getCurrentState().getNextId(), new HashMap<>());
        droppedPartition.setPublishFailureReason("link rpc channel failed");
        mergeJob.getReshardingPhysicalPartitions().put(droppedPartition.getPhysicalPartitionId(), droppedPartition);
        Assertions.assertEquals("publish version failed (retrying): link rpc channel failed",
                mergeJob.getInfo().getError_message());

        // The partition id is not in the table, so the publish loop skips it -- and the skip must not
        // leave the reason behind for the finished job to report.
        mergeJob.run();
        Assertions.assertNull(droppedPartition.getPublishFailureReason());
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, mergeJob.getJobState());
        Assertions.assertEquals("", mergeJob.getInfo().getError_message());
    }

    private static TabletRange tabletRangeUpperOnly(int upperValue) {
        return new TabletRange(Range.lt(createTuple(upperValue)));
    }

    private static TabletRange tabletRangeLowerOnly(int lowerValue) {
        return new TabletRange(Range.ge(createTuple(lowerValue)));
    }

    private static void assertMergeRejected(MergeTabletJob.ExpectedMerge expected, Map<Long, TabletRange> ranges,
                                            String expectedFragment) {
        TabletReshardException e = Assertions.assertThrows(TabletReshardException.class,
                () -> MergeTabletJob.checkMergeTabletRanges(List.of(expected), ranges));
        Assertions.assertTrue(e.getMessage().contains(expectedFragment), e.getMessage());
    }

    @Test
    public void testCheckMergeTabletRangesAcceptsTheSpanOfTheOldTablets() {
        MergeTabletJob.checkMergeTabletRanges(List.of(
                new MergeTabletJob.ExpectedMerge(10L, List.of(1L, 2L, 3L),
                        tabletRangeUpperOnly(100), tabletRangeLowerOnly(200)),
                new MergeTabletJob.ExpectedMerge(20L, List.of(4L, 5L),
                        createTabletRange(300, 400), createTabletRange(400, 500))),
                Map.of(10L, new TabletRange(Range.all()), 20L, createTabletRange(300, 500)));
    }

    @Test
    public void testCheckMergeTabletRangesComparesBoundsByValue() {
        Tuple largeInt100 = new Tuple(List.of(Variant.of(IntegerType.LARGEINT, "100")));
        Tuple largeInt300 = new Tuple(List.of(Variant.of(IntegerType.LARGEINT, "300")));
        // The bounds hold the same values in different types, so Tuple.equals tells them apart.
        Assertions.assertNotEquals(largeInt100, createTuple(100));
        MergeTabletJob.checkMergeTabletRanges(List.of(new MergeTabletJob.ExpectedMerge(10L, List.of(1L, 2L),
                        createTabletRange(100, 200), createTabletRange(200, 300))),
                Map.of(10L, new TabletRange(Range.gelt(largeInt100, largeInt300))));
    }

    @Test
    public void testCheckMergeTabletRangesRejectsAnotherRange() {
        MergeTabletJob.ExpectedMerge expected = new MergeTabletJob.ExpectedMerge(10L, List.of(1L, 2L),
                createTabletRange(100, 200), createTabletRange(200, 300));
        // Tablets whose compute-node metadata carries another tablet's range merge into that range.
        assertMergeRejected(expected, Map.of(10L, tabletRangeUpperOnly(100)), "on FE they run from");
        // Covering only part of the old tablets, or more than them, is rejected too.
        assertMergeRejected(expected, Map.of(10L, createTabletRange(100, 200)), "on FE they run from");
        assertMergeRejected(expected, Map.of(10L, createTabletRange(100, 400)), "on FE they run from");
        // Same values with an end included that FE excludes.
        assertMergeRejected(expected, Map.of(10L, new TabletRange(Range.gele(createTuple(100), createTuple(300)))),
                "on FE they run from");
    }

    @Test
    public void testCheckMergeTabletRangesRejectsAMissingRange() {
        assertMergeRejected(new MergeTabletJob.ExpectedMerge(10L, List.of(1L, 2L),
                        createTabletRange(100, 200), createTabletRange(200, 300)),
                Map.of(11L, createTabletRange(100, 300)), "returned no range for tablet 10");
    }

    /**
     * When the compute node's merge result disagrees with FE's ranges of the merged tablets, nothing is
     * installed: the job keeps the old index, stays RUNNING and retries the publish with backoff, and the
     * reason is reported in ERROR_MESSAGE.
     */
    @Test
    public void testMergeResultThatDisagreesWithFeIsNotInstalled() throws Exception {
        starRocksAssert.withTable("create table merge_range_mismatch (key1 int, key2 varchar(10))\n"
                + "order by(key1)\n"
                + "properties('replication_num' = '1', 'file_bundling' = 'true');");
        OlapTable freshTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "merge_range_mismatch");
        PhysicalPartition physicalPartition = freshTable.getAllPhysicalPartitions().iterator().next();
        // Split the only tablet first so there are two adjacent tablets to merge: (-inf, 100) and [100, +inf).
        SplitTabletClause splitClause = new SplitTabletClause(null,
                new TabletList(List.of(physicalPartition.getLatestBaseIndex().getTablets().get(0).getId())),
                Map.of(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE, "-2"));
        splitClause.setTabletReshardTargetSize(-2);
        TabletReshardJob splitJob = new SplitTabletJobFactory(db, freshTable, splitClause).createTabletReshardJob();
        splitJob.init();
        splitJob.run();
        splitJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, splitJob.getJobState());
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();
        Assertions.assertEquals(2, oldIndex.getTablets().size());
        // As if compaction had already rewritten the files the split children share; merge refuses them otherwise.
        for (Tablet tablet : oldIndex.getTablets()) {
            ((LakeTablet) tablet).setHasSharedFiles(false);
        }
        long oldVersion = physicalPartition.getVisibleVersion();

        // Tablets whose compute-node metadata all carries the first tablet's range merge into that range,
        // (-inf, 100), while FE has them covering every key.
        AtomicInteger publishAttempts = new AtomicInteger();
        // A file_bundling table publishes through aggregatePublishVersion.
        new MockUp<MockLakeService>() {
            @Mock
            public Future<PublishVersionResponse> aggregatePublishVersion(AggregatePublishVersionRequest request) {
                PublishVersionResponse response = new PublishVersionResponse();
                response.status = new StatusPB();
                response.status.statusCode = TStatusCode.OK.getValue();
                response.tabletRanges = new HashMap<>();
                for (PublishVersionRequest publishRequest : request.publishReqs) {
                    if (publishRequest.reshardingTabletInfos == null) {
                        continue;
                    }
                    for (ReshardingTabletInfoPB info : publishRequest.reshardingTabletInfos) {
                        if (info.mergingTabletInfo != null) {
                            publishAttempts.incrementAndGet();
                            response.tabletRanges.put(info.mergingTabletInfo.newTabletId,
                                    tabletRangeUpperOnly(100).toProto());
                        }
                    }
                }
                return CompletableFuture.completedFuture(response);
            }
        };
        // The class-wide fake executor rethrows a task's exception from submit(). A real ThreadPoolExecutor
        // hands it back through the Future, which is the path a rejected result has to take; mirror that,
        // but still rethrow Errors so a failed assertion inside the task stays visible. The task runs on its
        // own thread, as on the real pool: the caller holds the table lock, and the publish path refuses
        // blocking calls under it.
        new MockUp<ThreadPoolExecutor>() {
            @Mock
            public <T> Future<T> submit(Callable<T> task) throws InterruptedException {
                AtomicReference<T> result = new AtomicReference<>();
                AtomicReference<Throwable> failure = new AtomicReference<>();
                Thread thread = new Thread(() -> {
                    try {
                        result.set(task.call());
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                });
                thread.start();
                thread.join();
                Throwable failed = failure.get();
                if (failed instanceof Error) {
                    throw (Error) failed;
                }
                return failed != null ? CompletableFuture.failedFuture(failed)
                        : CompletableFuture.completedFuture(result.get());
            }
        };

        MergeTabletJob mergeJob = createMergeTabletReshardJob(freshTable);
        try {
            mergeJob.init();
            mergeJob.run();
            mergeJob.run();
            mergeJob.run();

            Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, mergeJob.getJobState());
            Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, freshTable.getState());
            Assertions.assertEquals(oldVersion, physicalPartition.getVisibleVersion());
            Assertions.assertSame(oldIndex, physicalPartition.getLatestBaseIndex());
            String error = mergeJob.getInfo().getError_message();
            Assertions.assertTrue(error.contains("Merge result rejected"), error);
            // The rejected attempt is not resubmitted on every tick: the retry waits for its backoff.
            Assertions.assertEquals(1, publishAttempts.get());
            // Once the backoff has elapsed the publish is retried, and the same result is rejected again.
            mergeJob.getReshardingPhysicalPartitions().get(physicalPartition.getId()).nextPublishRetryTimeMs = 0;
            mergeJob.run();
            mergeJob.run();
            Assertions.assertEquals(2, publishAttempts.get());
            Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, mergeJob.getJobState());
            Assertions.assertSame(oldIndex, physicalPartition.getLatestBaseIndex());
        } finally {
            mergeJob.replayAbortedJob();
            physicalPartition.setNextVersion(physicalPartition.getVisibleVersion() + 1);
        }
    }

    // The partitions' cache settings are read under the table READ lock: PartitionInfo keeps them in a plain
    // HashMap that a concurrent ADD PARTITION may be rehashing. The StarOS RPC itself runs without the lock.
    @Test
    public void testCreateShardsReadsPartitionCacheInfoUnderTheLockAndCallsStarOSWithoutIt() throws Exception {
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        AtomicBoolean cacheInfoReadUnderLock = new AtomicBoolean(false);
        AtomicBoolean starOSCalledWithoutLock = new AtomicBoolean(false);
        new MockUp<LakeTable>() {
            @Mock
            public FileCacheInfo getPartitionFileCacheInfo(Invocation invocation, long partitionId) {
                cacheInfoReadUnderLock.set(LockHoldDepth.current() > 0);
                return invocation.proceed(partitionId);
            }
        };
        new MockUp<StarOSAgent>() {
            @Mock
            public void createShardsForMerge(Map<Long, List<Long>> newToOldTabletIds,
                                             Map<Long, List<Long>> newShardIdToGroupIds,
                                             FilePathInfo pathInfo,
                                             FileCacheInfo cacheInfo,
                                             Map<String, String> properties,
                                             ComputeResource computeResource) {
                starOSCalledWithoutLock.set(LockHoldDepth.current() == 0);
            }
        };
        mergeJob.createShardsOnStarOS();
        Assertions.assertTrue(cacheInfoReadUnderLock.get());
        Assertions.assertTrue(starOSCalledWithoutLock.get());
    }

    /**
     * The inverted index is not in the image: an FE that starts from one rebuilds it from the tablets
     * installed on partitions, and a merge job installs its merged tablets only at CLEANING. When that FE
     * then replays the CLEANING record, loads start writing into the merged tablets, so a commit that
     * cannot resolve them records no partition at all and the transaction turns VISIBLE without its
     * rows.
     *
     * <p>The fixture's tablets exist only in FE memory, so StarOS would reject them as placement
     * targets and this replay-only path does not call createShardsOnStarOS; it touches FE metadata only.
     */
    @Test
    public void testImageAtRunningThenReplayedCleaningCommitsIntoMergedTablets() throws Exception {
        // The 10 ms leader daemon would drive the replayed job on between the steps below.
        new MockUp<TabletReshardJobMgr>() {
            @Mock
            protected void runAfterLeaseValid() {
            }
        };
        TabletReshardJobMgr tabletReshardJobMgr = GlobalStateMgr.getCurrentState().getTabletReshardJobMgr();
        MergeCandidateFixture fx = newMergeCandidateFixture(2);
        MergeTabletJob origin = createMergeTabletReshardJob(fx.table());
        try {
            tabletReshardJobMgr.replayUpdateTabletReshardJob(mergeJobCopy(origin));
            origin.setJobState(TabletReshardJob.JobState.PREPARING);
            // Replaying PREPARING reserves the commit version on the replayed object, so the later records
            // are copies of that one, as a leader's journal entries would carry it.
            MergeTabletJob preparingRecord = mergeJobCopy(origin);
            tabletReshardJobMgr.replayUpdateTabletReshardJob(preparingRecord);

            MergeTabletJob runningRecord = mergeJobCopy(preparingRecord);
            runningRecord.setJobState(TabletReshardJob.JobState.RUNNING);
            forgetMergeAsImageLoadedFe(runningRecord);

            recoverMergeFromImage(runningRecord);
            ReshardingPhysicalPartition reshardingPartition =
                    runningRecord.getReshardingPhysicalPartitions().values().iterator().next();
            ReshardingMaterializedIndex reshardingIndex =
                    reshardingPartition.getReshardingIndexes().values().iterator().next();
            MergingTablet family = reshardingIndex.getReshardingTablets().get(0).getMergingTablet();
            Assertions.assertEquals(family.getNewTabletIds(), tabletReshardJobMgr.getReshardingTablet(
                    family.getFirstOldTabletId(), reshardingPartition.getCommitVersion()).getNewTabletIds());

            MergeTabletJob cleaningRecord = mergeJobCopy(runningRecord);
            cleaningRecord.setJobState(TabletReshardJob.JobState.CLEANING);
            tabletReshardJobMgr.replayUpdateTabletReshardJob(cleaningRecord);

            long physicalPartitionId = reshardingPartition.getPhysicalPartitionId();
            long newIndexId = reshardingIndex.getMaterializedIndex().getId();
            PhysicalPartition physicalPartition = fx.table().getPhysicalPartition(physicalPartitionId);
            Assertions.assertEquals(newIndexId, physicalPartition.getLatestBaseIndex().getId());

            DatabaseTransactionMgr dbTxnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                    .getDatabaseTransactionMgr(db.getId());
            long txnId = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getTransactionIDGenerator()
                    .getNextTransactionId();
            TransactionState txnState = new TransactionState(db.getId(), List.of(fx.table().getId()), txnId,
                    "image_recovery_merge_load_" + txnId, null,
                    TransactionState.LoadJobSourceType.BACKEND_STREAMING, null, 0, 60_000);
            List<TabletCommitInfo> finishedTablets = new ArrayList<>();
            for (Tablet tablet : physicalPartition.getLatestBaseIndex().getTablets()) {
                finishedTablets.add(new TabletCommitInfo(tablet.getId(), 1));
            }
            LakeTableTxnStateListener listener = new LakeTableTxnStateListener(dbTxnMgr, fx.table());
            listener.prePrepared(txnState, finishedTablets, Collections.emptyList());
            txnState.setTransactionStatus(TransactionStatus.COMMITTED);
            listener.preWriteCommitLog(txnState);
            Assertions.assertTrue(txnState.getTableCommitInfo(fx.table().getId()).getIdToPartitionCommitInfo()
                            .containsKey(physicalPartitionId),
                    "a load into the merged tablets must commit their partition, not an empty transaction");

            TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
            for (long tabletId : mergeNewTabletIds(runningRecord)) {
                TabletMeta tabletMeta = invertedIndex.getTabletMeta(tabletId);
                Assertions.assertNotNull(tabletMeta, "tablet " + tabletId + " is not in the inverted index");
                Assertions.assertEquals(physicalPartitionId, tabletMeta.getPhysicalPartitionId());
                Assertions.assertEquals(newIndexId, tabletMeta.getIndexId());
            }
        } finally {
            tabletReshardJobMgr.getTabletReshardJobs().remove(origin.getJobId());
            origin.unregisterReshardingTablets();
        }
    }

    /**
     * The merge writes a delete vector file named by its transaction id before the metadata that references it, so
     * until the job finishes, on this leader or on one that replayed it, vacuum must not get a watermark above that id.
     */
    @Test
    public void testVacuumWatermarkCoversUnfinishedMerge() throws Exception {
        TabletReshardJobMgr tabletReshardJobMgr = holdReshardDaemon();
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        mergeJob.init();
        tabletReshardJobMgr.getTabletReshardJobs().put(mergeJob.getJobId(), mergeJob);
        try {
            // The job has no transaction id yet.
            Assertions.assertEquals(databaseWatermark(), vacuumWatermark());

            mergeJob.run();
            Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, mergeJob.getJobState());
            long transactionId = mergeJob.getTransactionId();
            Assertions.assertTrue(databaseWatermark() > transactionId);
            Assertions.assertEquals(transactionId, vacuumWatermark());

            MergeTabletJob replayedJob = mergeJobCopy(mergeJob);
            tabletReshardJobMgr.getTabletReshardJobs().remove(mergeJob.getJobId());
            tabletReshardJobMgr.replayUpdateTabletReshardJob(replayedJob);
            Assertions.assertEquals(transactionId, vacuumWatermark());

            // The replayed job has no publish in flight, so it publishes again before it can finish.
            replayedJob.run();
            Assertions.assertEquals(transactionId, vacuumWatermark());
            replayedJob.run();
            Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, replayedJob.getJobState());
            Assertions.assertEquals(databaseWatermark(), vacuumWatermark());
        } finally {
            tabletReshardJobMgr.getTabletReshardJobs().remove(mergeJob.getJobId());
        }
    }

    /**
     * A vacuum that computes its watermark right after the merge job drew its transaction id must not miss the id,
     * because the vacuum may still be running when the merge writes its files.
     */
    @Test
    public void testVacuumWatermarkComputedWhileMergeDrawsTransactionId() throws Exception {
        TabletReshardJobMgr tabletReshardJobMgr = holdReshardDaemon();
        MergeTabletJob mergeJob = createMergeTabletReshardJob();
        mergeJob.init();
        tabletReshardJobMgr.getTabletReshardJobs().put(mergeJob.getJobId(), mergeJob);

        GlobalTransactionMgr globalTransactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        TransactionIdGenerator originalGenerator = globalTransactionMgr.getTransactionIDGenerator();
        Thread jobThread = Thread.currentThread();
        AtomicReference<CompletableFuture<Long>> watermark = new AtomicReference<>();
        // Not synchronized, so between the draw and the return it holds only the locks its caller holds.
        TransactionIdGenerator generator = new TransactionIdGenerator() {
            @Override
            public long getNextTransactionId() {
                long transactionId = super.getNextTransactionId();
                if (Thread.currentThread() == jobThread && watermark.get() == null) {
                    CompletableFuture<Long> future = new CompletableFuture<>();
                    watermark.set(future);
                    new Thread(() -> {
                        try {
                            future.complete(vacuumWatermark());
                        } catch (Throwable t) {
                            future.completeExceptionally(t);
                        }
                    }).start();
                    try {
                        future.get(1, TimeUnit.SECONDS);
                    } catch (TimeoutException e) {
                        // The reader waits until the job has recorded the id.
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }
                return transactionId;
            }
        };
        generator.initTransactionId(originalGenerator.peekNextTransactionId() + 10_000);
        Deencapsulation.setField(globalTransactionMgr, "idGenerator", generator);
        try {
            mergeJob.run();
            Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, mergeJob.getJobState());
            Assertions.assertEquals(mergeJob.getTransactionId(), watermark.get().get(30, TimeUnit.SECONDS));

            mergeJob.run();
            Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, mergeJob.getJobState());
        } finally {
            tabletReshardJobMgr.getTabletReshardJobs().remove(mergeJob.getJobId());
            originalGenerator.initTransactionId(generator.peekNextTransactionId() + 10_000);
            Deencapsulation.setField(globalTransactionMgr, "idGenerator", originalGenerator);
        }
    }

    // Keeps the reshard daemon from running jobs, so that a job in the manager moves only when the test runs it.
    private static TabletReshardJobMgr holdReshardDaemon() {
        new MockUp<TabletReshardJobMgr>() {
            @Mock
            protected void runAfterLeaseValid() {
            }
        };
        return GlobalStateMgr.getCurrentState().getTabletReshardJobMgr();
    }

    private static long databaseWatermark() {
        return GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getMinActiveTxnIdOfDatabase(db.getId());
    }

    private static long vacuumWatermark() {
        return LakeTableHelper.computeMinActiveTxnId(db.getId(), table.getId());
    }

    private static MergeTabletJob mergeJobCopy(MergeTabletJob job) {
        return (MergeTabletJob) GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(job, TabletReshardJob.class),
                TabletReshardJob.class);
    }

    private static List<Long> mergeNewTabletIds(MergeTabletJob record) {
        List<Long> tabletIds = new ArrayList<>();
        for (ReshardingPhysicalPartition reshardingPartition : record.getReshardingPhysicalPartitions().values()) {
            for (ReshardingMaterializedIndex reshardingIndex : reshardingPartition.getReshardingIndexes().values()) {
                for (Tablet tablet : reshardingIndex.getMaterializedIndex().getTablets()) {
                    tabletIds.add(tablet.getId());
                }
            }
        }
        return tabletIds;
    }

    /**
     * Turn this process into an FE that starts from an image written by an FE which replayed up to
     * record: it shares this process's catalog, but its job manager and inverted index know neither the
     * job, its registry entries nor its new tablets.
     */
    private static void forgetMergeAsImageLoadedFe(MergeTabletJob record) {
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        GlobalStateMgr.getCurrentState().getTabletReshardJobMgr().getTabletReshardJobs().remove(record.getJobId());
        record.unregisterReshardingTablets();
        List<Long> newTabletIds = mergeNewTabletIds(record);
        invertedIndex.deleteTablets(newTabletIds);
        for (long tabletId : newTabletIds) {
            Assertions.assertNull(invertedIndex.getTabletMeta(tabletId));
        }
    }

    // Write record into a TabletReshardJobMgr image block and load it the way FE startup does:
    // TabletReshardJobMgr.load -> readJson -> gsonPostProcess.
    private static MergeTabletJob recoverMergeFromImage(MergeTabletJob record) throws Exception {
        TabletReshardJobMgr imageSide = new TabletReshardJobMgr();
        imageSide.getTabletReshardJobs().put(record.getJobId(), mergeJobCopy(record));
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        imageSide.save(image.getImageWriter());
        SRMetaBlockReader reader = image.getMetaBlockReader();
        TabletReshardJobMgr tabletReshardJobMgr = GlobalStateMgr.getCurrentState().getTabletReshardJobMgr();
        tabletReshardJobMgr.load(reader);
        reader.close();
        return (MergeTabletJob) tabletReshardJobMgr.getTabletReshardJob(record.getJobId());
    }
}
