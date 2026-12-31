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

import com.staros.proto.FileCacheInfo;
import com.staros.proto.FilePathInfo;
import com.starrocks.alter.ConcurrentLoad;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletRange;
import com.starrocks.catalog.Tuple;
import com.starrocks.catalog.Variant;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.Range;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.lock.LockTestUtils;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockHoldDepth;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.lake.LakeTable;
import com.starrocks.lake.LakeTablet;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.lake.Utils;
import com.starrocks.lake.compaction.CompactionMgr;
import com.starrocks.lake.compaction.PartitionIdentifier;
import com.starrocks.lake.compaction.PartitionStatistics;
import com.starrocks.lake.compaction.Quantiles;
import com.starrocks.load.InsertOverwriteJob;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.WALApplier;
import com.starrocks.planner.RangeDistributionPrunerTest;
import com.starrocks.proto.AggregatePublishVersionRequest;
import com.starrocks.proto.PublishVersionRequest;
import com.starrocks.proto.PublishVersionResponse;
import com.starrocks.proto.ReshardingTabletInfoPB;
import com.starrocks.proto.StatusPB;
import com.starrocks.proto.TabletRangePB;
import com.starrocks.proto.TxnInfoPB;
import com.starrocks.proto.VectorIndexBuildInfoPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.SplitTabletClause;
import com.starrocks.sql.ast.TabletList;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

public class SplitTabletJobTest {
    protected static ConnectContext connectContext;
    protected static StarRocksAssert starRocksAssert;
    private static Database db;
    private static OlapTable table;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);
        Config.enable_range_distribution = true;

        starRocksAssert.withDatabase("test").useDatabase("test");
        db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");

        String sql = "create table test_table (key1 int, key2 varchar(10))\n" +
                "order by(key1)\n" +
                "properties('replication_num' = '1'); ";
        starRocksAssert.withTable(sql);
        table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "test_table");

        LockTestUtils.fakeSynchronousExecutorOffTheCallersThread();
    }

    @Test
    public void testRunTabletReshardJob() throws Exception {
        installLakeServiceMock(this::addDataDrivenRanges);

        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex materializedIndex = physicalPartition.getLatestBaseIndex();
        List<Long> oldTabletIds = new ArrayList<>();
        for (Tablet tablet : materializedIndex.getTablets()) {
            oldTabletIds.add(tablet.getId());
        }
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        for (Long tabletId : oldTabletIds) {
            Assertions.assertNotNull(invertedIndex.getTabletMeta(tabletId));
        }
        long oldVersion = physicalPartition.getVisibleVersion();

        TabletReshardJob tabletReshardJob = createTabletReshardJob();
        Assertions.assertNotNull(tabletReshardJob);

        Assertions.assertEquals(TabletReshardJob.JobState.PENDING, tabletReshardJob.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());

        // Admission reserves the table.
        tabletReshardJob.init();
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, table.getState());

        tabletReshardJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, tabletReshardJob.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, table.getState());
        Assertions.assertEquals(0, tabletReshardJob.getEndTransactionId(), "no layout installed yet");

        tabletReshardJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, tabletReshardJob.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
        Assertions.assertTrue(tabletReshardJob.getEndTransactionId() > 0, "the new layout was installed");

        long newVersion = physicalPartition.getVisibleVersion();
        Assertions.assertTrue(newVersion == oldVersion + 1);

        MaterializedIndex newMaterializedIndex = physicalPartition.getLatestBaseIndex();
        Assertions.assertTrue(newMaterializedIndex != materializedIndex);

        Assertions.assertTrue(newMaterializedIndex.getTablets().size() > materializedIndex.getTablets().size());

        // The superseded (old) split-parent index is scheduled for removal in the recycle bin (issue
        // #75993) but LEFT INSTALLED on the partition, so an in-flight query planned against it can
        // finish reading until the retention expires. Its tablets stay registered in the inverted
        // index, and because the index is still on the partition its shards stay protected from the
        // per-shard StarMgrMetaSyncer reaper.
        for (Long tabletId : oldTabletIds) {
            Assertions.assertNotNull(invertedIndex.getTabletMeta(tabletId));
        }
        Assertions.assertNotNull(physicalPartition.getIndex(materializedIndex.getId()));
        Assertions.assertTrue(GlobalStateMgr.getCurrentState().getRecycleBin()
                .isMaterializedIndexRecycled(materializedIndex.getId()));

        for (Tablet tablet : newMaterializedIndex.getTablets()) {
            Assertions.assertNotNull(invertedIndex.getTabletMeta(tablet.getId()));
        }
    }

    /**
     * A load that commits while the job creates the new shards takes a version below the one the job commits,
     * so the gtid that labels the job's version must be drawn after the load's, when the job reserves the
     * version.
     */
    @Test
    public void testCommitVersionGtid() throws Exception {
        starRocksAssert.withTable("create table gtid_split_table (key1 int, key2 varchar(10)) order by(key1) "
                + "properties('replication_num' = '1')");
        OlapTable gtidTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "gtid_split_table");
        PhysicalPartition physicalPartition = gtidTable.getAllPhysicalPartitions().iterator().next();
        ConcurrentLoad.holdPublishDaemon();
        List<TxnInfoPB> publishedTxns = new CopyOnWriteArrayList<>();
        List<Long> publishedVersions = new CopyOnWriteArrayList<>();
        new MockUp<MockLakeService>() {
            @Mock
            public Future<PublishVersionResponse> publishVersion(PublishVersionRequest request) {
                return CompletableFuture.completedFuture(
                        recordPublish(List.of(request), publishedTxns, publishedVersions));
            }

            @Mock
            public Future<PublishVersionResponse> aggregatePublishVersion(AggregatePublishVersionRequest request) {
                return CompletableFuture.completedFuture(
                        recordPublish(request.publishReqs, publishedTxns, publishedVersions));
            }
        };
        AtomicReference<TransactionState> load = new AtomicReference<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public void createShardsForSplit(Invocation invocation, Map<Long, Long> newToOldShardId,
                                             Map<Long, List<Long>> newShardIdToGroupIds, FilePathInfo pathInfo,
                                             FileCacheInfo cacheInfo, Map<String, String> properties,
                                             ComputeResource computeResource, boolean unpinPlacement)
                    throws Exception {
                load.set(ConcurrentLoad.commit(db, gtidTable));
                invocation.proceed();
            }
        };
        long tabletId = physicalPartition.getLatestBaseIndex().getTablets().get(0).getId();
        SplitTabletClause clause = new SplitTabletClause(null, new TabletList(List.of(tabletId)),
                Map.of(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE, "-2"));
        clause.setTabletReshardTargetSize(-2);
        TabletReshardJob job = new SplitTabletJobFactory(db, gtidTable, clause).createTabletReshardJob();

        job.init();
        job.run();
        // The job waits for the load, which holds the version below the one the job reserved.
        Assertions.assertEquals(TabletReshardJob.JobState.PREPARING, job.getJobState());
        ConcurrentLoad.makeVisible(db, load.get());
        long deadlineMs = System.currentTimeMillis() + 60_000L;
        while (job.getJobState() != TabletReshardJob.JobState.FINISHED) {
            Assertions.assertTrue(System.currentTimeMillis() < deadlineMs, "job is still " + job.getJobState());
            job.run();
            Thread.sleep(10);
        }

        long loadVersion = ConcurrentLoad.versionIn(load.get(), gtidTable, physicalPartition.getId());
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
        installLakeServiceMock(this::addDataDrivenRanges);
        starRocksAssert.withTable("create table journal_split_table (key1 int, key2 varchar(10)) order by(key1) "
                + "properties('replication_num' = '1')");
        OlapTable journalTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "journal_split_table");
        PhysicalPartition physicalPartition = journalTable.getAllPhysicalPartitions().iterator().next();
        ConcurrentLoad.holdPublishDaemon();
        long loadId = ConcurrentLoad.begin(db, journalTable);
        AtomicLong nextVersionWhenJournaled = new AtomicLong();
        new MockUp<EditLog>() {
            @Mock
            public void logUpdateTabletReshardJob(Invocation invocation, TabletReshardJob job) {
                boolean reservationEntry = job.getJobState() == TabletReshardJob.JobState.PREPARING;
                if (reservationEntry) {
                    ConcurrentLoad.tryCommit(db, journalTable, loadId, 100);
                }
                invocation.proceed();
                if (reservationEntry) {
                    nextVersionWhenJournaled.set(physicalPartition.getNextVersion());
                }
            }
        };
        long tabletId = physicalPartition.getLatestBaseIndex().getTablets().get(0).getId();
        SplitTabletClause clause = new SplitTabletClause(null, new TabletList(List.of(tabletId)),
                Map.of(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE, "-2"));
        clause.setTabletReshardTargetSize(-2);
        TabletReshardJob job = new SplitTabletJobFactory(db, journalTable, clause).createTabletReshardJob();
        long reservedVersion = physicalPartition.getNextVersion();

        job.init();
        job.runPendingJob();

        GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        Assertions.assertEquals(TransactionStatus.PREPARE,
                txnMgr.getTransactionState(db.getId(), loadId).getTransactionStatus());
        Assertions.assertEquals(reservedVersion + 1, nextVersionWhenJournaled.get());
        TransactionState load = ConcurrentLoad.commit(db, journalTable, loadId);
        Assertions.assertEquals(reservedVersion + 1,
                ConcurrentLoad.versionIn(load, journalTable, physicalPartition.getId()));

        // The job publishes the version it reserved, then waits in CLEANING for the load above it.
        long deadlineMs = System.currentTimeMillis() + 60_000L;
        while (job.getJobState() != TabletReshardJob.JobState.CLEANING) {
            Assertions.assertTrue(System.currentTimeMillis() < deadlineMs, "job is still " + job.getJobState());
            job.run();
            Thread.sleep(10);
        }
        ConcurrentLoad.makeVisible(db, load);
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, job.getJobState());
    }

    /**
     * A load committed right above the split's version finishes as soon as the split makes its version visible, so the
     * split's CLEANING record, which makes that version visible on replay, has to be journaled first. Otherwise every FE
     * replaying the journal fails on the load's VISIBLE record.
     */
    @Test
    public void testCleaningJournaledBeforeNextLoadIsVisible() throws Exception {
        installLakeServiceMock(this::addDataDrivenRanges);
        starRocksAssert.withTable("create table cleaning_order_split_table (key1 int, key2 varchar(10)) "
                + "order by(key1) properties('replication_num' = '1')");
        OlapTable cleaningTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "cleaning_order_split_table");
        TabletReshardJob job = createTabletReshardJob(cleaningTable,
                cleaningTable.getAllPhysicalPartitions().iterator().next());

        ReshardJournalReplay.checkCleaningJournaledBeforeNextLoadIsVisible(db, cleaningTable, job);
    }

    @Test
    public void testFailedCleaningJournalLeavesLayoutUnchanged() throws Exception {
        checkFailedCleaningJournalLeavesLayoutUnchanged("failed_cleaning_split_table", this::addDataDrivenRanges);
    }

    /** The same after the split fell back to an identical tablet, which drops new tablets in the RUNNING step. */
    @Test
    public void testFailedCleaningJournalLeavesLayoutUnchangedAfterIdenticalFallback() throws Exception {
        checkFailedCleaningJournalLeavesLayoutUnchanged("failed_cleaning_fallback_table",
                this::addFallbackToIdenticalRanges);
    }

    private void checkFailedCleaningJournalLeavesLayoutUnchanged(
            String tableName, BiConsumer<ReshardingTabletInfoPB, Map<Long, TabletRangePB>> rangeBuilder)
            throws Exception {
        installLakeServiceMock(rangeBuilder);
        starRocksAssert.withTable("create table " + tableName + " (key1 int, key2 varchar(10)) order by(key1) "
                + "properties('replication_num' = '1')");
        OlapTable target = (OlapTable) db.getTable(tableName);
        PhysicalPartition physicalPartition = target.getAllPhysicalPartitions().iterator().next();
        ReshardJournalReplay.checkFailedCleaningJournalLeavesLayoutUnchanged(
                createTabletReshardJob(target, physicalPartition), physicalPartition);
    }

    /**
     * Whether the new layout can be installed is checked for every partition before the CLEANING record is journaled.
     * A partition that cannot take it stops the job before anything is journaled or installed in any partition, the
     * partitions checked before it included.
     */
    @Test
    public void testUninstallableLayoutJournalsNothing() throws Exception {
        installLakeServiceMock(this::addDataDrivenRanges);
        starRocksAssert.withTable("create table uninstallable_split_table (p int, k int, v int) partition by range(p) "
                + "(partition p1 values [('0'), ('10')), partition p2 values [('10'), ('20'))) "
                + "order by(k) properties('replication_num' = '1')");
        OlapTable target = (OlapTable) db.getTable("uninstallable_split_table");
        List<Long> tabletIds = target.getAllPhysicalPartitions().stream()
                .map(partition -> partition.getLatestBaseIndex().getTablets().get(0).getId())
                .collect(Collectors.toList());
        SplitTabletClause clause = new SplitTabletClause(null, new TabletList(tabletIds),
                Map.of(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE, "-2"));
        clause.setTabletReshardTargetSize(-2);
        SplitTabletJob job = (SplitTabletJob) new SplitTabletJobFactory(db, target, clause).createTabletReshardJob();
        List<ReshardingPhysicalPartition> reshardingPartitions =
                new ArrayList<>(job.getReshardingPhysicalPartitions().values());
        Assertions.assertEquals(2, reshardingPartitions.size());
        AtomicInteger cleaningRecords = ReshardJournalReplay.countCleaningRecords(false);
        job.init();
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, job.getJobState());

        PhysicalPartition first = target.getPhysicalPartition(reshardingPartitions.get(0).getPhysicalPartitionId());
        MaterializedIndex firstOldIndex = first.getLatestBaseIndex();
        long firstVisibleVersion = first.getVisibleVersion();
        // The partition the install reaches last cannot take its new index, which is already there. An install
        // that checked each partition only when it reached it would have changed the first one before failing.
        ReshardingPhysicalPartition last = reshardingPartitions.get(1);
        MaterializedIndex lastNewIndex = last.getReshardingIndexes().values().iterator().next().getMaterializedIndex();
        try (LockedObject<OlapTable> lockedTable = job.getLockedTable(LockType.WRITE)) {
            lockedTable.get().getPhysicalPartition(last.getPhysicalPartitionId())
                    .addMaterializedIndex(lastNewIndex, true);
        }

        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, job.getJobState());
        Assertions.assertEquals(0, cleaningRecords.get());
        Assertions.assertEquals(firstVisibleVersion, first.getVisibleVersion());
        Assertions.assertSame(firstOldIndex, first.getLatestBaseIndex());
    }


    /**
     * Records the transactions and the version of each reshard publish, and answers it the way a BE splits the
     * tablets by their data.
     */
    private PublishVersionResponse recordPublish(List<PublishVersionRequest> requests, List<TxnInfoPB> txns,
                                                 List<Long> versions) {
        PublishVersionResponse response = new PublishVersionResponse();
        response.status = new StatusPB();
        response.status.statusCode = TStatusCode.OK.getValue();
        response.tabletRanges = new HashMap<>();
        for (PublishVersionRequest request : requests) {
            if (request.reshardingTabletInfos == null) {
                continue;
            }
            txns.addAll(request.txnInfos);
            versions.add(request.newVersion);
            for (ReshardingTabletInfoPB info : request.reshardingTabletInfos) {
                addDataDrivenRanges(info, response.tabletRanges);
            }
        }
        return response;
    }

    @Test
    public void testPkOrderByFactoryLeavesBoundarySelectionToBePkIndex() throws Exception {
        starRocksAssert.withTable("CREATE TABLE pk_order_by_split "
                + "(pk1 int not null, pk2 int not null, sort_col int not null) "
                + "PRIMARY KEY(pk1, pk2) ORDER BY(sort_col) "
                + "PROPERTIES('replication_num' = '1', 'file_bundling' = 'true')");
        OlapTable pkOrderByTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "pk_order_by_split");
        PhysicalPartition physicalPartition = pkOrderByTable.getAllPhysicalPartitions().iterator().next();
        long tabletId = physicalPartition.getLatestBaseIndex().getTablets().get(0).getId();

        SplitTabletClause clause = new SplitTabletClause(null, new TabletList(List.of(tabletId)),
                Map.of(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE, "-2"));
        clause.setTabletReshardTargetSize(-2);
        SplitTabletJob job = (SplitTabletJob) new SplitTabletJobFactory(db, pkOrderByTable, clause)
                .createTabletReshardJob();

        SplittingTablet splittingTablet = job.getReshardingPhysicalPartitions().values().stream()
                .flatMap(partition -> partition.getReshardingIndexes().values().stream())
                .flatMap(index -> index.getReshardingTablets().stream())
                .map(ReshardingTablet::getSplittingTablet)
                .filter(java.util.Objects::nonNull)
                .findFirst().orElseThrow();
        Assertions.assertTrue(splittingTablet.getNewTabletRanges().isEmpty(),
                "ordinary split must let BE derive PK boundaries from the cloud-native PK index");
        Assertions.assertTrue(splittingTablet.getNewTabletIds().size() > 1);
    }

    /**
     * The pre-split that INSERT OVERWRITE runs on its new, empty temporary partition leaves the ORDER BY != PK
     * children nothing inherited from the parent, so CLEANING does not wait for an UNSHARE compaction. The parent
     * stays queryable until the FINISHED record is durable, and only then is it unpinned and recycled.
     */
    @Test
    public void testEmptyTemporaryPartitionSplitFinishesWithoutUnshare() throws Exception {
        installLakeServiceMock(this::addDataDrivenRanges);
        OlapTable pkTable = createSeparateSortKeyTable("split_empty_partition_pk_sort");
        PhysicalPartition partition = temporaryPartition(pkTable, "tp1");
        InsertOverwriteJob overwrite = registerOverwriteJob(pkTable, partition);
        long baseMetaId = pkTable.getBaseIndexMetaId();
        long oldIndexId = partition.getLatestBaseIndex().getId();
        Assertions.assertEquals(PhysicalPartition.PARTITION_INIT_VERSION, partition.getVisibleVersion());
        Map<Long, Integer> unshareTriggers = countUnshareTriggers();
        SplitTabletJob job = (SplitTabletJob) createTabletReshardJob(pkTable, partition);

        AtomicBoolean unsharingAtFinish = new AtomicBoolean();
        AtomicBoolean recycledAtFinish = new AtomicBoolean(true);
        AtomicLong schemaUpdateTimeAtFinish = new AtomicLong();
        AtomicInteger parentInfosAtFinish = new AtomicInteger(-1);
        new MockUp<EditLog>() {
            @Mock
            public void logUpdateTabletReshardJob(Invocation invocation, TabletReshardJob record, WALApplier applier) {
                if (record.getJobState() == TabletReshardJob.JobState.FINISHED) {
                    unsharingAtFinish.set(partition.isUnsharing());
                    recycledAtFinish.set(GlobalStateMgr.getCurrentState().getRecycleBin()
                            .isMaterializedIndexRecycled(oldIndexId));
                    schemaUpdateTimeAtFinish.set(pkTable.lastSchemaUpdateTime.get());
                    parentInfosAtFinish.set(job.collectParentPublishInfos(
                            Set.copyOf(partition.getLatestBaseIndex().getTabletIdsInOrder())).size());
                }
                invocation.proceed();
            }
        };

        job.init();
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, job.getJobState());
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, job.getJobState());
        Assertions.assertTrue(unshareTriggers.isEmpty(), "no UNSHARE was needed: " + unshareTriggers);

        MaterializedIndex newIndex = partition.getLatestBaseIndex();
        Assertions.assertNotEquals(oldIndexId, newIndex.getId());
        Assertions.assertFalse(partition.isUnsharing());
        Assertions.assertEquals(newIndex.getId(), partition.getQueryableIndex(baseMetaId).getId());
        Assertions.assertTrue(GlobalStateMgr.getCurrentState().getRecycleBin().isMaterializedIndexRecycled(oldIndexId));

        // Until the FINISHED record was durable the parent stayed queryable, with its metadata pages still produced
        // for every publish, and was not recycled yet.
        Assertions.assertTrue(unsharingAtFinish.get());
        Assertions.assertFalse(recycledAtFinish.get());
        Assertions.assertTrue(parentInfosAtFinish.get() > 0);
        // The cutover after it invalidated optimistic plans, and no publish produces parent pages any more.
        Assertions.assertTrue(pkTable.lastSchemaUpdateTime.get() > schemaUpdateTimeAtFinish.get());
        Assertions.assertTrue(job.collectParentPublishInfos(Set.copyOf(newIndex.getTabletIdsInOrder())).isEmpty());
        deregisterOverwriteJob(overwrite);
    }

    /**
     * An empty partition that is not temporary can still be written by a writer that resolved the old layout before
     * the split but takes its transaction id after it, as a bypass write or a replication job can; such a commit after
     * the resharding tablets are unregistered would publish the parent only, and the file bundle of that version would
     * lack the children. So it keeps waiting for UNSHARE.
     */
    @Test
    public void testEmptyFormalPartitionSplitStillWaitsForUnshare() throws Exception {
        installLakeServiceMock(this::addDataDrivenRanges);
        OlapTable pkTable = createSeparateSortKeyTable("split_empty_formal_partition_pk_sort");
        PhysicalPartition partition = pkTable.getPartition("p1").getDefaultPhysicalPartition();
        Assertions.assertEquals(PhysicalPartition.PARTITION_INIT_VERSION, partition.getVisibleVersion());
        Map<Long, Integer> unshareTriggers = countUnshareTriggers();
        TabletReshardJob job = createTabletReshardJob(pkTable, partition);

        job.init();
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, job.getJobState());
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, job.getJobState());
        Assertions.assertTrue(partition.isUnsharing());
        Assertions.assertTrue(unshareTriggers.getOrDefault(partition.getId(), 0) >= 1);

        Assertions.assertTrue(partition.finishUnshare());
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, job.getJobState());
    }

    /**
     * A temporary partition that a user added, rather than one an INSERT OVERWRITE created for its own write, is
     * listed to clients and can be written by a bypass write, so its empty split keeps waiting for UNSHARE too.
     */
    @Test
    public void testEmptyUserTemporaryPartitionSplitStillWaitsForUnshare() throws Exception {
        installLakeServiceMock(this::addDataDrivenRanges);
        OlapTable pkTable = createSeparateSortKeyTable("split_empty_user_temp_partition_pk_sort");
        PhysicalPartition partition = temporaryPartition(pkTable, "tp1");
        Map<Long, Integer> unshareTriggers = countUnshareTriggers();
        TabletReshardJob job = createTabletReshardJob(pkTable, partition);

        job.init();
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, job.getJobState());
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, job.getJobState());
        Assertions.assertTrue(partition.isUnsharing());
        Assertions.assertTrue(unshareTriggers.getOrDefault(partition.getId(), 0) >= 1);

        Assertions.assertTrue(partition.finishUnshare());
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, job.getJobState());
    }

    /**
     * A FINISHED record that cannot be journaled -- the FE is giving up leadership -- leaves the parent pinned and not
     * recycled, and the job in CLEANING, so the leader that runs the job next finishes it.
     */
    @Test
    public void testFailedFinishedJournalKeepsThePin() throws Exception {
        installLakeServiceMock(this::addDataDrivenRanges);
        OlapTable pkTable = createSeparateSortKeyTable("split_empty_partition_failed_finish");
        PhysicalPartition partition = temporaryPartition(pkTable, "tp1");
        InsertOverwriteJob overwrite = registerOverwriteJob(pkTable, partition);
        long oldIndexId = partition.getLatestBaseIndex().getId();
        TabletReshardJob job = createTabletReshardJob(pkTable, partition);

        EditLog editLog = GlobalStateMgr.getCurrentState().getEditLog();
        AtomicBoolean closeBeforeFinished = new AtomicBoolean(true);
        new MockUp<EditLog>() {
            @Mock
            public void logUpdateTabletReshardJob(Invocation invocation, TabletReshardJob record, WALApplier applier) {
                if (record.getJobState() == TabletReshardJob.JobState.FINISHED && closeBeforeFinished.getAndSet(false)) {
                    editLog.closeWalGate();
                }
                invocation.proceed();
            }
        };

        job.init();
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, job.getJobState());
        try {
            job.run();
        } finally {
            editLog.openWalGate();
        }
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, job.getJobState());
        Assertions.assertTrue(partition.isUnsharing());
        Assertions.assertFalse(GlobalStateMgr.getCurrentState().getRecycleBin().isMaterializedIndexRecycled(oldIndexId));

        runUntilDone(job);
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, job.getJobState());
        Assertions.assertFalse(partition.isUnsharing());
        Assertions.assertTrue(GlobalStateMgr.getCurrentState().getRecycleBin().isMaterializedIndexRecycled(oldIndexId));
        deregisterOverwriteJob(overwrite);
    }

    /**
     * A partition that held data when it was split has children sharing the parent's rowsets: CLEANING still waits for
     * the UNSHARE that rewrites them, and the FINISHED record that follows that UNSHARE has no pin left to release.
     */
    @Test
    public void testNonEmptyPartitionSplitStillWaitsForUnshare() throws Exception {
        installLakeServiceMock(this::addDataDrivenRanges);
        OlapTable pkTable = createSeparateSortKeyTable("split_loaded_partition_pk_sort");
        PhysicalPartition partition = temporaryPartition(pkTable, "tp1");
        InsertOverwriteJob overwrite = registerOverwriteJob(pkTable, partition);
        // As if one load had been published.
        partition.setVisibleVersion(PhysicalPartition.PARTITION_INIT_VERSION + 1, System.currentTimeMillis());
        partition.setNextVersion(PhysicalPartition.PARTITION_INIT_VERSION + 2);
        Map<Long, Integer> unshareTriggers = countUnshareTriggers();
        TabletReshardJob job = createTabletReshardJob(pkTable, partition);

        job.init();
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, job.getJobState());
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, job.getJobState());
        Assertions.assertTrue(partition.isUnsharing());
        Assertions.assertTrue(unshareTriggers.getOrDefault(partition.getId(), 0) >= 1);

        // The UNSHARE becomes visible and cuts the queries over.
        Assertions.assertTrue(partition.finishUnshare());
        long schemaUpdateTime = pkTable.lastSchemaUpdateTime.get();
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, job.getJobState());
        Assertions.assertEquals(schemaUpdateTime, pkTable.lastSchemaUpdateTime.get());
        deregisterOverwriteJob(overwrite);
    }

    /**
     * A load that wrote the old layout of an empty partition and commits above the split's version is cross-published
     * into every child as shared rowsets. CLEANING waits for it, and once it is visible the partition is no longer the
     * split's output, so it waits for the UNSHARE as before.
     */
    @Test
    public void testEmptyPartitionSplitStillWaitsForUnshareAfterAnOldLayoutLoad() throws Exception {
        installLakeServiceMock(this::addDataDrivenRanges);
        ConcurrentLoad.holdPublishDaemon();
        OlapTable pkTable = createSeparateSortKeyTable("split_empty_partition_old_layout_load");
        PhysicalPartition partition = temporaryPartition(pkTable, "tp1");
        InsertOverwriteJob overwrite = registerOverwriteJob(pkTable, partition);
        long commitVersion = partition.getVisibleVersion() + 1;
        Map<Long, Integer> unshareTriggers = countUnshareTriggers();
        long loadId = ConcurrentLoad.begin(db, pkTable);
        TabletReshardJob job = createTabletReshardJob(pkTable, partition);

        job.init();
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, job.getJobState());
        TransactionState load = ConcurrentLoad.commit(db, pkTable, loadId);
        Assertions.assertEquals(commitVersion + 1, ConcurrentLoad.versionIn(load, pkTable, partition.getId()));

        // Installed, but CLEANING waits for the committed load before it looks at UNSHARE at all.
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, job.getJobState());
        Assertions.assertTrue(partition.isUnsharing());
        Assertions.assertTrue(unshareTriggers.isEmpty());

        ConcurrentLoad.makeVisible(db, load);
        Assertions.assertEquals(commitVersion + 1, partition.getVisibleVersion());
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, job.getJobState());
        Assertions.assertTrue(partition.isUnsharing());
        Assertions.assertTrue(unshareTriggers.getOrDefault(partition.getId(), 0) >= 1);

        Assertions.assertTrue(partition.finishUnshare());
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, job.getJobState());
        deregisterOverwriteJob(overwrite);
    }

    /**
     * A writer that resolved the old layout before the split installed the new one but took its transaction id
     * afterwards -- a bypass write registers the index of the tablets it wrote -- is not waited on by CLEANING. Once
     * it has committed above the split's version, its publish is cross-published into every child even though the
     * partition's visible version is still the split's, so the partition keeps waiting for UNSHARE and the resharding
     * tablets stay registered for that publish.
     */
    @Test
    public void testEmptyPartitionSplitStillWaitsForUnshareAfterACommitAboveTheWatermark() throws Exception {
        installLakeServiceMock(this::addDataDrivenRanges);
        ConcurrentLoad.holdPublishDaemon();
        OlapTable pkTable = createSeparateSortKeyTable("split_empty_partition_late_writer");
        PhysicalPartition partition = temporaryPartition(pkTable, "tp1");
        InsertOverwriteJob overwrite = registerOverwriteJob(pkTable, partition);
        long commitVersion = partition.getVisibleVersion() + 1;
        MaterializedIndex oldIndex = partition.getLatestBaseIndex();
        Map<Long, Integer> unshareTriggers = countUnshareTriggers();
        // Keeps CLEANING in its wait for earlier transactions until the late writer has committed.
        long blockerId = ConcurrentLoad.begin(db, pkTable);
        SplitTabletJob job = (SplitTabletJob) createTabletReshardJob(pkTable, partition);

        job.init();
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, job.getJobState());
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, job.getJobState());

        // CLEANING waits for transactions up to and including the end transaction id; take one above it.
        GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        long lateId = ConcurrentLoad.begin(db, pkTable);
        while (lateId <= job.endTransactionId) {
            txnMgr.abortTransaction(db.getId(), lateId, "below the end transaction id");
            lateId = ConcurrentLoad.begin(db, pkTable);
        }
        txnMgr.getTransactionState(db.getId(), lateId)
                .addPartitionLoadedIndexes(pkTable.getId(), partition.getId(), List.of(oldIndex.getId()));
        long backendId = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendIds().get(0);
        List<TabletCommitInfo> oldTablets = oldIndex.getTablets().stream()
                .map(tablet -> new TabletCommitInfo(tablet.getId(), backendId)).collect(Collectors.toList());
        try (AutoCloseableLock ignored = new AutoCloseableLock(db.getId(), pkTable.getId(), LockType.WRITE)) {
            txnMgr.commitTransaction(db.getId(), lateId, oldTablets, new ArrayList<>(), null);
        }
        TransactionState late = txnMgr.getTransactionState(db.getId(), lateId);
        Assertions.assertEquals(commitVersion + 1, ConcurrentLoad.versionIn(late, pkTable, partition.getId()));
        Assertions.assertEquals(commitVersion, partition.getVisibleVersion());
        txnMgr.abortTransaction(db.getId(), blockerId, "unblock cleaning");

        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, job.getJobState());
        Assertions.assertTrue(partition.isUnsharing());
        Assertions.assertTrue(unshareTriggers.getOrDefault(partition.getId(), 0) >= 1);
        Assertions.assertNotNull(GlobalStateMgr.getCurrentState().getTabletReshardJobMgr()
                .getReshardingTablet(oldIndex.getTablets().get(0).getId(), commitVersion + 1));

        ConcurrentLoad.makeVisible(db, late);
        Assertions.assertTrue(partition.finishUnshare());
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, job.getJobState());
        deregisterOverwriteJob(overwrite);
    }

    /**
     * One pre-split job over an empty partition and a loaded one: only the loaded one is sent to UNSHARE. The empty
     * one keeps serving queries from its parent until the job finishes, and is unpinned with the FINISHED record.
     */
    @Test
    public void testMixedPartitionsReleaseTheEmptyOneOnlyAtFinish() throws Exception {
        installLakeServiceMock(this::addEchoedRanges);
        OlapTable pkTable = createSeparateSortKeyTable("split_mixed_partitions_pk_sort");
        long baseMetaId = pkTable.getBaseIndexMetaId();
        PhysicalPartition empty = temporaryPartition(pkTable, "tp1");
        PhysicalPartition loaded = temporaryPartition(pkTable, "tp2");
        InsertOverwriteJob overwrite = registerOverwriteJob(pkTable, empty, loaded);
        loaded.setVisibleVersion(PhysicalPartition.PARTITION_INIT_VERSION + 1, System.currentTimeMillis());
        loaded.setNextVersion(PhysicalPartition.PARTITION_INIT_VERSION + 2);
        Map<Long, Integer> unshareTriggers = countUnshareTriggers();

        // Two children per old tablet, split at pk1 = 50, as a sample-based pre-split asks for.
        Map<Long, List<TabletRange>> boundaries = new HashMap<>();
        for (PhysicalPartition partition : List.of(empty, loaded)) {
            Tablet oldTablet = partition.getLatestBaseIndex().getTablets().get(0);
            oldTablet.setRange(new TabletRange());
            Tuple boundary = new Tuple(List.of(Variant.of(IntegerType.INT, "50")));
            boundaries.put(oldTablet.getId(),
                    List.of(new TabletRange(Range.lt(boundary)), new TabletRange(Range.ge(boundary))));
        }
        SplitTabletJob job = (SplitTabletJob) SplitTabletJobFactory.forExternalBoundaries(db, pkTable, boundaries);
        Assertions.assertEquals(Set.of(empty.getId(), loaded.getId()), job.getReshardingPhysicalPartitions().keySet());

        job.init();
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, job.getJobState());
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, job.getJobState());
        Assertions.assertEquals(Set.of(loaded.getId()), unshareTriggers.keySet());
        Assertions.assertTrue(empty.isUnsharing());
        Assertions.assertFalse(
                job.collectParentPublishInfos(Set.copyOf(empty.getLatestBaseIndex().getTabletIdsInOrder())).isEmpty());

        Assertions.assertTrue(loaded.finishUnshare());
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, job.getJobState());
        Assertions.assertFalse(empty.isUnsharing());
        Assertions.assertEquals(empty.getLatestBaseIndex().getId(), empty.getQueryableIndex(baseMetaId).getId());
        Assertions.assertEquals(Set.of(loaded.getId()), unshareTriggers.keySet());
        deregisterOverwriteJob(overwrite);
    }

    @Test
    public void testEmptyTemporaryPartitionSplitReleasesPinOnReplay() throws Exception {
        installLakeServiceMock(this::addDataDrivenRanges);
        OlapTable pkTable = createSeparateSortKeyTable("split_empty_partition_replay");
        PhysicalPartition partition = temporaryPartition(pkTable, "tp1");
        InsertOverwriteJob overwrite = registerOverwriteJob(pkTable, partition);
        TabletReshardJob job = createTabletReshardJob(pkTable, partition);

        ReshardJournalReplay.checkFinishedRecordReleasesQueryPin(db, pkTable, partition, job);
        deregisterOverwriteJob(overwrite);
    }

    // An ORDER BY != PK table with partitions p1 [, 100) and p2 [100, 200), and empty temporary partitions tp1 and tp2
    // over the same ranges, as INSERT OVERWRITE adds them.
    private OlapTable createSeparateSortKeyTable(String tableName) throws Exception {
        starRocksAssert.withTable("CREATE TABLE " + tableName + " (pk1 int not null, sort_col int not null, v int) "
                + "PRIMARY KEY(pk1) PARTITION BY RANGE(pk1) (PARTITION p1 VALUES LESS THAN (\"100\"), "
                + "PARTITION p2 VALUES LESS THAN (\"200\")) ORDER BY(sort_col) "
                + "PROPERTIES('replication_num' = '1', 'file_bundling' = 'true')");
        starRocksAssert.alterTable("ALTER TABLE " + tableName
                + " ADD TEMPORARY PARTITION tp1 VALUES LESS THAN (\"100\")");
        starRocksAssert.alterTable("ALTER TABLE " + tableName
                + " ADD TEMPORARY PARTITION tp2 VALUES [(\"100\"), (\"200\"))");
        OlapTable pkTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), tableName);
        Assertions.assertTrue(MetaUtils.hasSeparateSortKey(pkTable, pkTable.getBaseIndexMetaId()));
        return pkTable;
    }

    private static PhysicalPartition temporaryPartition(OlapTable table, String name) {
        return table.getPartition(name, true).getDefaultPhysicalPartition();
    }

    // A running static INSERT OVERWRITE job on the table that owns the given temporary partitions, as the overwrite
    // that creates and pre-splits them does. The caller deregisters it.
    private static InsertOverwriteJob registerOverwriteJob(OlapTable table, PhysicalPartition... temporaryPartitions) {
        InsertOverwriteJob job = new InsertOverwriteJob(GlobalStateMgr.getCurrentState().getNextId(), db.getId(),
                table.getId(), List.of(), false);
        job.setTmpPartitionIds(Arrays.stream(temporaryPartitions).map(PhysicalPartition::getParentId)
                .collect(Collectors.toList()));
        Assertions.assertTrue(GlobalStateMgr.getCurrentState().getInsertOverwriteJobMgr().registerOverwriteJob(job));
        return job;
    }

    private static void deregisterOverwriteJob(InsertOverwriteJob job) {
        GlobalStateMgr.getCurrentState().getInsertOverwriteJobMgr().deregisterOverwriteJob(job.getJobId());
    }

    // UNSHARE requests by physical partition id, from now on.
    private static Map<Long, Integer> countUnshareTriggers() {
        Map<Long, Integer> triggers = new ConcurrentHashMap<>();
        new MockUp<CompactionMgr>() {
            @Mock
            public PartitionStatistics triggerUnshareCompaction(Invocation invocation, PartitionIdentifier partition) {
                triggers.merge(partition.getPartitionId(), 1, Integer::sum);
                return invocation.proceed();
            }
        };
        return triggers;
    }

    @Test
    public void testRunBumpsOptimisticVersion() throws Exception {
        installLakeServiceMock(this::addDataDrivenRanges);

        long beforeSplit = table.lastSchemaUpdateTime.get();

        TabletReshardJob tabletReshardJob = createTabletReshardJob();
        Assertions.assertNotNull(tabletReshardJob);
        tabletReshardJob.init();
        tabletReshardJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, tabletReshardJob.getJobState());

        // The plan invalidation has to be in place when the split children are installed, not only once the
        // job is done: a lock-free plan reads the visible version its table copy recorded and the layout later.
        long beforeInstall = table.lastSchemaUpdateTime.get();
        List<Long> invalidationAtInstall = new ArrayList<>();
        new MockUp<PhysicalPartition>() {
            @Mock
            public void addMaterializedIndex(Invocation invocation, MaterializedIndex index, boolean isBaseIndex) {
                invalidationAtInstall.add(table.lastSchemaUpdateTime.get());
                invocation.proceed(index, isBaseIndex);
            }
        };

        // runRunningJob() -> addNewMaterializedIndexes() installs the split-child indexes and changes
        // the partition tablet layout. It must bump lastSchemaUpdateTime so a query planned concurrently
        // is re-planned by StatementPlanner's retry loop against the new layout, instead of failing with
        // "Invalid tablet id ... The tablet may have been dropped". This runs on the RUNNING step.
        tabletReshardJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, tabletReshardJob.getJobState());

        long afterSplit = table.lastSchemaUpdateTime.get();
        Assertions.assertTrue(afterSplit > beforeSplit,
                "split must bump lastSchemaUpdateTime (before=" + beforeSplit + ", after=" + afterSplit + ")");
        Assertions.assertFalse(invalidationAtInstall.isEmpty(), "the split installed no index");
        Assertions.assertTrue(invalidationAtInstall.stream().allMatch(time -> time > beforeInstall),
                "plans must be invalidated before the split children are installed (before=" + beforeInstall
                        + ", at install=" + invalidationAtInstall + ")");
    }

    @Test
    public void testFallbackToIdenticalTablet() throws Exception {
        installLakeServiceMock(this::addFallbackToIdenticalRanges);
        // Nothing was split, so cleaning must not abort the partition's compactions.
        AtomicReference<Set<Long>> abortPartitionIdsArg = new AtomicReference<>();
        new MockUp<CompactionMgr>() {
            @Mock
            public Set<Long> cancelPreviousCompactions(Invocation invocation, long endTransactionId, long dbId,
                    long tableId, Set<Long> includePartitionIds, Set<Long> abortPartitionIds) {
                abortPartitionIdsArg.set(Set.copyOf(abortPartitionIds));
                return invocation.proceed();
            }
        };

        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex materializedIndex = physicalPartition.getLatestBaseIndex();
        long oldVersion = physicalPartition.getVisibleVersion();

        TabletReshardJob tabletReshardJob = createTabletReshardJob();
        Assertions.assertNotNull(tabletReshardJob);

        Assertions.assertEquals(TabletReshardJob.JobState.PENDING, tabletReshardJob.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());

        // Admission reserves the table.
        tabletReshardJob.init();
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, table.getState());

        tabletReshardJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, tabletReshardJob.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, table.getState());

        tabletReshardJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, tabletReshardJob.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
        Assertions.assertEquals(Set.of(), abortPartitionIdsArg.get());

        long newVersion = physicalPartition.getVisibleVersion();
        Assertions.assertTrue(newVersion == oldVersion + 1);

        MaterializedIndex newMaterializedIndex = physicalPartition.getLatestBaseIndex();
        Assertions.assertTrue(newMaterializedIndex != materializedIndex);

        Assertions.assertTrue(newMaterializedIndex.getTablets().size() == materializedIndex.getTablets().size());
    }

    @Test
    public void testReplayTabletReshardJob() throws Exception {
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex materializedIndex = physicalPartition.getLatestBaseIndex();
        long oldVersion = physicalPartition.getVisibleVersion();

        TabletReshardJob tabletReshardJob = createTabletReshardJob();
        Assertions.assertNotNull(tabletReshardJob);

        // In production the original leader's runPendingJob calls createShardsOnStarOS
        // before the followers ever replay this job, so the new shards exist on staros
        // at replay time. Mirror that here so subsequent tests (which reuse the shared
        // static table fixture) find every tablet in the FE catalog backed by a real
        // staros shard.
        ((SplitTabletJob) tabletReshardJob).createShardsOnStarOS();

        Assertions.assertEquals(TabletReshardJob.JobState.PENDING, tabletReshardJob.getJobState());
        tabletReshardJob.replay();
        // replayPendingJob now performs the table reservation (moved here from replayPreparingJob).
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, table.getState());

        tabletReshardJob.setJobState(TabletReshardJob.JobState.PREPARING);
        tabletReshardJob.replay();
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, table.getState());

        tabletReshardJob.setJobState(TabletReshardJob.JobState.RUNNING);
        tabletReshardJob.replay();

        tabletReshardJob.setJobState(TabletReshardJob.JobState.CLEANING);
        tabletReshardJob.replay();

        // After CLEANING replay, the new tablets have been added to the partition
        // but without proper ranges (they have default Range.all() with null bounds).
        // We need to set proper contiguous ranges for the new tablets to satisfy
        // the strict validation in shareAdjacentTabletRangeBounds().
        MaterializedIndex newMaterializedIndex = physicalPartition.getLatestBaseIndex();
        List<Tablet> newTablets = newMaterializedIndex.getTablets();
        List<Long> newTabletIds = new ArrayList<>();
        for (Tablet tablet : newTablets) {
            newTabletIds.add(tablet.getId());
        }
        Map<Long, TabletRangePB> tabletRanges = createContiguousTabletRanges(newTabletIds);
        for (Tablet tablet : newTablets) {
            TabletRangePB rangePB = tabletRanges.get(tablet.getId());
            if (rangePB != null) {
                tablet.setRange(TabletRange.fromProto(rangePB));
            }
        }
        // Now call shareAdjacentTabletRangeBounds to optimize memory
        newMaterializedIndex.shareAdjacentTabletRangeBounds();

        tabletReshardJob.setJobState(TabletReshardJob.JobState.FINISHED);
        tabletReshardJob.replay();
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());

        long newVersion = physicalPartition.getVisibleVersion();
        Assertions.assertTrue(newVersion == oldVersion + 1);

        Assertions.assertTrue(newMaterializedIndex != materializedIndex);

        Assertions.assertTrue(newMaterializedIndex.getTablets().size() > materializedIndex.getTablets().size());
    }

    @Test
    public void testAbortTabletReshardJob() throws Exception {
        TabletReshardJob tabletReshardJob = createTabletReshardJob();
        Assertions.assertNotNull(tabletReshardJob);

        // Admission reserves the table; abort must release it back to NORMAL.
        tabletReshardJob.init();
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, table.getState());

        tabletReshardJob.abort("test abort");
        Assertions.assertEquals(TabletReshardJob.JobState.ABORTING, tabletReshardJob.getJobState());

        tabletReshardJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.ABORTED, tabletReshardJob.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
    }

    @Test
    public void testReplayAbortTabletReshardJob() throws Exception {
        TabletReshardJob tabletReshardJob = createTabletReshardJob();
        Assertions.assertNotNull(tabletReshardJob);

        Assertions.assertEquals(TabletReshardJob.JobState.PENDING, tabletReshardJob.getJobState());
        tabletReshardJob.replay();

        tabletReshardJob.setJobState(TabletReshardJob.JobState.ABORTING);
        tabletReshardJob.replay();

        tabletReshardJob.setJobState(TabletReshardJob.JobState.ABORTED);
        tabletReshardJob.replay();
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
    }

    @Test
    public void testRunRunningUsesBackgroundComputeResource() throws Exception {
        SplitTabletJob splitJob = (SplitTabletJob) createTabletReshardJob();
        splitJob.init();
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        ComputeResource expectedResource = WarehouseComputeResource.of(10086L);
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
                                       Map<Long, TabletRange> tabletRanges, ComputeResource computeResource,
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
            public void createShardsForSplit(Map<Long, Long> newToOldShardId,
                                             Map<Long, List<Long>> newShardIdToGroupIds,
                                             FilePathInfo pathInfo,
                                             FileCacheInfo cacheInfo,
                                             Map<String, String> properties,
                                             ComputeResource computeResource,
                                             boolean spreadNewShards) {
            }
        };

        try {
            splitJob.run();
            Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, splitJob.getJobState());
            Assertions.assertSame(expectedResource, actualResource.get());
            // The job must forward exactly what the predicate says for THIS partition at the publish's base
            // version (visibleVersion == commitVersion - 1). The shared test table may already be past
            // version 1 here. This only checks that the publish forwards what the predicate computes; the
            // predicate's own cases live in UtilsTest.
            Assertions.assertEquals(
                    Utils.preferSharedInitialMetadata(table, physicalPartition, physicalPartition.getVisibleVersion()),
                    actualPreferSharedInitialMetadata.get());
        } finally {
            splitJob.replayAbortedJob();
            physicalPartition.setNextVersion(physicalPartition.getVisibleVersion() + 1);
        }
    }

    /**
     * A partition still at version 1 -- the pre-split of an empty file_bundling partition ahead of its first
     * load. The reshard publish must carry the hint a normal load of this partition computes. For a
     * range-distribution table that is false; a partition created with the shared object before such tables
     * stopped using it still resolves through the compute node's unhinted fallback.
     * Needs a table of its own: the shared test table has been published past version 1 by the other tests.
     */
    @Test
    public void testRunRunningHintsSharedInitialMetadataAtVersionOne() throws Exception {
        starRocksAssert.withTable("create table fresh_bundled_split (key1 int, key2 varchar(10))\n"
                + "order by(key1)\n"
                + "properties('replication_num' = '1', 'file_bundling' = 'true');");
        OlapTable freshTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "fresh_bundled_split");
        PhysicalPartition physicalPartition = freshTable.getAllPhysicalPartitions().iterator().next();
        Assertions.assertEquals(PhysicalPartition.PARTITION_INIT_VERSION, physicalPartition.getVisibleVersion());
        Assertions.assertEquals(Boolean.TRUE, freshTable.isFileBundling());

        long tabletId = physicalPartition.getLatestBaseIndex().getTablets().get(0).getId();
        SplitTabletClause clause = new SplitTabletClause(null, new TabletList(List.of(tabletId)),
                Map.of(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE, "-2"));
        clause.setTabletReshardTargetSize(-2);
        SplitTabletJob splitJob = (SplitTabletJob) new SplitTabletJobFactory(db, freshTable, clause)
                .createTabletReshardJob();
        splitJob.init();

        AtomicReference<Long> actualBaseVersion = new AtomicReference<>();
        AtomicReference<Boolean> actualPreferSharedInitialMetadata = new AtomicReference<>();
        new MockUp<Utils>() {
            @Mock
            public void publishVersion(List<Tablet> tablets, TxnInfoPB txnInfo,
                                       long baseVersion, long newVersion, Map<Long, Double> compactionScores,
                                       Map<Long, TabletRange> tabletRanges, ComputeResource computeResource,
                                       Map<Long, com.starrocks.proto.TabletStatPB> tabletStats,
                                       boolean useAggregatePublish,
                                       List<VectorIndexBuildInfoPB> vectorIndexBuildInfos,
                                       boolean preferSharedInitialMetadata) {
                actualBaseVersion.set(baseVersion);
                actualPreferSharedInitialMetadata.set(preferSharedInitialMetadata);
            }
        };

        // Isolate the publish assertion from StarOS shard creation (which would otherwise run against the
        // mocked synthetic warehouse and fail).
        new MockUp<StarOSAgent>() {
            @Mock
            public void createShardsForSplit(Map<Long, Long> newToOldShardId,
                                             Map<Long, List<Long>> newShardIdToGroupIds,
                                             FilePathInfo pathInfo,
                                             FileCacheInfo cacheInfo,
                                             Map<String, String> properties,
                                             ComputeResource computeResource,
                                             boolean spreadNewShards) {
            }
        };

        try {
            splitJob.run();
            Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, splitJob.getJobState());
            Assertions.assertEquals(PhysicalPartition.PARTITION_INIT_VERSION, actualBaseVersion.get());
            Assertions.assertEquals(Utils.preferSharedInitialMetadata(freshTable, physicalPartition,
                            PhysicalPartition.PARTITION_INIT_VERSION),
                    actualPreferSharedInitialMetadata.get(),
                    "the reshard publish must carry the hint a normal load of this partition would");
        } finally {
            splitJob.replayAbortedJob();
            physicalPartition.setNextVersion(physicalPartition.getVisibleVersion() + 1);
        }
    }

    // The job's warehouse defaults to "unset" (null -> background) and is settable by the pre-split
    // caller (base-class TabletReshardJob#setWarehouseId, also used by the merge job). The
    // empty-source -> spread / non-empty -> PACK behavior is covered by the end-to-end
    // external-boundaries flow and StarOSAgentTest#testCreateShardsForSplitSpreadDropsWithShardPin.
    @Test
    public void testWarehouseIdDefaultsUnsetAndIsSettable() throws Exception {
        SplitTabletJob job = (SplitTabletJob) createTabletReshardJob();
        Assertions.assertNull(job.getWarehouseId(),
                "warehouse defaults to unset (null -> background warehouse)");
        job.setWarehouseId(12345L);
        Assertions.assertEquals(Long.valueOf(12345L), job.getWarehouseId(),
                "caller applies the load's warehouse id");
    }

    // -------------------------------------------------------------------------
    // external boundaries end-to-end driver.
    //
    // Drives SplitTabletJobFactory.forExternalBoundaries(...) through PENDING
    // -> RUNNING -> FINISHED with a mocked BE that echoes the FE-supplied
    // ranges back verbatim (the BE contract: "external boundaries honored
    // verbatim"). Asserts the SplittingTablet carries newTabletRanges all the
    // way through toProto(), and that the resulting new tablets land with the
    // FE-supplied ranges.
    // -------------------------------------------------------------------------
    @Test
    public void testRunExternalBoundariesTabletReshardJob() throws Exception {
        installLakeServiceMock(this::addEchoedRanges);

        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex materializedIndex = physicalPartition.getLatestBaseIndex();
        Tablet oldTablet = materializedIndex.getTablets().get(0);
        long oldTabletId = oldTablet.getId();
        long oldVersion = physicalPartition.getVisibleVersion();
        int oldTabletCount = materializedIndex.getTablets().size();

        // Tests in this class share a single static table, and earlier @Test
        // methods can leave the latest index's tablets with bounded ranges.
        // Reset the chosen old tablet to Range.all() so the K=3 external boundaries ranges
        // below — built for a Range.all() parent — are deterministically
        // valid regardless of test order.
        oldTablet.setRange(new TabletRange());

        // K=3 external boundaries ranges that satisfy the BE-side structural validator on a
        // Range.all() parent: first.lower absent, last.upper absent, interior
        // boundaries set with closed-lower / open-upper, adjacent ranges meet
        // exactly. This mirrors the contract enforced in
        // TabletRangeHelper::validate_new_tablet_ranges (BE).
        List<TabletRange> newTabletRanges = List.of(
                tabletRangeUpperOnly(100),
                tabletRange(100, 200),
                tabletRangeLowerOnly(200));

        TabletReshardJob tabletReshardJob = SplitTabletJobFactory.forExternalBoundaries(
                db, table, Map.of(oldTabletId, newTabletRanges));
        Assertions.assertNotNull(tabletReshardJob);

        // The SplittingTablet inside the job must carry the FE-supplied
        // ranges, and toProto() must serialize them into the wire shape that
        // BE's split_tablet dispatches on.
        SplittingTablet splittingTablet = findSplittingTablet(tabletReshardJob, oldTabletId);
        Assertions.assertEquals(newTabletRanges.size(), splittingTablet.getNewTabletIds().size());
        Assertions.assertEquals(newTabletRanges.size(), splittingTablet.getNewTabletRanges().size());

        ReshardingTabletInfoPB pb = splittingTablet.toProto();
        Assertions.assertNotNull(pb.splittingTabletInfo.newTabletRanges,
                "newTabletRanges must be present on the wire so BE dispatches to external boundaries");
        Assertions.assertEquals(newTabletRanges.size(), pb.splittingTabletInfo.newTabletRanges.size());

        Assertions.assertEquals(TabletReshardJob.JobState.PENDING, tabletReshardJob.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());

        // Admission reserves the table.
        tabletReshardJob.init();
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, table.getState());

        tabletReshardJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, tabletReshardJob.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, table.getState());

        tabletReshardJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, tabletReshardJob.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
        Assertions.assertEquals(oldVersion + 1, physicalPartition.getVisibleVersion());

        // Net effect: the index gained K-1 tablets; the chosen old tablet is
        // gone; the K new tablets carry the FE-supplied ranges (echoed by the
        // mocked BE).
        MaterializedIndex newMaterializedIndex = physicalPartition.getLatestBaseIndex();
        Assertions.assertEquals(oldTabletCount + (newTabletRanges.size() - 1),
                newMaterializedIndex.getTablets().size());
        // The old tablet is retained (parked in the recycle bin with the superseded index), not deleted
        // immediately, so an in-flight split-parent read can finish (issue #75993).
        Assertions.assertNotNull(GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getTabletMeta(oldTabletId));

        // TabletRangePB (generated jprotobuf class) has no equals override;
        // compare the underlying Range<Tuple> which does. The values must
        // match the FE-supplied external boundaries ranges position-for-position.
        List<Long> ids = splittingTablet.getNewTabletIds();
        for (int idx = 0; idx < ids.size(); idx++) {
            Tablet newTablet = newMaterializedIndex.getTablet(ids.get(idx));
            Assertions.assertNotNull(newTablet);
            Assertions.assertNotNull(newTablet.getRange());
            Assertions.assertEquals(newTabletRanges.get(idx).getRange(), newTablet.getRange().getRange(),
                    "new tablet range must match the FE-supplied external boundaries range exactly (idx=" + idx + ")");
        }
    }

    // forExternalBoundaries rejects non-external boundaries-shaped input.
    @Test
    public void testForExternalBoundariesRejectsTooFewRanges() {
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        long oldTabletId = physicalPartition.getLatestBaseIndex().getTablets().get(0).getId();
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> SplitTabletJobFactory.forExternalBoundaries(db, table,
                        Map.of(oldTabletId, List.of(tabletRange(0, 100)))));
    }

    @Test
    public void testForExternalBoundariesRejectsUnknownTablet() {
        Assertions.assertThrows(StarRocksException.class,
                () -> SplitTabletJobFactory.forExternalBoundaries(db, table,
                        Map.of(/*oldTabletId=*/Long.MAX_VALUE, List.of(tabletRange(0, 100), tabletRange(100, 200)))));
    }

    // external boundaries must respect the tablet_reshard_max_split_count cap that the
    // data-driven path enforces via TabletReshardUtils.calcSplitCount.
    @Test
    public void testForExternalBoundariesRejectsTooManyRanges() {
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        long oldTabletId = physicalPartition.getLatestBaseIndex().getTablets().get(0).getId();

        int oversize = Config.tablet_reshard_max_split_count + 1;
        List<TabletRange> tooMany = new ArrayList<>(oversize);
        for (int i = 0; i < oversize; i++) {
            tooMany.add(tabletRange(i * 100, (i + 1) * 100));
        }
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> SplitTabletJobFactory.forExternalBoundaries(db, table, Map.of(oldTabletId, tooMany)));
    }

    // Installs a MockUp on MockLakeService that intercepts both publishVersion and
    // aggregatePublishVersion, populating the response's tabletRanges by applying
    // {@code rangeBuilder} to every ReshardingTabletInfoPB in the request(s). The
    // status is always OK; null reshardingTabletInfos are short-circuited.
    private void installLakeServiceMock(BiConsumer<ReshardingTabletInfoPB, Map<Long, TabletRangePB>> rangeBuilder) {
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
                for (ReshardingTabletInfoPB info : request.reshardingTabletInfos) {
                    rangeBuilder.accept(info, response.tabletRanges);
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
                    for (ReshardingTabletInfoPB info : publishRequest.reshardingTabletInfos) {
                        rangeBuilder.accept(info, response.tabletRanges);
                    }
                }
                return CompletableFuture.completedFuture(response);
            }
        };
    }

    // Mock helper: data-driven BE response. Splitting tablets get evenly-distributed
    // sub-ranges of the old tablet; identical tablets retain the old tablet's range.
    private void addDataDrivenRanges(ReshardingTabletInfoPB info, Map<Long, TabletRangePB> out) {
        if (info.splittingTabletInfo != null) {
            Long oldTabletId = info.splittingTabletInfo.oldTabletId;
            List<Long> newTabletIds = info.splittingTabletInfo.newTabletIds;
            out.putAll(createSplitTabletRanges(oldTabletId, newTabletIds));
        }
        if (info.identicalTabletInfo != null) {
            Long oldTabletId = info.identicalTabletInfo.oldTabletId;
            Long newTabletId = info.identicalTabletInfo.newTabletId;
            out.put(newTabletId, createTabletRangePBFromOldTablet(oldTabletId));
        }
    }

    // Mock helper: BE-side fallback to identical tablet. Only the first new tablet
    // is published, with the old tablet's range (no actual split happened).
    private void addFallbackToIdenticalRanges(ReshardingTabletInfoPB info, Map<Long, TabletRangePB> out) {
        if (info.splittingTabletInfo == null) {
            return;
        }
        Long oldTabletId = info.splittingTabletInfo.oldTabletId;
        Long firstTabletId = info.splittingTabletInfo.newTabletIds.get(0);
        out.put(firstTabletId, createTabletRangePBFromOldTablet(oldTabletId));
    }

    // Mock helper: BE echo of the FE-supplied external boundaries ranges, plus identical-tablet
    // siblings retaining their original ranges. This matches the BE's success
    // contract — newTabletRanges honored verbatim into K new tablets.
    private void addEchoedRanges(ReshardingTabletInfoPB info, Map<Long, TabletRangePB> out) {
        if (info.splittingTabletInfo != null) {
            List<Long> newTabletIds = info.splittingTabletInfo.newTabletIds;
            List<TabletRangePB> ranges = info.splittingTabletInfo.newTabletRanges;
            if (ranges != null && ranges.size() == newTabletIds.size()) {
                for (int i = 0; i < newTabletIds.size(); i++) {
                    out.put(newTabletIds.get(i), ranges.get(i));
                }
            } else {
                // Data-driven path fallback (no external boundaries ranges on the wire).
                out.putAll(createSplitTabletRanges(info.splittingTabletInfo.oldTabletId, newTabletIds));
            }
        }
        if (info.identicalTabletInfo != null) {
            Long oldId = info.identicalTabletInfo.oldTabletId;
            Long newId = info.identicalTabletInfo.newTabletId;
            out.put(newId, createTabletRangePBFromOldTablet(oldId));
        }
    }

    private static SplittingTablet findSplittingTablet(TabletReshardJob job, long oldTabletId) {
        SplitTabletJob splitJob = (SplitTabletJob) job;
        for (ReshardingPhysicalPartition rpp : splitJob.getReshardingPhysicalPartitions().values()) {
            for (ReshardingMaterializedIndex rmi : rpp.getReshardingIndexes().values()) {
                for (ReshardingTablet rt : rmi.getReshardingTablets()) {
                    SplittingTablet st = rt.getSplittingTablet();
                    if (st != null && st.getOldTabletId() == oldTabletId) {
                        return st;
                    }
                }
            }
        }
        throw new AssertionError("SplittingTablet for old tablet " + oldTabletId + " not found");
    }

    private static TabletRange tabletRange(int lowerValue, int upperValue) {
        return new TabletRange(Range.of(createTuple(lowerValue), createTuple(upperValue), true, false));
    }

    // First range of a external boundaries list that splits a Range.all() parent: (-inf, upperValue).
    private static TabletRange tabletRangeUpperOnly(int upperValue) {
        return new TabletRange(Range.lt(createTuple(upperValue)));
    }

    // Last range of a external boundaries list that splits a Range.all() parent: [lowerValue, +inf).
    private static TabletRange tabletRangeLowerOnly(int lowerValue) {
        return new TabletRange(Range.ge(createTuple(lowerValue)));
    }

    private static Tuple createTuple(int value) {
        return new Tuple(Arrays.asList(Variant.of(IntegerType.INT, String.valueOf(value))));
    }

    /**
     * Creates a TabletRangePB with proper bounds for contiguous ranges.
     * The ranges will be: [lowerValue, upperValue)
     */
    private static TabletRangePB createTabletRangePB(int lowerValue, int upperValue) {
        Range<Tuple> range = Range.of(createTuple(lowerValue), createTuple(upperValue), true, false);
        return new TabletRange(range).toProto();
    }

    /**
     * Creates a TabletRangePB from an existing tablet's range by looking up the
     * tablet in the table.
     * This is used when fallback to identical tablet - the new tablet should have
     * the same range as the old tablet.
     */
    private TabletRangePB createTabletRangePBFromOldTablet(long oldTabletId) {
        // Find the tablet with the given ID from the tables of the database
        List<PhysicalPartition> partitions = db.getTables().stream().filter(OlapTable.class::isInstance)
                .flatMap(t -> ((OlapTable) t).getAllPhysicalPartitions().stream()).collect(Collectors.toList());
        for (PhysicalPartition partition : partitions) {
            for (MaterializedIndex index : partition
                    .getLatestMaterializedIndices(MaterializedIndex.IndexExtState.ALL)) {
                for (Tablet tablet : index.getTablets()) {
                    if (tablet.getId() == oldTabletId) {
                        TabletRange tabletRange = tablet.getRange();
                        return tabletRange == null ? new TabletRange().toProto() : tabletRange.toProto();
                    }
                }
            }
        }
        // Tablet not found, return unbounded range as fallback
        return new TabletRange().toProto();
    }

    /**
     * Creates contiguous TabletRangePB objects for a list of tablet IDs.
     * Returns a map from tabletId to TabletRangePB with proper contiguous ranges.
     */
    private static Map<Long, TabletRangePB> createContiguousTabletRanges(List<Long> tabletIds) {
        Map<Long, TabletRangePB> result = new HashMap<>();
        int baseValue = 0;
        int step = 100;
        for (int i = 0; i < tabletIds.size(); i++) {
            int lowerValue = baseValue + i * step;
            int upperValue = baseValue + (i + 1) * step;
            result.put(tabletIds.get(i), createTabletRangePB(lowerValue, upperValue));
        }
        return result;
    }

    /**
     * Creates split tablet ranges the way the compute node does: contiguous children that exactly cover
     * the old tablet's range, the first keeping its lower bound and the last its upper bound.
     */
    private Map<Long, TabletRangePB> createSplitTabletRanges(long oldTabletId, List<Long> newTabletIds) {
        Map<Long, TabletRangePB> result = new HashMap<>();
        TabletRangePB oldRange = createTabletRangePBFromOldTablet(oldTabletId);
        int count = newTabletIds.size();
        int step = 100;
        boolean hasLower = oldRange.lowerBound != null && oldRange.lowerBound.values != null
                && !oldRange.lowerBound.values.isEmpty();
        boolean hasUpper = oldRange.upperBound != null && oldRange.upperBound.values != null
                && !oldRange.upperBound.values.isEmpty();
        int upperIfBounded = hasUpper
                ? Integer.parseInt(new String(oldRange.upperBound.values.get(0).value, StandardCharsets.UTF_8)) : 0;
        int lowerValue = hasLower
                ? Integer.parseInt(new String(oldRange.lowerBound.values.get(0).value, StandardCharsets.UTF_8))
                : (hasUpper ? upperIfBounded - step * count : 0);
        int upperValue = hasUpper ? upperIfBounded : lowerValue + step * count;
        int width = Math.max(1, (upperValue - lowerValue) / count);
        for (int i = 0; i < count; i++) {
            TabletRangePB child = createTabletRangePB(lowerValue + i * width, lowerValue + (i + 1) * width);
            if (i == 0) {
                child.lowerBound = oldRange.lowerBound;
                child.lowerBoundIncluded = oldRange.lowerBoundIncluded;
            }
            if (i == count - 1) {
                child.upperBound = oldRange.upperBound;
                child.upperBoundIncluded = oldRange.upperBoundIncluded;
            }
            result.put(newTabletIds.get(i), child);
        }
        return result;
    }

    @Test
    public void testRunCleaningCancelsPreviousCompactions() throws Exception {
        SplitTabletJob splitJob = (SplitTabletJob) createTabletReshardJob();
        splitJob.setJobState(TabletReshardJob.JobState.CLEANING);
        splitJob.endTransactionId = 5000L;

        Set<Long> ignoredCompactionTxnIds = Set.of(7L, 8L);
        splitJob.addCleanupExcludedTransactionId(42L);
        AtomicReference<Set<Long>> includePartitionIdsArg = new AtomicReference<>();
        AtomicReference<Set<Long>> abortPartitionIdsArg = new AtomicReference<>();
        AtomicReference<Set<Long>> excludeTxnIdsArg = new AtomicReference<>();
        new MockUp<CompactionMgr>() {
            @Mock
            public Set<Long> cancelPreviousCompactions(long endTransactionId, long dbId, long tableId,
                    Set<Long> includePartitionIds, Set<Long> abortPartitionIds) {
                includePartitionIdsArg.set(includePartitionIds);
                abortPartitionIdsArg.set(abortPartitionIds);
                return ignoredCompactionTxnIds;
            }
        };
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public boolean isPreviousTransactionsFinishedForReshard(
                    long endTransactionId, long dbId, List<Long> tableIds,
                    Set<Long> excludeTransactionIds) {
                excludeTxnIdsArg.set(excludeTransactionIds);
                return false;
            }
        };

        // The cleaning phase cancels the previous compactions on the resharded partitions and forwards
        // the returned ignored txn ids to the wait; while the wait is unsatisfied the job stays CLEANING.
        splitJob.runCleaningJob();
        Assertions.assertEquals(splitJob.getReshardingPhysicalPartitions().keySet(), includePartitionIdsArg.get());
        // Every tablet of this job is really split, so every resharded partition's compactions may be aborted.
        Assertions.assertEquals(includePartitionIdsArg.get(), abortPartitionIdsArg.get());
        Assertions.assertEquals(Set.of(7L, 8L, 42L), excludeTxnIdsArg.get());
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, splitJob.getJobState());

        // Once the pre-split caller stops waiting, its transaction may start writing at any moment,
        // so the next cleaning cycle must wait for it again.
        splitJob.clearCleanupExcludedTransactionIds();
        splitJob.runCleaningJob();
        Assertions.assertEquals(ignoredCompactionTxnIds, excludeTxnIdsArg.get());
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, splitJob.getJobState());
    }

    // A split the compute node refused fell back to an identical tablet. The partition's in-flight compaction stays
    // valid on the identical tablet, so cleaning waits for it instead of aborting it: a retried split would
    // otherwise keep aborting the compaction that could make the tablet splittable.
    @Test
    public void testRunCleaningKeepsCompactionsOfPartitionsWithoutRealSplit() throws Exception {
        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        SplitTabletJob splitJob = (SplitTabletJob) createTabletReshardJob(table, physicalPartition);
        splitJob.setJobState(TabletReshardJob.JobState.CLEANING);
        splitJob.endTransactionId = 5000L;
        fallBackToIdenticalTablet(splitJob, physicalPartition.getLatestBaseIndex().getTablets().get(0).getId());

        AtomicReference<Set<Long>> includePartitionIdsArg = new AtomicReference<>();
        AtomicReference<Set<Long>> abortPartitionIdsArg = new AtomicReference<>();
        captureCompactionCancellation(includePartitionIdsArg, abortPartitionIdsArg);

        splitJob.runCleaningJob();
        Assertions.assertEquals(Set.of(physicalPartition.getId()), includePartitionIdsArg.get());
        Assertions.assertEquals(Set.of(), abortPartitionIdsArg.get());
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, splitJob.getJobState());
    }

    // One job over two partitions: the split in p1 fell back to an identical tablet, the one in p2 really split.
    // Only p2's compactions may be aborted; p1's are waited on.
    @Test
    public void testRunCleaningAbortsCompactionsOnlyOfPartitionsWithRealSplit() throws Exception {
        starRocksAssert.withTable("create table split_partial_fallback (p int, k int, v int) partition by range(p) "
                + "(partition p1 values [('0'), ('10')), partition p2 values [('10'), ('20'))) "
                + "order by(k) properties('replication_num' = '1')");
        OlapTable target = (OlapTable) db.getTable("split_partial_fallback");
        long fallbackPartitionId = target.getPartition("p1").getDefaultPhysicalPartition().getId();
        long splitPartitionId = target.getPartition("p2").getDefaultPhysicalPartition().getId();
        List<Long> tabletIds = new ArrayList<>();
        for (long physicalPartitionId : List.of(fallbackPartitionId, splitPartitionId)) {
            tabletIds.add(target.getPhysicalPartition(physicalPartitionId).getLatestBaseIndex().getTablets().get(0).getId());
        }
        SplitTabletClause clause = new SplitTabletClause(null, new TabletList(tabletIds),
                Map.of(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE, "-2"));
        clause.setTabletReshardTargetSize(-2);
        SplitTabletJob splitJob = (SplitTabletJob) new SplitTabletJobFactory(db, target, clause).createTabletReshardJob();
        Assertions.assertEquals(Set.of(fallbackPartitionId, splitPartitionId),
                splitJob.getReshardingPhysicalPartitions().keySet());
        splitJob.setJobState(TabletReshardJob.JobState.CLEANING);
        splitJob.endTransactionId = 5000L;
        fallBackToIdenticalTablet(splitJob, tabletIds.get(0));

        AtomicReference<Set<Long>> includePartitionIdsArg = new AtomicReference<>();
        AtomicReference<Set<Long>> abortPartitionIdsArg = new AtomicReference<>();
        captureCompactionCancellation(includePartitionIdsArg, abortPartitionIdsArg);

        splitJob.runCleaningJob();
        Assertions.assertEquals(Set.of(fallbackPartitionId, splitPartitionId), includePartitionIdsArg.get());
        Assertions.assertEquals(Set.of(splitPartitionId), abortPartitionIdsArg.get());
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, splitJob.getJobState());
    }

    // A split of one tablet of two leaves the other one in place, so the compaction running on the partition is still
    // worth something there. It is kept only above the ingestion slowdown threshold; below it the split goes first.
    @Test
    public void testRunCleaningKeepsCompactionOfBackloggedPartitionWithAnUnsplitTablet() throws Exception {
        // Created before the mocks below, which would keep their first split from finishing.
        for (OlapTable target : List.of(createTwoTabletTable("split_keep_compaction", false),
                createTwoTabletTable("split_keep_compaction_pk_sort", true))) {
            PhysicalPartition partition = target.getAllPhysicalPartitions().iterator().next();
            SplitTabletJob splitJob = (SplitTabletJob) createTabletReshardJob(target, partition);
            splitJob.setJobState(TabletReshardJob.JobState.CLEANING);
            splitJob.endTransactionId = 5000L;

            AtomicReference<Set<Long>> abortPartitionIdsArg = new AtomicReference<>();
            captureCompactionCancellation(new AtomicReference<>(), abortPartitionIdsArg);

            splitJob.runCleaningJob();
            Assertions.assertEquals(Set.of(partition.getId()), abortPartitionIdsArg.get(), "no score yet");

            setMaxCompactionScore(target, partition, Config.lake_ingest_slowdown_threshold);
            splitJob.runCleaningJob();
            Assertions.assertEquals(Set.of(partition.getId()), abortPartitionIdsArg.get(), "at the threshold");

            setMaxCompactionScore(target, partition, Config.lake_ingest_slowdown_threshold + 1);
            splitJob.runCleaningJob();
            Assertions.assertEquals(Set.of(), abortPartitionIdsArg.get(), "above the threshold");
        }
    }

    // When every tablet is split, every part of the compaction is dropped by the cross-publish, so there is nothing to
    // keep however high the score is.
    @Test
    public void testRunCleaningAbortsCompactionWhenEveryTabletIsSplit() throws Exception {
        starRocksAssert.withTable("create table split_every_tablet (k int, v int) order by(k) "
                + "properties('replication_num' = '1')");
        OlapTable target = (OlapTable) db.getTable("split_every_tablet");
        PhysicalPartition partition = target.getAllPhysicalPartitions().iterator().next();
        SplitTabletJob splitJob = (SplitTabletJob) createTabletReshardJob(target, partition);
        splitJob.setJobState(TabletReshardJob.JobState.CLEANING);
        splitJob.endTransactionId = 5000L;
        setMaxCompactionScore(target, partition, 1000);

        AtomicReference<Set<Long>> abortPartitionIdsArg = new AtomicReference<>();
        captureCompactionCancellation(new AtomicReference<>(), abortPartitionIdsArg);

        splitJob.runCleaningJob();
        Assertions.assertEquals(Set.of(partition.getId()), abortPartitionIdsArg.get());
    }

    // The time a kept compaction may hold the split is counted from when nothing else does, and once it is used up the
    // compaction is aborted.
    @Test
    public void testRunCleaningAbortsKeptCompactionAfterTheWait() throws Exception {
        OlapTable target = createTwoTabletTable("split_keep_compaction_wait", false);
        PhysicalPartition partition = target.getAllPhysicalPartitions().iterator().next();
        SplitTabletJob splitJob = (SplitTabletJob) createTabletReshardJob(target, partition);
        splitJob.setJobState(TabletReshardJob.JobState.CLEANING);
        splitJob.endTransactionId = 5000L;
        setMaxCompactionScore(target, partition, 1000);

        long compactionTxnId = 4000L;
        AtomicReference<Set<Long>> abortPartitionIdsArg = new AtomicReference<>();
        AtomicBoolean loadRunning = new AtomicBoolean(true);
        new MockUp<CompactionMgr>() {
            @Mock
            public Set<Long> cancelPreviousCompactions(long endTransactionId, long dbId, long tableId,
                    Set<Long> includePartitionIds, Set<Long> abortPartitionIds) {
                abortPartitionIdsArg.set(Set.copyOf(abortPartitionIds));
                return Set.of();
            }

            @Mock
            public Long getRunningCompactionTxnId(PartitionIdentifier identifier) {
                return identifier.getPartitionId() == partition.getId() ? compactionTxnId : null;
            }
        };
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public boolean isPreviousTransactionsFinishedForReshard(long endTransactionId, long dbId,
                    List<Long> tableIds, Set<Long> excludeTransactionIds) {
                return !loadRunning.get() && excludeTransactionIds.contains(compactionTxnId);
            }
        };

        // An earlier load is still running, so the compaction is not what holds the split.
        splitJob.runCleaningJob();
        Assertions.assertEquals(0, splitJob.keptCompactionWaitStartMs);

        loadRunning.set(false);
        splitJob.runCleaningJob();
        Assertions.assertTrue(splitJob.keptCompactionWaitStartMs > 0);
        Assertions.assertEquals(Set.of(), abortPartitionIdsArg.get());

        splitJob.keptCompactionWaitStartMs -= SplitTabletJob.MAX_KEPT_COMPACTION_WAIT_MS;
        splitJob.runCleaningJob();
        Assertions.assertEquals(Set.of(partition.getId()), abortPartitionIdsArg.get());
        Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, splitJob.getJobState());
    }

    // A compaction that began on the layout before the split can still commit on it after the split has installed the
    // new one. It takes the next version, for which both old tablets are registered to be cross-published, and cleaning
    // goes on only once it is visible.
    @Test
    public void testCompactionCommitsAcrossSplitOfAnotherTablet() throws Exception {
        ConcurrentLoad.holdPublishDaemon();
        Map<Long, Integer> unshareTriggers = countUnshareTriggers();
        for (boolean separateSortKey : List.of(false, true)) {
            OlapTable target = createTwoTabletTable("split_across_compaction_" + separateSortKey, separateSortKey);
            PhysicalPartition partition = target.getAllPhysicalPartitions().iterator().next();
            MaterializedIndex oldIndex = partition.getLatestBaseIndex();
            unshareTriggers.clear();
            setMaxCompactionScore(target, partition, 1000);

            GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
            long compactionTxnId = txnMgr.beginTransaction(db.getId(), List.of(target.getId()),
                    "COMPACTION_across_split_" + separateSortKey,
                    new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "localfe"),
                    TransactionState.LoadJobSourceType.LAKE_COMPACTION, Config.lake_compaction_default_timeout_second);
            txnMgr.getTransactionState(db.getId(), compactionTxnId)
                    .addPartitionLoadedIndexes(target.getId(), partition.getId(), List.of(oldIndex.getId()));

            TabletReshardJob job = createTabletReshardJob(target, partition);
            job.init();
            job.run();
            job.run();
            Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, job.getJobState());
            Assertions.assertEquals(3, partition.getLatestBaseIndex().getTablets().size());
            Assertions.assertTrue(unshareTriggers.isEmpty());

            job.run();
            Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, job.getJobState());
            Assertions.assertTrue(unshareTriggers.isEmpty(), "waits for the running compaction");

            long backendId = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendIds().get(0);
            List<TabletCommitInfo> oldTablets = oldIndex.getTablets().stream()
                    .map(tablet -> new TabletCommitInfo(tablet.getId(), backendId)).collect(Collectors.toList());
            try (AutoCloseableLock ignored = new AutoCloseableLock(db.getId(), target.getId(), LockType.WRITE)) {
                txnMgr.commitTransaction(db.getId(), compactionTxnId, oldTablets, new ArrayList<>(), null);
            }
            TransactionState compaction = txnMgr.getTransactionState(db.getId(), compactionTxnId);
            Assertions.assertEquals(TransactionStatus.COMMITTED, compaction.getTransactionStatus());
            long version = ConcurrentLoad.versionIn(compaction, target, partition.getId());
            Assertions.assertEquals(partition.getVisibleVersion() + 1, version);
            TabletReshardJobMgr jobMgr = GlobalStateMgr.getCurrentState().getTabletReshardJobMgr();
            Assertions.assertNotNull(jobMgr.getReshardingTablet(oldIndex.getTablets().get(0).getId(), version)
                    .getSplittingTablet());
            Assertions.assertNotNull(jobMgr.getReshardingTablet(oldIndex.getTablets().get(1).getId(), version)
                    .getIdenticalTablet());

            job.run();
            Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, job.getJobState());
            Assertions.assertTrue(unshareTriggers.isEmpty(), "waits for the committed compaction");

            ConcurrentLoad.makeVisible(db, compaction);
            Assertions.assertEquals(version, partition.getVisibleVersion());
            job.run();
            if (separateSortKey) {
                Assertions.assertTrue(unshareTriggers.getOrDefault(partition.getId(), 0) >= 1);
                Assertions.assertTrue(partition.finishUnshare());
                job.run();
            }
            Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, job.getJobState());
        }
    }

    // A table with one partition of two tablets, made by a first split, so that createTabletReshardJob() splits one of
    // them and leaves the other in place.
    private OlapTable createTwoTabletTable(String tableName, boolean separateSortKey) throws Exception {
        starRocksAssert.withTable(separateSortKey
                ? "create table " + tableName + " (pk1 int not null, sort_col int not null, v int) primary key(pk1) "
                        + "order by(sort_col) properties('replication_num' = '1', 'file_bundling' = 'true')"
                : "create table " + tableName + " (k int, v int) order by(k) properties('replication_num' = '1')");
        OlapTable target = (OlapTable) db.getTable(tableName);
        Assertions.assertEquals(separateSortKey, TabletReshardUtils.splitRewritesEveryShard(target));
        PhysicalPartition partition = target.getAllPhysicalPartitions().iterator().next();
        installLakeServiceMock(this::addDataDrivenRanges);
        TabletReshardJob firstSplit = createTabletReshardJob(target, partition);
        firstSplit.init();
        firstSplit.run();
        firstSplit.run();
        if (separateSortKey) {
            Assertions.assertTrue(partition.finishUnshare());
            firstSplit.run();
        }
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, firstSplit.getJobState());
        Assertions.assertEquals(2, partition.getLatestBaseIndex().getTablets().size());
        return target;
    }

    private static void setMaxCompactionScore(OlapTable target, PhysicalPartition partition, double maxScore) {
        GlobalStateMgr.getCurrentState().getCompactionMgr().handleLoadingFinished(
                new PartitionIdentifier(db.getId(), target.getId(), partition.getId()), partition.getVisibleVersion(),
                System.currentTimeMillis(), new Quantiles(maxScore, maxScore, maxScore));
    }

    // Falls the split of |oldTabletId| back to an identical tablet the way runRunningJob does when the compute node
    // refuses it: the new index keeps only the first new tablet, and the split keeps only its id.
    private static void fallBackToIdenticalTablet(SplitTabletJob job, long oldTabletId) {
        for (ReshardingPhysicalPartition partition : job.getReshardingPhysicalPartitions().values()) {
            for (ReshardingMaterializedIndex index : partition.getReshardingIndexes().values()) {
                for (ReshardingTablet tablet : index.getReshardingTablets()) {
                    SplittingTablet splittingTablet = tablet.getSplittingTablet();
                    if (splittingTablet != null && splittingTablet.getOldTabletId() == oldTabletId) {
                        List<Long> newTabletIds = splittingTablet.getNewTabletIds();
                        for (long newTabletId : newTabletIds.subList(1, newTabletIds.size())) {
                            index.getMaterializedIndex().removeTablet(newTabletId);
                        }
                        splittingTablet.fallbackToIdenticalTablet();
                        return;
                    }
                }
            }
        }
        throw new AssertionError("SplittingTablet for old tablet " + oldTabletId + " not found");
    }

    // Captures the partitions cleaning passes to cancelPreviousCompactions, and keeps the previous-transactions wait
    // unsatisfied so the job stays CLEANING.
    private static void captureCompactionCancellation(AtomicReference<Set<Long>> includePartitionIdsArg,
            AtomicReference<Set<Long>> abortPartitionIdsArg) {
        new MockUp<CompactionMgr>() {
            @Mock
            public Set<Long> cancelPreviousCompactions(long endTransactionId, long dbId, long tableId,
                    Set<Long> includePartitionIds, Set<Long> abortPartitionIds) {
                includePartitionIdsArg.set(Set.copyOf(includePartitionIds));
                abortPartitionIdsArg.set(Set.copyOf(abortPartitionIds));
                return Set.of();
            }
        };
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public boolean isPreviousTransactionsFinishedForReshard(long endTransactionId, long dbId,
                    List<Long> tableIds, Set<Long> excludeTransactionIds) {
                return false;
            }
        };
    }

    @Test
    public void testCleaningClearsPlacementPreferenceBeforeFinishing() throws Exception {
        SplitTabletJob splitJob = (SplitTabletJob) createTabletReshardJob();
        splitJob.init();   // reserves the table: NORMAL -> TABLET_RESHARD
        try {
            splitJob.setJobState(TabletReshardJob.JobState.CLEANING);
            splitJob.endTransactionId = 5000L;

            new MockUp<CompactionMgr>() {
                @Mock
                public Set<Long> cancelPreviousCompactions(long endTransactionId, long dbId, long tableId,
                        Set<Long> includePartitionIds, Set<Long> abortPartitionIds) {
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
                    // Capture only; assert outside the mock so a binding failure cannot hide a
                    // failed assertion.
                    calls.incrementAndGet();
                    cleared.set(new ArrayList<>(preferenceMembers));
                    stateAtCall.set(splitJob.getJobState());
                }
            };

            List<List<Long>> expected = new ArrayList<>();
            for (ReshardingPhysicalPartition partition : splitJob.getReshardingPhysicalPartitions().values()) {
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

            splitJob.runCleaningJob();

            Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, splitJob.getJobState());
            Assertions.assertEquals(1, calls.get(), "the finish path must clear the pin exactly once");
            Assertions.assertEquals(expected, cleared.get());
            Assertions.assertEquals(TabletReshardJob.JobState.CLEANING, stateAtCall.get(),
                    "the pin must be cleared before the job is marked FINISHED");
        } finally {
            if (table.getState() == OlapTable.OlapTableState.TABLET_RESHARD) {
                splitJob.replayAbortedJob();   // restores NORMAL on the shared table fixture
            }
        }
    }

    @Test
    public void testCleaningStillFinishesWhenClearingPlacementPreferenceFails() throws Exception {
        SplitTabletJob splitJob = (SplitTabletJob) createTabletReshardJob();
        splitJob.init();
        try {
            splitJob.setJobState(TabletReshardJob.JobState.CLEANING);
            splitJob.endTransactionId = 5000L;

            new MockUp<CompactionMgr>() {
                @Mock
                public Set<Long> cancelPreviousCompactions(long endTransactionId, long dbId, long tableId,
                        Set<Long> includePartitionIds, Set<Long> abortPartitionIds) {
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
            AtomicInteger calls = new AtomicInteger();
            new MockUp<StarOSAgent>() {
                @Mock
                public void clearPlacementPreference(List<List<Long>> preferenceMembers) throws DdlException {
                    calls.incrementAndGet();
                    throw new DdlException("simulated StarOS failure");
                }
            };

            // Best-effort: clearing the pin is an optimization, so a StarOS failure must not keep
            // the job from finishing.
            splitJob.runCleaningJob();

            Assertions.assertEquals(1, calls.get(), "the failing mock must actually have been invoked");
            Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, splitJob.getJobState());
        } finally {
            if (table.getState() == OlapTable.OlapTableState.TABLET_RESHARD) {
                splitJob.replayAbortedJob();
            }
        }
    }

    private TabletReshardJob createTabletReshardJob() throws Exception {
        return createTabletReshardJob(table, table.getAllPhysicalPartitions().iterator().next());
    }

    private TabletReshardJob createTabletReshardJob(OlapTable targetTable, PhysicalPartition physicalPartition)
            throws Exception {
        MaterializedIndex materializedIndex = physicalPartition.getLatestBaseIndex();

        long tabletId = materializedIndex.getTablets().get(0).getId();
        TabletList tabletList = new TabletList(List.of(tabletId));

        Map<String, String> properties = Map.of(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE, "-2");
        SplitTabletClause clause = new SplitTabletClause(null, tabletList, properties);
        clause.setTabletReshardTargetSize(-2);

        TabletReshardJobFactory factory = new SplitTabletJobFactory(db, targetTable, clause);
        TabletReshardJob tabletReshardJob = factory.createTabletReshardJob();

        Assertions.assertTrue(tabletReshardJob.getParallelTablets() > 0);
        Assertions.assertNotNull(tabletReshardJob.toString());
        Assertions.assertNotNull(tabletReshardJob.getInfo());

        return tabletReshardJob;
    }

    /**
     * createShardsOnStarOS wraps any StarRocksException from the StarOS RPC as a
     * TabletReshardException so the run() catch-and-abort wrapper can fire cleanly.
     */
    @Test
    public void testCreateShardsOnStarOSWrapsStarRocksException() throws Exception {
        SplitTabletJob job = (SplitTabletJob) createTabletReshardJob();

        new MockUp<StarOSAgent>() {
            @Mock
            public void createShardsForSplit(Map<Long, Long> newToOldShardId,
                                             Map<Long, List<Long>> newShardIdToGroupIds,
                                             FilePathInfo pathInfo,
                                             FileCacheInfo cacheInfo,
                                             Map<String, String> properties,
                                             ComputeResource computeResource,
                                             boolean spreadNewShards) throws DdlException {
                throw new DdlException("simulated StarOS failure");
            }
        };

        TabletReshardException thrown = Assertions.assertThrows(TabletReshardException.class,
                job::createShardsOnStarOS);
        Assertions.assertTrue(thrown.getMessage().contains("Failed to create new shards on StarOS"),
                "expected wrap message, got: " + thrown.getMessage());
        Assertions.assertTrue(thrown.getMessage().contains("simulated StarOS failure"),
                "expected original cause message, got: " + thrown.getMessage());
    }

    /**
     * init() reserves the table at admission. If the table is not NORMAL (e.g. it became busy with
     * another DDL between job creation and admission), init() fail-fasts with a StarRocksException
     * instead of letting the job be queued and then forced to abort at execution time.
     */
    @Test
    public void testInitRejectsWhenTableNotNormal() throws Exception {
        TabletReshardJob tabletReshardJob = createTabletReshardJob();
        Assertions.assertNotNull(tabletReshardJob);

        table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
        try {
            Assertions.assertThrows(StarRocksException.class, tabletReshardJob::init);
            // Reservation rejected, the table state is left untouched.
            Assertions.assertEquals(OlapTable.OlapTableState.SCHEMA_CHANGE, table.getState());
        } finally {
            table.setState(OlapTable.OlapTableState.NORMAL);
        }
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
        TabletReshardJob tabletReshardJob = createTabletReshardJob();

        PhysicalPartition physicalPartition = table.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex sourceIndex = physicalPartition.getLatestBaseIndex();
        MaterializedIndex supersedingIndex = new MaterializedIndex(
                GlobalStateMgr.getCurrentState().getNextId(), sourceIndex.getMetaId(),
                MaterializedIndex.IndexState.NORMAL, sourceIndex.getShardGroupId());
        supersedingIndex.addTablet(new LakeTablet(GlobalStateMgr.getCurrentState().getNextId()), null, false);
        physicalPartition.addMaterializedIndex(supersedingIndex, true);
        try {
            StarRocksException e = Assertions.assertThrows(StarRocksException.class, tabletReshardJob::init);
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
        SplitTabletJob job = new SplitTabletJob(GlobalStateMgr.getCurrentState().getNextId(),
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
        installLakeServiceMock(this::addDataDrivenRanges);

        TabletReshardJob tabletReshardJob = createTabletReshardJob();
        tabletReshardJob.init();
        tabletReshardJob.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, tabletReshardJob.getJobState());

        SplitTabletJob splitJob = (SplitTabletJob) tabletReshardJob;
        ReshardingPhysicalPartition droppedPartition = new ReshardingPhysicalPartition(
                GlobalStateMgr.getCurrentState().getNextId(), new HashMap<>());
        droppedPartition.setPublishFailureReason("link rpc channel failed");
        splitJob.getReshardingPhysicalPartitions().put(droppedPartition.getPhysicalPartitionId(), droppedPartition);
        Assertions.assertEquals("publish version failed (retrying): link rpc channel failed",
                splitJob.getInfo().getError_message());

        // The partition id is not in the table, so the publish loop skips it -- and the skip must not
        // leave the reason behind for the finished job to report.
        tabletReshardJob.run();
        Assertions.assertNull(droppedPartition.getPublishFailureReason());
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, tabletReshardJob.getJobState());
        Assertions.assertEquals("", splitJob.getInfo().getError_message());
    }

    // ---- checkSplitTabletRanges -------------------------------------------------------------------

    private static TabletRange allRange() {
        return new TabletRange();
    }

    private static void assertRejected(List<SplitTabletJob.ExpectedSplit> expected, Map<Long, TabletRange> ranges,
                                       String expectedFragment) {
        TabletReshardException e = Assertions.assertThrows(TabletReshardException.class,
                () -> SplitTabletJob.checkSplitTabletRanges(expected, ranges));
        Assertions.assertTrue(e.getMessage().contains(expectedFragment), e.getMessage());
    }

    @Test
    public void testCheckSplitTabletRangesAcceptsChildrenCoveringTheParent() {
        List<SplitTabletJob.ExpectedSplit> expected = List.of(
                new SplitTabletJob.ExpectedSplit(1L, List.of(11L, 12L, 13L), allRange()),
                new SplitTabletJob.ExpectedSplit(2L, List.of(21L, 22L), tabletRange(100, 300)));
        SplitTabletJob.checkSplitTabletRanges(expected, Map.of(
                11L, tabletRangeUpperOnly(100), 12L, tabletRange(100, 200), 13L, tabletRangeLowerOnly(200),
                21L, tabletRange(100, 150), 22L, tabletRange(150, 300)));
    }

    @Test
    public void testCheckSplitTabletRangesAcceptsIdenticalFallbackWithTheParentRange() {
        SplitTabletJob.checkSplitTabletRanges(
                List.of(new SplitTabletJob.ExpectedSplit(1L, List.of(11L, 12L), tabletRange(100, 200))),
                Map.of(11L, tabletRange(100, 200)));
    }

    @Test
    public void testCheckSplitTabletRangesComparesBoundValuesNotTypes() {
        Tuple largeInt100 = new Tuple(List.of(Variant.of(IntegerType.LARGEINT, "100")));
        Tuple largeInt200 = new Tuple(List.of(Variant.of(IntegerType.LARGEINT, "200")));
        // The bounds hold the same values in different types, so Tuple.equals tells them apart.
        Assertions.assertNotEquals(largeInt100, createTuple(100));
        TabletRange parent = new TabletRange(Range.gelt(largeInt100, largeInt200));
        // Identical fallback.
        SplitTabletJob.checkSplitTabletRanges(
                List.of(new SplitTabletJob.ExpectedSplit(1L, List.of(11L, 12L), parent)),
                Map.of(11L, tabletRange(100, 200)));
        // Normal split.
        SplitTabletJob.checkSplitTabletRanges(
                List.of(new SplitTabletJob.ExpectedSplit(1L, List.of(11L, 12L), parent)),
                Map.of(11L, tabletRange(100, 150), 12L, tabletRange(150, 200)));
    }

    @Test
    public void testCheckSplitTabletRangesRejectsIdenticalFallbackWithAnotherRange() {
        // The compute node's metadata of tablet 1 carries (-inf, 100) while FE has [100, 200).
        assertRejected(List.of(new SplitTabletJob.ExpectedSplit(1L, List.of(11L, 12L), tabletRange(100, 200))),
                Map.of(11L, tabletRangeUpperOnly(100)), "identical");
    }

    @Test
    public void testCheckSplitTabletRangesRejectsChildrenNotCoveringTheParent() {
        List<SplitTabletJob.ExpectedSplit> expected =
                List.of(new SplitTabletJob.ExpectedSplit(1L, List.of(11L, 12L), tabletRange(100, 300)));
        // gap between the children
        assertRejected(expected, Map.of(11L, tabletRange(100, 150), 12L, tabletRange(160, 300)), "cover");
        // overlapping children
        assertRejected(expected, Map.of(11L, tabletRange(100, 200), 12L, tabletRange(150, 300)), "cover");
        // first child starts below the parent
        assertRejected(expected, Map.of(11L, tabletRangeUpperOnly(150), 12L, tabletRange(150, 300)), "cover");
        // last child ends above the parent
        assertRejected(expected, Map.of(11L, tabletRange(100, 150), 12L, tabletRangeLowerOnly(150)), "cover");
    }

    @Test
    public void testCheckSplitTabletRangesRejectsReversedOrEmptyChildren() {
        // Ends and adjacent edges all match, but the middle child is reversed.
        assertRejected(List.of(new SplitTabletJob.ExpectedSplit(1L, List.of(11L, 12L, 13L), tabletRange(100, 300))),
                Map.of(11L, tabletRange(100, 250), 12L, tabletRange(250, 150), 13L, tabletRange(150, 300)), "cover");
        // A zero-width child.
        assertRejected(List.of(new SplitTabletJob.ExpectedSplit(1L, List.of(11L, 12L), tabletRange(100, 300))),
                Map.of(11L, tabletRange(100, 100), 12L, tabletRange(100, 300)), "cover");
    }

    @Test
    public void testCheckSplitTabletRangesAcceptsASingleKeyChild() {
        // [200, 200] holds one key, so it is not empty.
        SplitTabletJob.checkSplitTabletRanges(
                List.of(new SplitTabletJob.ExpectedSplit(1L, List.of(11L, 12L),
                        new TabletRange(Range.gele(createTuple(100), createTuple(200))))),
                Map.of(11L, tabletRange(100, 200),
                        12L, new TabletRange(Range.gele(createTuple(200), createTuple(200)))));
    }

    @Test
    public void testCheckSplitTabletRangesAcceptsNullPaddedBoundsDecodedFromTheComputeNode() {
        // Colocate boundaries are (k, NULL); the children come back through TabletRangePB.
        Tuple lower = new Tuple(List.of(Variant.of(IntegerType.INT, "100"), Variant.nullVariant(IntegerType.INT)));
        Tuple middle = new Tuple(List.of(Variant.of(IntegerType.INT, "150"), Variant.nullVariant(IntegerType.INT)));
        Tuple upper = new Tuple(List.of(Variant.of(IntegerType.INT, "200"), Variant.nullVariant(IntegerType.INT)));
        TabletRange first = TabletRange.fromProto(new TabletRange(Range.gelt(lower, middle)).toProto());
        TabletRange second = TabletRange.fromProto(new TabletRange(Range.gelt(middle, upper)).toProto());
        SplitTabletJob.checkSplitTabletRanges(
                List.of(new SplitTabletJob.ExpectedSplit(1L, List.of(11L, 12L),
                        new TabletRange(Range.gelt(lower, upper)))),
                Map.of(11L, first, 12L, second));
    }

    @Test
    public void testCheckSplitTabletRangesRejectsAMissingFirstChild() {
        List<SplitTabletJob.ExpectedSplit> expected =
                List.of(new SplitTabletJob.ExpectedSplit(1L, List.of(11L, 12L, 13L), tabletRange(100, 300)));
        assertRejected(expected, Map.of(12L, tabletRange(100, 300)), "returned");
        assertRejected(expected, Map.of(11L, tabletRange(100, 200), 12L, tabletRange(200, 300)), "returned");
    }

    // A boundary that is not valid UTF-8: 'p' x 10, then the two bytes of U+00E9 followed by a stray 0xFF.
    private static byte[] nonUtf8Boundary() {
        byte[] prefix = "pppppppppp".getBytes(StandardCharsets.UTF_8);
        byte[] bytes = Arrays.copyOf(prefix, prefix.length + 3);
        bytes[prefix.length] = (byte) 0xC3;
        bytes[prefix.length + 1] = (byte) 0xA9;
        bytes[prefix.length + 2] = (byte) 0xFF;
        return bytes;
    }

    private static Tuple varcharTuple(byte[] value) {
        return new Tuple(List.of(Variant.of(VarcharType.VARCHAR, value)));
    }

    @Test
    public void testSplitResultWithNonUtf8BoundaryIsInstalled() throws Exception {
        starRocksAssert.withTable("create table split_non_utf8_boundary (k varchar(100), v int)\n"
                + "order by(k)\n"
                + "properties('replication_num' = '1', 'file_bundling' = 'true');");
        OlapTable varcharTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "split_non_utf8_boundary");
        PhysicalPartition physicalPartition = varcharTable.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();
        Tablet oldTablet = oldIndex.getTablets().get(0);

        byte[] boundary = nonUtf8Boundary();
        // The compute node reports the children's shared boundary as raw bytes: (-inf, B) and [B, +inf).
        installLakeServiceMock((info, out) -> {
            if (info.splittingTabletInfo != null) {
                List<Long> newTabletIds = info.splittingTabletInfo.newTabletIds;
                Assertions.assertEquals(2, newTabletIds.size());
                out.put(newTabletIds.get(0), new TabletRange(Range.lt(varcharTuple(boundary))).toProto());
                out.put(newTabletIds.get(1), new TabletRange(Range.ge(varcharTuple(boundary))).toProto());
            }
        });

        SplitTabletClause clause = new SplitTabletClause(null, new TabletList(List.of(oldTablet.getId())),
                Map.of(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE, "-2"));
        clause.setTabletReshardTargetSize(-2);
        SplitTabletJob splitJob = (SplitTabletJob) new SplitTabletJobFactory(db, varcharTable, clause)
                .createTabletReshardJob();
        splitJob.init();
        for (int i = 0; i < 10 && !splitJob.isDone(); i++) {
            splitJob.run();
        }

        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, splitJob.getJobState());
        Assertions.assertEquals("", splitJob.getInfo().getError_message());
        MaterializedIndex newIndex = physicalPartition.getLatestBaseIndex();
        Assertions.assertNotSame(oldIndex, newIndex);
        Assertions.assertEquals(2, newIndex.getTablets().size());
        TabletRange first = newIndex.getTablets().get(0).getRange();
        TabletRange second = newIndex.getTablets().get(1).getRange();
        Assertions.assertArrayEquals(boundary,
                first.getRange().getUpperBound().getValues().get(0).getBytesValue());
        Assertions.assertArrayEquals(boundary,
                second.getRange().getLowerBound().getValues().get(0).getBytesValue());
    }

    // Two cuts that differ only in a byte that is not valid UTF-8 decode to the same text under lossy decoding,
    // which made the middle child look empty and the split result be rejected.
    @Test
    public void testCheckSplitTabletRangesAcceptsCutsThatAreNotValidUtf8() throws Exception {
        byte[] cut1 = {'a', (byte) 0xC3};
        byte[] cut2 = {'a', (byte) 0xFF};
        Assertions.assertEquals(new String(cut1, StandardCharsets.UTF_8), new String(cut2, StandardCharsets.UTF_8));
        TabletRange first = rangeFromWire(null, cut1);
        TabletRange middle = rangeFromWire(cut1, cut2);
        TabletRange last = rangeFromWire(cut2, null);
        SplitTabletJob.checkSplitTabletRanges(
                List.of(new SplitTabletJob.ExpectedSplit(1L, List.of(11L, 12L, 13L), allRange())),
                Map.of(11L, first, 12L, middle, 13L, last));
    }

    // Builds a range [lower, upper) the way a compute node's publish response reaches FE: the boundary bytes are
    // written into the wire message and decoded by the protobuf codec, never passing through a String.
    private static TabletRange rangeFromWire(byte[] lower, byte[] upper) throws Exception {
        TabletRangePB pb = new TabletRangePB();
        if (lower != null) {
            pb.lowerBound = RangeDistributionPrunerTest.tuplePBFromWire(lower);
            pb.lowerBoundIncluded = true;
        }
        if (upper != null) {
            pb.upperBound = RangeDistributionPrunerTest.tuplePBFromWire(upper);
            pb.upperBoundIncluded = false;
        }
        return TabletRange.fromProto(pb);
    }

    /**
     * When the compute node's split result disagrees with FE's range of the old tablet, nothing is
     * installed: the job keeps the old index, stays RUNNING and retries the publish with backoff, and the
     * reason is reported in ERROR_MESSAGE.
     */
    @Test
    public void testSplitResultThatDisagreesWithFeIsNotInstalled() throws Exception {
        starRocksAssert.withTable("create table split_range_mismatch (key1 int, key2 varchar(10))\n"
                + "order by(key1)\n"
                + "properties('replication_num' = '1', 'file_bundling' = 'true');");
        OlapTable freshTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "split_range_mismatch");
        PhysicalPartition physicalPartition = freshTable.getAllPhysicalPartitions().iterator().next();
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();
        Tablet oldTablet = oldIndex.getTablets().get(0);
        TabletRange oldRange = oldTablet.getRange();
        long oldVersion = physicalPartition.getVisibleVersion();

        // Identical fallback carrying a range the old tablet does not have on FE: (-inf, 100).
        AtomicInteger publishAttempts = new AtomicInteger();
        installLakeServiceMock((info, out) -> {
            if (info.splittingTabletInfo != null) {
                publishAttempts.incrementAndGet();
                out.put(info.splittingTabletInfo.newTabletIds.get(0), tabletRangeUpperOnly(100).toProto());
            }
        });
        // The class-wide fake executor rethrows a task's exception from submit(). A real ThreadPoolExecutor
        // hands it back through the Future, which is the path a rejected result has to take; mirror that,
        // but still rethrow Errors so a failed assertion inside the task stays visible.
        // The task runs on its own thread, as on the real pool: the caller holds the table lock, and the
        // publish path refuses blocking calls under it.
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

        SplitTabletClause clause = new SplitTabletClause(null, new TabletList(List.of(oldTablet.getId())),
                Map.of(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE, "-2"));
        clause.setTabletReshardTargetSize(-2);
        SplitTabletJob splitJob = (SplitTabletJob) new SplitTabletJobFactory(db, freshTable, clause)
                .createTabletReshardJob();
        try {
            splitJob.init();
            splitJob.run();
            splitJob.run();
            splitJob.run();

            Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, splitJob.getJobState());
            Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, freshTable.getState());
            Assertions.assertEquals(oldVersion, physicalPartition.getVisibleVersion());
            Assertions.assertSame(oldIndex, physicalPartition.getLatestBaseIndex());
            // Nothing was applied: the splitting tablet still has its 2 new tablets, and they still carry the
            // old tablet's range that the factory gave them.
            SplittingTablet splittingTablet = findSplittingTablet(splitJob, oldTablet.getId());
            Assertions.assertEquals(2, splittingTablet.getNewTabletIds().size());
            MaterializedIndex newIndex = splitJob.getReshardingPhysicalPartitions().get(physicalPartition.getId())
                    .getReshardingIndexes().values().iterator().next().getMaterializedIndex();
            for (long newTabletId : splittingTablet.getNewTabletIds()) {
                Assertions.assertEquals(oldRange, newIndex.getTablet(newTabletId).getRange());
            }
            String error = splitJob.getInfo().getError_message();
            Assertions.assertTrue(error.contains("Split result rejected") && error.contains("identical"), error);
            // The rejected attempt is not resubmitted on every tick: the retry waits for its backoff.
            Assertions.assertEquals(1, publishAttempts.get());
            // Once the backoff has elapsed the publish is retried, and the same result is rejected again.
            ReshardingPhysicalPartition reshardingPartition =
                    splitJob.getReshardingPhysicalPartitions().get(physicalPartition.getId());
            reshardingPartition.nextPublishRetryTimeMs = 0;
            splitJob.run();
            splitJob.run();
            Assertions.assertEquals(2, publishAttempts.get());
            Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, splitJob.getJobState());
            Assertions.assertSame(oldIndex, physicalPartition.getLatestBaseIndex());
        } finally {
            splitJob.replayAbortedJob();
            physicalPartition.setNextVersion(physicalPartition.getVisibleVersion() + 1);
        }
    }

    // A RUNNING split job on partition p1 of a new range-partitioned table, which holds the table in TABLET_RESHARD.
    private TabletReshardJob startSplitJob(String tableName) throws Exception {
        installLakeServiceMock(this::addDataDrivenRanges);
        starRocksAssert.withTable("create table " + tableName + " (p int, k int, v int) partition by range(p) "
                + "(partition p1 values [('0'), ('10')), partition p2 values [('10'), ('20'))) "
                + "order by(k) properties('replication_num' = '1')");
        OlapTable target = (OlapTable) db.getTable(tableName);
        TabletReshardJob job = createTabletReshardJob(target, target.getPartition("p1").getDefaultPhysicalPartition());
        job.init();
        job.run();
        Assertions.assertEquals(TabletReshardJob.JobState.RUNNING, job.getJobState());
        return job;
    }

    private static void runUntilDone(TabletReshardJob job) {
        for (int i = 0; i < 10 && !job.isDone(); i++) {
            job.run();
        }
    }

    // Metadata-only ALTER TABLE clauses run while the split job holds the table in TABLET_RESHARD: adding a
    // partition the job does not own, renaming the sort-key column and renaming the table. The job still
    // installs its new index and restores NORMAL.
    @Test
    public void testMetadataAlterWhileSplitJobRuns() throws Exception {
        TabletReshardJob job = startSplitJob("split_alter_lifecycle");
        OlapTable target = (OlapTable) db.getTable(job.getTableId());
        PhysicalPartition physicalPartition = target.getPartition("p1").getDefaultPhysicalPartition();
        MaterializedIndex oldIndex = physicalPartition.getLatestBaseIndex();

        starRocksAssert.alterTable("alter table split_alter_lifecycle add partition p3 values [('20'), ('30'))");
        starRocksAssert.alterTable("alter table split_alter_lifecycle rename column k to k2");
        starRocksAssert.alterTable("alter table split_alter_lifecycle rename split_alter_lifecycle_renamed");
        Assertions.assertEquals(OlapTable.OlapTableState.TABLET_RESHARD, target.getState());

        runUntilDone(job);
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, job.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, target.getState());
        MaterializedIndex newIndex = physicalPartition.getLatestBaseIndex();
        Assertions.assertNotSame(oldIndex, newIndex);
        Assertions.assertTrue(newIndex.getTablets().size() > oldIndex.getTablets().size());
        Assertions.assertNotNull(target.getPartition("p3"));
        Assertions.assertNotNull(target.getColumn("k2"));
        Assertions.assertSame(target, db.getTable("split_alter_lifecycle_renamed"));
    }

    // The partition a split job is resharding can be dropped while the job runs (with FORCE: a recoverable drop is
    // refused, see AlterTableDuringTabletReshardTest); the job skips the partition and still finishes, restoring
    // NORMAL.
    @Test
    public void testDropReshardedPartitionWhileSplitJobRuns() throws Exception {
        TabletReshardJob job = startSplitJob("split_drop_lifecycle");
        OlapTable target = (OlapTable) db.getTable(job.getTableId());

        starRocksAssert.alterTable("alter table split_drop_lifecycle drop partition p1 force");
        Assertions.assertNull(target.getPartition("p1"));

        runUntilDone(job);
        Assertions.assertEquals(TabletReshardJob.JobState.FINISHED, job.getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, target.getState());
    }

    // The partitions' cache settings are read under the table READ lock: PartitionInfo keeps them in a plain
    // HashMap that a concurrent ADD PARTITION may be rehashing. The StarOS RPC itself runs without the lock.
    @Test
    public void testCreateShardsReadsPartitionCacheInfoUnderTheLockAndCallsStarOSWithoutIt() throws Exception {
        SplitTabletJob splitJob = (SplitTabletJob) createTabletReshardJob();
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
            public void createShardsForSplit(Map<Long, Long> newToOldShardId,
                                             Map<Long, List<Long>> newShardIdToGroupIds,
                                             FilePathInfo pathInfo,
                                             FileCacheInfo cacheInfo,
                                             Map<String, String> properties,
                                             ComputeResource computeResource,
                                             boolean spreadNewShards) {
                starOSCalledWithoutLock.set(LockHoldDepth.current() == 0);
            }
        };
        splitJob.createShardsOnStarOS();
        Assertions.assertTrue(cacheInfoReadUnderLock.get());
        Assertions.assertTrue(starOSCalledWithoutLock.get());
    }
}
