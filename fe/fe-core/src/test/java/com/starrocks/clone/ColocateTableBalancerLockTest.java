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

package com.starrocks.clone;

import com.google.common.collect.Lists;
import com.starrocks.alter.SystemHandler;
import com.starrocks.catalog.ColocateTableIndex;
import com.starrocks.catalog.ColocateTableIndex.GroupId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.LocalTablet.TabletHealthStatus;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.Tablet;
import com.starrocks.clone.ColocateMatchResult.Status;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.Pair;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.lock.LockTestUtils;
import com.starrocks.common.util.concurrent.lock.LockInterruptException;
import com.starrocks.common.util.concurrent.lock.LockManager;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.common.util.concurrent.lock.YieldableLock;
import com.starrocks.leader.TabletCollector;
import com.starrocks.load.routineload.RoutineLoadTaskScheduler;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.system.Backend;
import com.starrocks.system.SystemInfoService;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class ColocateTableBalancerLockTest {
    private static final ColocateTableBalancer BALANCER = ColocateTableBalancer.getInstance();
    private static StarRocksAssert starRocksAssert;
    private static ConnectContext connectContext;

    private final int origPartitionBatchNum = Config.tablet_checker_partition_batch_num;
    private final int origLockTimePerCycleMs = Config.tablet_checker_lock_time_per_cycle_ms;

    @BeforeAll
    public static void beforeClass() {
        new MockUp<ColocateTableBalancer>() {
            @Mock
            protected void runAfterLeaseValid() {
                // Intentionally empty to prevent background daemon execution during lock tests.
            }
        };
        new MockUp<SystemHandler>() {
            @Mock
            protected void runAfterLeaseValid() {
                // Intentionally empty to prevent background daemon execution during lock tests.
            }
        };
        new MockUp<RoutineLoadTaskScheduler>() {
            @Mock
            protected void runAfterLeaseValid() {
                // Intentionally empty to prevent background daemon execution during lock tests.
            }
        };
        new MockUp<TabletChecker>() {
            @Mock
            protected void runAfterLeaseValid() {
                // Intentionally empty to prevent background daemon execution during lock tests.
            }
        };

        UtFrameUtils.createMinStarRocksCluster();
        GlobalStateMgr.getCurrentState().getAlterJobMgr().stop();
        GlobalStateMgr.getCurrentState().getHeartbeatMgr().setStop();
        GlobalStateMgr.getCurrentState().getTabletScheduler().setStop();
        TabletCollector collector = (TabletCollector) Deencapsulation.getField(
                GlobalStateMgr.getCurrentState(), "tabletCollector");
        collector.setStop();
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);
    }

    @AfterEach
    public void tearDown() {
        Config.tablet_checker_partition_batch_num = origPartitionBatchNum;
        Config.tablet_checker_lock_time_per_cycle_ms = origLockTimePerCycleMs;
        LockTestUtils.assertNoLockInvariantViolations();
    }

    @Test
    public void testDoMatchOneGroupAllowsConcurrentWriteOnUnrelatedTableInSameDb() throws Exception {
        starRocksAssert.withDatabase("db_concurrent_write").useDatabase("db_concurrent_write")
                .withTable("CREATE TABLE db_concurrent_write.t_colocate(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_cw');")
                .withTable("CREATE TABLE db_concurrent_write.t_other(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_concurrent_write");
        OlapTable colocateTbl = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_colocate");
        OlapTable otherTbl = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_other");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(colocateTbl.getId());

        try {
            CountDownLatch insideTabletCheck = new CountDownLatch(1);
            CountDownLatch resumeTabletCheck = new CountDownLatch(1);
            AtomicBoolean heldDbIntentionShared = new AtomicBoolean(false);
            AtomicBoolean heldDbPlainRead = new AtomicBoolean(false);
            AtomicBoolean heldTableRead = new AtomicBoolean(false);

            new MockUp<TabletChecker>() {
                @Mock
                public TabletHealthStatus getColocateTabletHealthStatus(LocalTablet localTablet, long visibleVersion,
                                                                        int replicationNum, Set<Long> backendsSet) {
                    LockManager lockManager = GlobalStateMgr.getCurrentState().getLockManager();
                    Locker probe = new Locker();
                    heldDbIntentionShared.set(lockManager.isOwner(db.getId(), probe, LockType.INTENTION_SHARED));
                    heldDbPlainRead.set(lockManager.isOwner(db.getId(), probe, LockType.READ));
                    heldTableRead.set(lockManager.isOwner(colocateTbl.getId(), probe, LockType.READ));
                    insideTabletCheck.countDown();
                    try {
                        resumeTabletCheck.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return TabletHealthStatus.HEALTHY;
                }
            };

            AtomicBoolean writerSucceeded = new AtomicBoolean(false);
            AtomicReference<Throwable> matchError = new AtomicReference<>();
            Thread matchThread = new Thread(() -> {
                try {
                    Deencapsulation.invoke(BALANCER, "doMatchOneGroup",
                            groupId, false, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());
                } catch (Throwable t) {
                    matchError.set(t);
                }
            });
            matchThread.start();
            Assertions.assertTrue(insideTabletCheck.await(5, TimeUnit.SECONDS));

            // While doMatchOneGroup holds the lock on t_colocate, acquire WRITE lock on t_other in the same DB
            Thread writerThread = new Thread(() -> {
                Locker writerLocker = new Locker();
                if (writerLocker.tryLockTablesWithIntensiveDbLock(
                        db.getId(), Lists.newArrayList(otherTbl.getId()), LockType.WRITE, 1000,
                        TimeUnit.MILLISECONDS)) {
                    try {
                        writerSucceeded.set(true);
                    } finally {
                        writerLocker.unLockTablesWithIntensiveDbLock(
                                db.getId(), Lists.newArrayList(otherTbl.getId()), LockType.WRITE);
                    }
                }
            });
            writerThread.start();
            writerThread.join(3000);
            resumeTabletCheck.countDown();
            matchThread.join(5000);

            Assertions.assertFalse(matchThread.isAlive(), "matchThread should have completed");
            Assertions.assertNull(matchError.get(), () -> "Unexpected error on matchThread: " + matchError.get());
            Assertions.assertTrue(heldDbIntentionShared.get(), "Expected INTENTION_SHARED on DB");
            Assertions.assertFalse(heldDbPlainRead.get(), "Must not hold plain READ lock on DB");
            Assertions.assertTrue(heldTableRead.get(), "Expected READ lock on colocate table");
            Assertions.assertTrue(writerSucceeded.get(),
                    "Concurrent WRITE on unrelated table in same DB must not block");
        } finally {
            colocateIndex.removeTable(colocateTbl.getId(), colocateTbl, false);
        }
    }

    @Test
    public void testUrgentPassSkipsLockWhenNoTableIsUrgent() throws Exception {
        starRocksAssert.withDatabase("db_urgent_skip").useDatabase("db_urgent_skip")
                .withTable("CREATE TABLE db_urgent_skip.t_non_urgent(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_urgent_skip');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_urgent_skip");
        OlapTable tbl = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_non_urgent");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(tbl.getId());

        try {
            ColocateMatchResult result = Deencapsulation.invoke(BALANCER, "matchOneGroupUrgent",
                    groupId, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());

            Assertions.assertEquals(Status.STABLE, result.status);
            Assertions.assertEquals(0L, result.lockTotalTime,
                    "Urgent pass must acquire zero locks when no table in the group is urgent");
        } finally {
            colocateIndex.removeTable(tbl.getId(), tbl, false);
        }
    }

    @Test
    public void testBatchAndTimeBasedYieldingNotBypassedByUrgentFilter() throws Exception {
        starRocksAssert.withDatabase("db_yield").useDatabase("db_yield")
                .withTable("CREATE TABLE db_yield.t_part(k1 INT NOT NULL) DUPLICATE KEY(k1)\n" +
                        "PARTITION BY RANGE(k1) (\n" +
                        "  PARTITION p1 VALUES LESS THAN ('10'),\n" +
                        "  PARTITION p2 VALUES LESS THAN ('20'),\n" +
                        "  PARTITION p3 VALUES LESS THAN ('30')\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k1) BUCKETS 1\n" +
                        "PROPERTIES('replication_num' = '1', 'colocate_with' = 'grp_yield');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_yield");
        OlapTable tbl = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_part");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(tbl.getId());

        try {
            Partition p1 = tbl.getPartition("p1");
            Partition p3 = tbl.getPartition("p3");

            AtomicInteger refreshCount = new AtomicInteger(0);
            AtomicLong mockedHoldTimeMs = new AtomicLong(0L);
            new MockUp<YieldableLock>() {
                @Mock
                public long getCurrentHoldTimeMs() {
                    return mockedHoldTimeMs.get();
                }

                @Mock
                public void refresh(mockit.Invocation inv) {
                    refreshCount.incrementAndGet();
                    inv.proceed();
                }
            };

            // Case 1: p1 and p3 are urgent, p2 is not. With partitionBatchNum = 2,
            // skipping p2 must not prevent p3 (the 2nd matched partition) from triggering refresh().
            Config.tablet_checker_partition_batch_num = 2;
            Config.tablet_checker_lock_time_per_cycle_ms = 60000;
            new MockUp<TabletChecker>() {
                @Mock
                public boolean isUrgentTable(long dbId, long tblId) {
                    return tblId == tbl.getId();
                }

                @Mock
                public boolean isPartitionUrgent(long dbId, long tblId, long partId) {
                    return partId == p1.getId() || partId == p3.getId();
                }
            };

            Deencapsulation.invoke(BALANCER, "matchOneGroupUrgent",
                    groupId, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());
            Assertions.assertEquals(1, refreshCount.get(),
                    "Expected exactly 1 batch refresh on the 2nd matched urgent partition");

            // Case 2: Time-based yielding respects MIN_LOCK_HOLD_TIME_MS (100ms floor) even when config is 10ms
            refreshCount.set(0);
            mockedHoldTimeMs.set(50L);
            Config.tablet_checker_partition_batch_num = 1000;
            Config.tablet_checker_lock_time_per_cycle_ms = 10;

            Deencapsulation.invoke(BALANCER, "matchOneGroupUrgent",
                    groupId, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());
            Assertions.assertEquals(0, refreshCount.get(),
                    "Hold time 50ms must not trigger refresh when clamped to 100ms floor");

            mockedHoldTimeMs.set(150L);
            Deencapsulation.invoke(BALANCER, "matchOneGroupUrgent",
                    groupId, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());
            Assertions.assertEquals(2, refreshCount.get(),
                    "Expected time-based refresh on each of the 2 matched urgent partitions at 150ms");
        } finally {
            colocateIndex.removeTable(tbl.getId(), tbl, false);
        }
    }

    @Test
    public void testRevalidationWhenTableDroppedDuringBlockingAddYield() throws Exception {
        starRocksAssert.withDatabase("db_reval").useDatabase("db_reval")
                .withTable("CREATE TABLE db_reval.t_drop(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 2 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_reval');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_reval");
        OlapTable tbl = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_drop");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(tbl.getId());

        try {
            // Set bucket sequence to a non-existent backend so tablet status is COLOCATE_MISMATCH
            colocateIndex.addBackendsPerBucketSeq(groupId,
                    Lists.<List<Long>>newArrayList(Lists.newArrayList(99999999L), Lists.newArrayList(99999999L)));

            new MockUp<LocalTablet>() {
                @Mock
                public boolean readyToBeRepaired(TabletHealthStatus status, TabletSchedCtx.Priority priority) {
                    return true;
                }
            };

            AtomicInteger blockingAddCalls = new AtomicInteger(0);
            new MockUp<TabletScheduler>() {
                @Mock
                public Pair<Boolean, Long> blockingAddTabletCtxToScheduler(TabletSchedCtx ctx, boolean force,
                                                                           YieldableLock heldLock)
                        throws Exception {
                    blockingAddCalls.incrementAndGet();
                    // Yield lock via sleepUnlocked and drop the table while unlocked
                    heldLock.sleepUnlocked(1);
                    db.unprotectDropTable(tbl.getId(), true, false);
                    colocateIndex.removeTable(tbl.getId(), tbl, false);
                    return Pair.create(true, 10L);
                }
            };

            ColocateMatchResult result = Deencapsulation.invoke(BALANCER, "doMatchOneGroup",
                    groupId, false, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());
            Assertions.assertNotNull(result);
            Assertions.assertEquals(Status.UNKNOWN, result.status);
            Assertions.assertTrue(result.lockTotalTime > 0L);
            Assertions.assertEquals(1, blockingAddCalls.get(),
                    "Must stop checking remaining tablets of dropped table after post-yield re-validation");
        } finally {
            colocateIndex.removeTable(tbl.getId(), tbl, false);
        }
    }

    @Test
    public void testRevalidationSkipsDeColocatedFirstTableAndContinuesToSecondTable() throws Exception {
        starRocksAssert.withDatabase("db_reval_two_tbls").useDatabase("db_reval_two_tbls")
                .withTable("CREATE TABLE db_reval_two_tbls.t1(k1 INT NOT NULL) DUPLICATE KEY(k1)\n" +
                        "PARTITION BY RANGE(k1) (\n" +
                        "  PARTITION p1 VALUES LESS THAN ('10'),\n" +
                        "  PARTITION p2 VALUES LESS THAN ('20')\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k1) BUCKETS 1\n" +
                        "PROPERTIES('replication_num' = '1', 'colocate_with' = 'grp_two_tbls');")
                .withTable("CREATE TABLE db_reval_two_tbls.t2(k1 INT NOT NULL) DUPLICATE KEY(k1)\n" +
                        "DISTRIBUTED BY HASH(k1) BUCKETS 1\n" +
                        "PROPERTIES('replication_num' = '1', 'colocate_with' = 'grp_two_tbls');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_reval_two_tbls");
        OlapTable t1 = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t1");
        OlapTable t2 = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t2");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(t1.getId());

        try {
            // Set bucket sequence to a non-existent backend so any checked partition records an unbalanced BalanceStat
            colocateIndex.addBackendsPerBucketSeq(groupId,
                    Lists.<List<Long>>newArrayList(Lists.newArrayList(99999999L)));
            Config.tablet_checker_partition_batch_num = 1;

            AtomicBoolean deColocatedT1 = new AtomicBoolean(false);
            new MockUp<YieldableLock>() {
                @Mock
                public void refresh(mockit.Invocation inv) {
                    inv.proceed();
                    if (deColocatedT1.compareAndSet(false, true)) {
                        // De-colocate t1 during the first refresh while t2 stays in the group
                        colocateIndex.removeTable(t1.getId(), t1, false);
                    }
                }
            };

            ColocateMatchResult result = Deencapsulation.invoke(BALANCER, "doMatchOneGroup",
                    groupId, false, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());
            Assertions.assertEquals(Status.UNSTABLE, result.status);
            for (Partition p : t1.getPartitions()) {
                Assertions.assertTrue(
                        p.getDefaultPhysicalPartition().getLatestBaseIndex().getBalanceStat().isBalanced(),
                        "De-colocated t1 partitions must be skipped via continue TABLE");
            }
            Assertions.assertFalse(
                    t2.getPartitions().iterator().next()
                            .getDefaultPhysicalPartition().getLatestBaseIndex().getBalanceStat().isBalanced(),
                    "Second table t2 must still be checked after continue TABLE on t1");
        } finally {
            colocateIndex.removeTable(t1.getId(), t1, false);
            colocateIndex.removeTable(t2.getId(), t2, false);
        }
    }

    @Test
    public void testRevalidationSkipsDroppedPartitionAndContinuesToNextPartition() throws Exception {
        starRocksAssert.withDatabase("db_reval_part").useDatabase("db_reval_part")
                .withTable("CREATE TABLE db_reval_part.t_multi_part(k1 INT NOT NULL) DUPLICATE KEY(k1)\n" +
                        "PARTITION BY RANGE(k1) (\n" +
                        "  PARTITION p1 VALUES LESS THAN ('10'),\n" +
                        "  PARTITION p2 VALUES LESS THAN ('20')\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k1) BUCKETS 1\n" +
                        "PROPERTIES('replication_num' = '1', 'colocate_with' = 'grp_reval_part');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_reval_part");
        OlapTable tbl = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_multi_part");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(tbl.getId());

        try {
            colocateIndex.addBackendsPerBucketSeq(groupId,
                    Lists.<List<Long>>newArrayList(Lists.newArrayList(99999999L)));
            Config.tablet_checker_partition_batch_num = 1;

            List<Partition> orderedPartitions = Lists.newArrayList(
                    globalStateMgr.getLocalMetastore().getPartitionsIncludeRecycleBin(tbl));
            Partition firstPartition = orderedPartitions.get(0);
            Partition secondPartition = orderedPartitions.get(1);

            AtomicBoolean droppedFirst = new AtomicBoolean(false);
            new MockUp<YieldableLock>() {
                @Mock
                public void refresh(mockit.Invocation inv) {
                    inv.proceed();
                    if (droppedFirst.compareAndSet(false, true)) {
                        tbl.dropPartitionAndReserveTablet(firstPartition.getName());
                    }
                }
            };

            ColocateMatchResult result = Deencapsulation.invoke(BALANCER, "doMatchOneGroup",
                    groupId, false, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());
            Assertions.assertEquals(Status.UNSTABLE, result.status);
            Assertions.assertTrue(
                    firstPartition.getDefaultPhysicalPartition().getLatestBaseIndex().getBalanceStat().isBalanced(),
                    "Dropped first partition must be skipped via continue PARTITION without setting BalanceStat");
            Assertions.assertFalse(
                    secondPartition.getDefaultPhysicalPartition().getLatestBaseIndex().getBalanceStat().isBalanced(),
                    "Remaining second partition must still be checked after continue PARTITION");
        } finally {
            colocateIndex.removeTable(tbl.getId(), tbl, false);
        }
    }

    @Test
    public void testAbortWhenInterruptedDuringBlockingAddTabletCtxToScheduler() throws Exception {
        starRocksAssert.withDatabase("db_reval_intr").useDatabase("db_reval_intr")
                .withTable("CREATE TABLE db_reval_intr.t_intr(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 2 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_reval_intr');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_reval_intr");
        OlapTable tbl = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_intr");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(tbl.getId());

        try {
            colocateIndex.addBackendsPerBucketSeq(groupId,
                    Lists.<List<Long>>newArrayList(Lists.newArrayList(99999999L), Lists.newArrayList(99999999L)));

            new MockUp<LocalTablet>() {
                @Mock
                public boolean readyToBeRepaired(TabletHealthStatus status, TabletSchedCtx.Priority priority) {
                    return true;
                }
            };

            AtomicInteger blockingAddCalls = new AtomicInteger(0);
            new MockUp<TabletScheduler>() {
                @Mock
                public Pair<Boolean, Long> blockingAddTabletCtxToScheduler(TabletSchedCtx ctx, boolean force,
                                                                           YieldableLock heldLock) {
                    blockingAddCalls.incrementAndGet();
                    Thread.currentThread().interrupt();
                    return Pair.create(false, 10L);
                }
            };

            ColocateMatchResult result = Deencapsulation.invoke(BALANCER, "doMatchOneGroup",
                    groupId, false, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());
            Assertions.assertEquals(Status.UNKNOWN, result.status,
                    "Interrupted blockingAddTabletCtxToScheduler must abort doMatchOneGroup with UNKNOWN status");
            Assertions.assertEquals(1, blockingAddCalls.get(),
                    "Must break TABLE immediately upon detecting thread interrupt");
        } finally {
            Thread.interrupted();
            colocateIndex.removeTable(tbl.getId(), tbl, false);
        }
    }

    @Test
    public void testReplacedOrBucketMismatchedIndexReturnsUnknownInsteadOfStable() throws Exception {
        starRocksAssert.withDatabase("db_idx_mismatch").useDatabase("db_idx_mismatch")
                .withTable("CREATE TABLE db_idx_mismatch.t_mismatch(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 2 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_idx_mismatch');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_idx_mismatch");
        OlapTable tbl = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_mismatch");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(tbl.getId());

        try {
            colocateIndex.markGroupUnstable(groupId, false);
            // Set 1 bucket in backendBucketsSeq while the table index has 2 tablets (bucket mismatch)
            colocateIndex.addBackendsPerBucketSeq(groupId,
                    Lists.<List<Long>>newArrayList(Lists.newArrayList(99999999L)));

            ColocateMatchResult result = Deencapsulation.invoke(BALANCER, "doMatchOneGroup",
                    groupId, false, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());
            Assertions.assertEquals(Status.UNKNOWN, result.status,
                    "Unchecked index with bucket-size mismatch must return UNKNOWN, never STABLE");
        } finally {
            colocateIndex.removeTable(tbl.getId(), tbl, false);
        }
    }

    @Test
    public void testMatchGroupsIsolatesRuntimeExceptionPerGroup() throws Exception {
        starRocksAssert.withDatabase("db_group_isolation").useDatabase("db_group_isolation")
                .withTable("CREATE TABLE db_group_isolation.t_poison(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_poison');")
                .withTable("CREATE TABLE db_group_isolation.t_second(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_second');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_group_isolation");
        OlapTable poisonTbl = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_poison");
        OlapTable secondTbl = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_second");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId poisonGroupId = colocateIndex.getGroup(poisonTbl.getId());
        GroupId secondGroupId = colocateIndex.getGroup(secondTbl.getId());

        try {
            // Corrupt poisonGroupId's bucket sequence (2 replicas in bucket vs replicationNum = 1)
            // so Preconditions.checkState(bucketSeq.size() == replicationNum) throws IllegalStateException
            colocateIndex.addBackendsPerBucketSeq(poisonGroupId,
                    Lists.<List<Long>>newArrayList(Lists.newArrayList(99999998L, 99999999L)));

            // secondGroupId has a mismatched backend and starts marked stable
            colocateIndex.addBackendsPerBucketSeq(secondGroupId,
                    Lists.<List<Long>>newArrayList(Lists.newArrayList(99999999L)));
            colocateIndex.markGroupStable(secondGroupId, false);
            Assertions.assertFalse(colocateIndex.isGroupUnstable(secondGroupId));

            // Ensure poisonGroupId is visited before secondGroupId
            new MockUp<ColocateTableIndex>() {
                @Mock
                public Set<GroupId> getAllGroupIds() {
                    java.util.LinkedHashSet<GroupId> ordered = new java.util.LinkedHashSet<>();
                    ordered.add(poisonGroupId);
                    ordered.add(secondGroupId);
                    return ordered;
                }
            };

            Deencapsulation.invoke(BALANCER, "matchGroups");
            Assertions.assertTrue(colocateIndex.isGroupUnstable(secondGroupId),
                    "Exception in poisonGroupId must not prevent secondGroupId from being matched and marked unstable");
        } finally {
            colocateIndex.removeTable(poisonTbl.getId(), poisonTbl, false);
            colocateIndex.removeTable(secondTbl.getId(), secondTbl, false);
        }
    }

    @Test
    public void testDoMatchOneGroupSkipsNonOlapTableEntryWithoutClassCastException() throws Exception {
        starRocksAssert.withDatabase("db_non_olap_match").useDatabase("db_non_olap_match")
                .withTable("CREATE TABLE db_non_olap_match.t_valid(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_non_olap_match');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_non_olap_match");
        OlapTable validTbl = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_valid");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(validTbl.getId());

        com.starrocks.catalog.Table nonOlapTable = new com.starrocks.catalog.Table(
                987654322L, "v_dummy_match", com.starrocks.catalog.Table.TableType.VIEW, Lists.newArrayList());
        db.registerTableUnlocked(nonOlapTable);
        com.google.common.collect.Multimap<GroupId, Long> group2Tables =
                Deencapsulation.getField(colocateIndex, "group2Tables");
        java.util.Map<Long, GroupId> table2Group =
                Deencapsulation.getField(colocateIndex, "table2Group");
        group2Tables.put(groupId, nonOlapTable.getId());
        table2Group.put(nonOlapTable.getId(), groupId);

        try {
            ColocateMatchResult result = Deencapsulation.invoke(BALANCER, "doMatchOneGroup",
                    groupId, false, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());
            Assertions.assertEquals(Status.STABLE, result.status,
                    "Non-OlapTable entry in group must be skipped cleanly without ClassCastException");
        } finally {
            group2Tables.remove(groupId, nonOlapTable.getId());
            table2Group.remove(nonOlapTable.getId());
            db.dropTable(nonOlapTable.getName());
            colocateIndex.removeTable(validTbl.getId(), validTbl, false);
        }
    }

    @Test
    public void testAbortGroupWhenBackendBucketsSeqChangesBetweenTables() throws Exception {
        starRocksAssert.withDatabase("db_epoch_change").useDatabase("db_epoch_change")
                .withTable("CREATE TABLE db_epoch_change.t1(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_epoch_change');")
                .withTable("CREATE TABLE db_epoch_change.t2(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_epoch_change');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_epoch_change");
        OlapTable t1 = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t1");
        OlapTable t2 = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t2");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(t1.getId());

        List<Long> orderedTableIds = colocateIndex.getAllTableIds(groupId);
        OlapTable secondTbl = orderedTableIds.get(1).equals(t1.getId()) ? t1 : t2;

        SystemInfoService clusterInfo = globalStateMgr.getNodeMgr().getClusterInfo();
        Backend extraBe = new Backend(99998L, "192.168.99.98", 9050);
        extraBe.setAlive(true);
        clusterInfo.addBackend(extraBe);

        try {
            long be2 = extraBe.getId();
            LocalTablet secondTablet = (LocalTablet) secondTbl.getPartitions().iterator().next()
                    .getDefaultPhysicalPartition().getLatestBaseIndex().getTablets().get(0);
            Replica secondReplica = secondTablet.getAllReplicas().get(0);
            Deencapsulation.setField(secondReplica, "backendId", be2);

            colocateIndex.markGroupUnstable(groupId, false);

            AtomicBoolean mutatedSeq = new AtomicBoolean(false);
            new MockUp<YieldableLock>() {
                @Mock
                public void close(mockit.Invocation inv) {
                    inv.proceed();
                    if (mutatedSeq.compareAndSet(false, true)) {
                        // Switch bucket sequence from S1 ([be1]) to S2 ([be2]) after first table is checked
                        colocateIndex.addBackendsPerBucketSeq(groupId,
                                Lists.<List<Long>>newArrayList(Lists.newArrayList(be2)));
                    }
                }
            };

            ColocateMatchResult result = Deencapsulation.invoke(BALANCER, "doMatchOneGroup",
                    groupId, false, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());
            Assertions.assertTrue(mutatedSeq.get(), "Bucket sequence must have been mutated between table locks");
            Assertions.assertEquals(Status.UNKNOWN, result.status,
                    "Mid-group backendBucketsSeq epoch change must abort with UNKNOWN instead of returning STABLE");
        } finally {
            clusterInfo.dropBackend(extraBe);
            colocateIndex.removeTable(t1.getId(), t1, false);
            colocateIndex.removeTable(t2.getId(), t2, false);
        }
    }

    @Test
    public void testAbortWhenTabletBecomesNullAfterBlockingAddYield() throws Exception {
        starRocksAssert.withDatabase("db_tablet_null_yield").useDatabase("db_tablet_null_yield")
                .withTable("CREATE TABLE db_tablet_null_yield.t_null_yield(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 2 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_null_yield');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_tablet_null_yield");
        OlapTable tbl = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_null_yield");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(tbl.getId());

        MaterializedIndex baseIndex = tbl.getPartitions().iterator().next()
                .getDefaultPhysicalPartition().getLatestBaseIndex();
        List<Long> tabletIds = baseIndex.getTabletIdsInOrder();
        long secondTabletId = tabletIds.get(1);
        Tablet secondTablet = baseIndex.getTablet(secondTabletId);
        Map<Long, Tablet> idToTablets = Deencapsulation.getField(baseIndex, "idToTablets");

        try {
            // Make bucket 0 mismatched so it yields inside blockingAddTabletCtxToScheduler
            colocateIndex.addBackendsPerBucketSeq(groupId,
                    Lists.<List<Long>>newArrayList(Lists.newArrayList(99999999L), Lists.newArrayList(99999999L)));

            new MockUp<LocalTablet>() {
                @Mock
                public boolean readyToBeRepaired(TabletHealthStatus status, TabletSchedCtx.Priority priority) {
                    return true;
                }
            };

            AtomicInteger blockingAddCalls = new AtomicInteger(0);
            new MockUp<TabletScheduler>() {
                @Mock
                public Pair<Boolean, Long> blockingAddTabletCtxToScheduler(TabletSchedCtx ctx, boolean force,
                                                                           YieldableLock heldLock)
                        throws Exception {
                    blockingAddCalls.incrementAndGet();
                    heldLock.sleepUnlocked(1);
                    // Simulate in-place mutation during yield so lookup of tablet 1 returns null
                    idToTablets.remove(secondTabletId);
                    return Pair.create(true, 10L);
                }
            };

            ColocateMatchResult result = Deencapsulation.invoke(BALANCER, "doMatchOneGroup",
                    groupId, false, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());
            Assertions.assertEquals(1, blockingAddCalls.get());
            Assertions.assertEquals(Status.UNKNOWN, result.status,
                    "Null tablet lookup after lock yield must abort with UNKNOWN instead of silently skipping");
        } finally {
            idToTablets.put(secondTabletId, secondTablet);
            colocateIndex.removeTable(tbl.getId(), tbl, false);
        }
    }

    @Test
    public void testAbortWhenTabletLookupReturnsNullInsteadOfStable() throws Exception {
        starRocksAssert.withDatabase("db_tablet_null_stable").useDatabase("db_tablet_null_stable")
                .withTable("CREATE TABLE db_tablet_null_stable.t_null_stable(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 2 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_null_stable');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_tablet_null_stable");
        OlapTable tbl = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_null_stable");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(tbl.getId());

        MaterializedIndex baseIndex = tbl.getPartitions().iterator().next()
                .getDefaultPhysicalPartition().getLatestBaseIndex();
        List<Long> tabletIds = baseIndex.getTabletIdsInOrder();
        long secondTabletId = tabletIds.get(1);
        Tablet secondTablet = baseIndex.getTablet(secondTabletId);
        Map<Long, Tablet> idToTablets = Deencapsulation.getField(baseIndex, "idToTablets");

        try {
            idToTablets.remove(secondTabletId);
            ColocateMatchResult result = Deencapsulation.invoke(BALANCER, "doMatchOneGroup",
                    groupId, false, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());
            Assertions.assertEquals(Status.UNKNOWN, result.status,
                    "Null tablet lookup must abort with UNKNOWN instead of silently returning STABLE");
        } finally {
            idToTablets.put(secondTabletId, secondTablet);
            colocateIndex.removeTable(tbl.getId(), tbl, false);
        }
    }

    @Test
    public void testAbortWhenBucketCountDivergesAfterBlockingAddYield() throws Exception {
        starRocksAssert.withDatabase("db_bucket_diverge").useDatabase("db_bucket_diverge")
                .withTable("CREATE TABLE db_bucket_diverge.t_diverge(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 2 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_diverge');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_bucket_diverge");
        OlapTable tbl = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_diverge");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(tbl.getId());

        MaterializedIndex baseIndex = tbl.getPartitions().iterator().next()
                .getDefaultPhysicalPartition().getLatestBaseIndex();
        List<Long> tabletIds = baseIndex.getTabletIdsInOrder();
        long secondTabletId = tabletIds.get(1);

        try {
            colocateIndex.addBackendsPerBucketSeq(groupId,
                    Lists.<List<Long>>newArrayList(Lists.newArrayList(99999999L), Lists.newArrayList(99999999L)));

            new MockUp<LocalTablet>() {
                @Mock
                public boolean readyToBeRepaired(TabletHealthStatus status, TabletSchedCtx.Priority priority) {
                    return true;
                }
            };

            AtomicInteger blockingAddCalls = new AtomicInteger(0);
            new MockUp<TabletScheduler>() {
                @Mock
                public Pair<Boolean, Long> blockingAddTabletCtxToScheduler(TabletSchedCtx ctx, boolean force,
                                                                           YieldableLock heldLock)
                        throws Exception {
                    blockingAddCalls.incrementAndGet();
                    heldLock.sleepUnlocked(1);
                    // Shrink tablets in baseIndex during yield so index size diverges from backendBucketsSeq & snapshot
                    baseIndex.removeTablet(secondTabletId);
                    return Pair.create(true, 10L);
                }
            };

            ColocateMatchResult result = Deencapsulation.invoke(BALANCER, "doMatchOneGroup",
                    groupId, false, globalStateMgr, colocateIndex, globalStateMgr.getTabletScheduler());
            Assertions.assertEquals(1, blockingAddCalls.get());
            Assertions.assertEquals(Status.UNKNOWN, result.status,
                    "Post-yield bucket-count divergence must abort with UNKNOWN");
        } finally {
            colocateIndex.removeTable(tbl.getId(), tbl, false);
        }
    }

    @Test
    public void testConcurrentAddTableToGroupDuringMatchPreventsPrematureMarkGroupStable() throws Exception {
        starRocksAssert.withDatabase("db_concurrent_join").useDatabase("db_concurrent_join")
                .withTable("CREATE TABLE db_concurrent_join.t_existing(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_concurrent_join');")
                .withTable("CREATE TABLE db_concurrent_join.t_incoming(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_concurrent_join");
        OlapTable existingTbl =
                (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_existing");
        OlapTable incomingTbl =
                (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_incoming");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(existingTbl.getId());

        SystemInfoService clusterInfo = globalStateMgr.getNodeMgr().getClusterInfo();
        Backend extraBe = new Backend(99997L, "192.168.99.97", 9050);
        extraBe.setAlive(true);
        clusterInfo.addBackend(extraBe);

        try {
            // Place incomingTbl's replica on extraBe so it is unaligned with grp_concurrent_join's bucket sequence.
            LocalTablet incomingTablet = (LocalTablet) incomingTbl.getPartitions().iterator().next()
                    .getDefaultPhysicalPartition().getLatestBaseIndex().getTablets().get(0);
            Replica incomingReplica = incomingTablet.getAllReplicas().get(0);
            Deencapsulation.setField(incomingReplica, "backendId", extraBe.getId());

            // Restrict matchGroups() to our target group.
            new MockUp<ColocateTableIndex>() {
                @Mock
                public Set<GroupId> getAllGroupIds() {
                    java.util.LinkedHashSet<GroupId> ordered = new java.util.LinkedHashSet<>();
                    ordered.add(groupId);
                    return ordered;
                }
            };

            // Simulate ALTER TABLE t_incoming SET ('colocate_with' = 'grp_concurrent_join') completing
            // after tableIds was snapshotted while the non-urgent pass is checking t_existing.
            // Like applyModifyTableColocate(), this leaves backendsPerBucketSeq unchanged and marks unstable.
            AtomicBoolean joinedDuringScan = new AtomicBoolean(false);
            new MockUp<TabletChecker>() {
                @Mock
                public TabletHealthStatus getColocateTabletHealthStatus(mockit.Invocation inv,
                                                                        LocalTablet localTablet,
                                                                        long visibleVersion,
                                                                        int replicationNum,
                                                                        Set<Long> backendsSet) {
                    if (joinedDuringScan.compareAndSet(false, true)) {
                        try {
                            colocateIndex.changeGroup(
                                    db.getId(), incomingTbl, null, "grp_concurrent_join", null, false);
                            colocateIndex.markGroupUnstable(groupId, false);
                            incomingTbl.setColocateGroup("grp_concurrent_join");
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }
                    return inv.proceed(localTablet, visibleVersion, replicationNum, backendsSet);
                }
            };

            Deencapsulation.invoke(BALANCER, "matchGroups");

            Assertions.assertTrue(joinedDuringScan.get(),
                    "Incoming table must have joined the group during non-urgent scan");
            Assertions.assertTrue(colocateIndex.isGroupUnstable(groupId),
                    "Group must stay UNSTABLE when a new unaligned table joins after tableIds snapshot");
        } finally {
            clusterInfo.dropBackend(extraBe);
            colocateIndex.removeTable(incomingTbl.getId(), incomingTbl, false);
            colocateIndex.removeTable(existingTbl.getId(), existingTbl, false);
        }
    }

    @Test
    public void testConcurrentAddTableAfterUnlockPreventsMarkGroupStableOnAlreadyUnstableGroup() throws Exception {
        starRocksAssert.withDatabase("db_post_unlock_join").useDatabase("db_post_unlock_join")
                .withTable("CREATE TABLE db_post_unlock_join.t_existing(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_post_unlock_join');")
                .withTable("CREATE TABLE db_post_unlock_join.t_incoming(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_post_unlock_join");
        OlapTable existingTbl =
                (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_existing");
        OlapTable incomingTbl =
                (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_incoming");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId groupId = colocateIndex.getGroup(existingTbl.getId());

        try {
            // Start with group already unstable (e.g. from a prior rebalance or alter).
            colocateIndex.markGroupUnstable(groupId, false);
            Assertions.assertTrue(colocateIndex.isGroupUnstable(groupId));

            new MockUp<ColocateTableIndex>() {
                @Mock
                public Set<GroupId> getAllGroupIds() {
                    java.util.LinkedHashSet<GroupId> ordered = new java.util.LinkedHashSet<>();
                    ordered.add(groupId);
                    return ordered;
                }
            };

            // Add incomingTbl right after t_existing's YieldableLock closes, right before
            // doMatchOneGroup returns / matchGroups attempts markGroupStableIfUnchanged.
            AtomicBoolean joinedAfterUnlock = new AtomicBoolean(false);
            new MockUp<YieldableLock>() {
                @Mock
                public void close(mockit.Invocation inv) {
                    inv.proceed();
                    if (joinedAfterUnlock.compareAndSet(false, true)) {
                        try {
                            colocateIndex.changeGroup(
                                    db.getId(), incomingTbl, null, "grp_post_unlock_join", null, false);
                            colocateIndex.markGroupUnstable(groupId, false);
                            incomingTbl.setColocateGroup("grp_post_unlock_join");
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }
                }
            };

            Deencapsulation.invoke(BALANCER, "matchGroups");

            Assertions.assertTrue(joinedAfterUnlock.get(),
                    "Incoming table must have joined right after YieldableLock.close()");
            Assertions.assertTrue(colocateIndex.isGroupUnstable(groupId),
                    "Already-unstable group must stay UNSTABLE when table joins right before markGroupStable");
        } finally {
            colocateIndex.removeTable(incomingTbl.getId(), incomingTbl, false);
            colocateIndex.removeTable(existingTbl.getId(), existingTbl, false);
        }
    }

    @Test
    public void testMatchGroupsUnwindsWhenStopRequestedAndLockInterruptClearedInterruptBit() throws Exception {
        starRocksAssert.withDatabase("db_demote_lock_intr").useDatabase("db_demote_lock_intr")
                .withTable("CREATE TABLE db_demote_lock_intr.t_demote_1(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_demote_1');")
                .withTable("CREATE TABLE db_demote_lock_intr.t_demote_2(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_demote_2');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_demote_lock_intr");
        OlapTable t1 = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_demote_1");
        OlapTable t2 = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_demote_2");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId group1 = colocateIndex.getGroup(t1.getId());
        GroupId group2 = colocateIndex.getGroup(t2.getId());

        ColocateTableBalancer localBalancer = Deencapsulation.newInstance(ColocateTableBalancer.class, 20000L);
        try {
            // Keep group2 healthy but marked unstable so scanning it would mark it stable.
            colocateIndex.markGroupUnstable(group2, false);
            Assertions.assertTrue(colocateIndex.isGroupUnstable(group2));

            Set<GroupId> scannedGroupIds = new java.util.HashSet<>();
            new MockUp<ColocateTableIndex>() {
                @Mock
                public Set<GroupId> getAllGroupIds() {
                    java.util.LinkedHashSet<GroupId> ordered = new java.util.LinkedHashSet<>();
                    ordered.add(group1);
                    ordered.add(group2);
                    return ordered;
                }

                @Mock
                public List<Long> getAllTableIds(mockit.Invocation inv, GroupId gid) {
                    scannedGroupIds.add(gid);
                    return inv.proceed(gid);
                }
            };

            // Simulate leader demotion interrupting LockManager.lock(): stopBestEffort() sets isStopRequested=true,
            // Object.wait() consumes the interrupt bit, LockManager throws LockInterruptException, and Locker
            // converts it to ErrorReportException without restoring Thread.currentThread().isInterrupted().
            new MockUp<YieldableLock>() {
                @Mock
                public YieldableLock lockTableWithIntensiveDbLock(mockit.Invocation inv,
                                                                  long dbId, long tableId, LockType lockType) {
                    if (tableId == t1.getId()) {
                        localBalancer.stopBestEffort();
                        Thread.interrupted();
                        throw ErrorReportException.report(ErrorCode.ERR_LOCK_ERROR, "");
                    }
                    return inv.proceed(dbId, tableId, lockType);
                }
            };

            Deencapsulation.invoke(localBalancer, "matchGroups");

            Assertions.assertFalse(Thread.currentThread().isInterrupted(),
                    "Interrupt bit was consumed by LockManager/Locker conversion");
            Assertions.assertTrue(localBalancer.isStopRequested());
            Assertions.assertFalse(scannedGroupIds.contains(group2),
                    "Stopped daemon must unwind immediately without scanning subsequent groups");
            Assertions.assertTrue(colocateIndex.isGroupUnstable(group2),
                    "Subsequent group must not be marked stable after demotion");
        } finally {
            Thread.interrupted();
            colocateIndex.removeTable(t1.getId(), t1, false);
            colocateIndex.removeTable(t2.getId(), t2, false);
        }
    }

    @Test
    public void testMatchGroupsUnwindsOnWrappedLockInterruptException() throws Exception {
        starRocksAssert.withDatabase("db_wrapped_lock_intr").useDatabase("db_wrapped_lock_intr")
                .withTable("CREATE TABLE db_wrapped_lock_intr.t_wrap_1(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_wrap_1');")
                .withTable("CREATE TABLE db_wrapped_lock_intr.t_wrap_2(id INT NOT NULL) " +
                        "distributed by hash(`id`) buckets 1 " +
                        "properties('replication_num' = '1', 'colocate_with' = 'grp_wrap_2');");

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        Database db = globalStateMgr.getLocalMetastore().getDb("db_wrapped_lock_intr");
        OlapTable t1 = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_wrap_1");
        OlapTable t2 = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getFullName(), "t_wrap_2");
        ColocateTableIndex colocateIndex = globalStateMgr.getColocateTableIndex();
        GroupId group1 = colocateIndex.getGroup(t1.getId());
        GroupId group2 = colocateIndex.getGroup(t2.getId());

        ColocateTableBalancer localBalancer = Deencapsulation.newInstance(ColocateTableBalancer.class, 20000L);
        try {
            colocateIndex.markGroupUnstable(group2, false);
            Set<GroupId> scannedGroupIds = new java.util.HashSet<>();
            new MockUp<ColocateTableIndex>() {
                @Mock
                public Set<GroupId> getAllGroupIds() {
                    java.util.LinkedHashSet<GroupId> ordered = new java.util.LinkedHashSet<>();
                    ordered.add(group1);
                    ordered.add(group2);
                    return ordered;
                }

                @Mock
                public List<Long> getAllTableIds(mockit.Invocation inv, GroupId gid) {
                    scannedGroupIds.add(gid);
                    return inv.proceed(gid);
                }
            };

            new MockUp<YieldableLock>() {
                @Mock
                public YieldableLock lockTableWithIntensiveDbLock(mockit.Invocation inv,
                                                                  long dbId, long tableId, LockType lockType) {
                    if (tableId == t1.getId()) {
                        throw new RuntimeException(new LockInterruptException(new InterruptedException("demoted")));
                    }
                    return inv.proceed(dbId, tableId, lockType);
                }
            };

            Deencapsulation.invoke(localBalancer, "matchGroups");

            Assertions.assertFalse(scannedGroupIds.contains(group2),
                    "Wrapped LockInterruptException must unwind matchGroups without scanning subsequent groups");
            Assertions.assertTrue(colocateIndex.isGroupUnstable(group2),
                    "Subsequent group must stay unstable after LockInterruptException unwind");
        } finally {
            colocateIndex.removeTable(t1.getId(), t1, false);
            colocateIndex.removeTable(t2.getId(), t2, false);
        }
    }
}
