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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/transaction/DatabaseTransactionMgrTest.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.transaction;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DataProperty;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.FakeEditLog;
import com.starrocks.catalog.FakeGlobalStateMgr;
import com.starrocks.catalog.GlobalStateMgrTestUtil;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndex.IndexState;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RandomDistributionInfo;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableProperty;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.StringUtils;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockTimeoutException;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.lake.compaction.CompactionMgr;
import com.starrocks.load.loadv2.ManualLoadTxnCommitAttachment;
import com.starrocks.load.routineload.KafkaProgress;
import com.starrocks.load.routineload.KafkaRoutineLoadJob;
import com.starrocks.load.routineload.KafkaTaskInfo;
import com.starrocks.load.routineload.RLTaskTxnCommitAttachment;
import com.starrocks.metric.Metric;
import com.starrocks.metric.MetricLabel;
import com.starrocks.metric.MetricRepo;
import com.starrocks.metric.PrometheusMetricVisitor;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.WALApplier;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.replication.ReplicationTxnCommitAttachment;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.OptimisticVersion;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.statistic.AnalyzeMgr;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TKafkaRLTaskProgress;
import com.starrocks.thrift.TLoadSourceType;
import com.starrocks.thrift.TPulsarRLTaskProgress;
import com.starrocks.thrift.TRLTaskTxnCommitAttachment;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.thrift.TStorageType;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

public class DatabaseTransactionMgrTest {

    private static FakeEditLog fakeEditLog;
    private static FakeGlobalStateMgr fakeGlobalStateMgr;
    private static FakeTransactionIDGenerator fakeTransactionIDGenerator;
    private static GlobalTransactionMgr masterTransMgr;
    private static GlobalTransactionMgr slaveTransMgr;
    private static GlobalStateMgr masterGlobalStateMgr;
    private static GlobalStateMgr slaveGlobalStateMgr;
    private static Map<String, Long> lableToTxnId;
    private static boolean origin_enable_metric_calculator_value;

    private static TransactionGraph transactionGraph = new TransactionGraph();

    private TransactionState.TxnCoordinator transactionSource =
            new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "localfe");

    @BeforeEach
    public void setUp() throws InstantiationException, IllegalAccessException, IllegalArgumentException,
            InvocationTargetException, NoSuchMethodException, SecurityException, StarRocksException {
        Config.label_keep_max_second = 10;
        fakeEditLog = new FakeEditLog();
        fakeGlobalStateMgr = new FakeGlobalStateMgr();
        fakeTransactionIDGenerator = new FakeTransactionIDGenerator();
        masterGlobalStateMgr = GlobalStateMgrTestUtil.createTestState();
        masterGlobalStateMgr.setFrontendNodeType(FrontendNodeType.LEADER);
        slaveGlobalStateMgr = GlobalStateMgrTestUtil.createTestState();

        origin_enable_metric_calculator_value = Config.enable_metric_calculator;
        Config.enable_metric_calculator = false;
        MetricRepo.init();

        masterTransMgr = masterGlobalStateMgr.getGlobalTransactionMgr();

        slaveTransMgr = slaveGlobalStateMgr.getGlobalTransactionMgr();

        lableToTxnId = addTransactionToTransactionMgr();
        // That helper ends on the follower after replaying; the tests below commit on the leader.
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
    }

    @AfterEach
    public void tearDown() {
        Config.enable_metric_calculator = origin_enable_metric_calculator_value;
    }

    private OlapTable hasDeleteTable() {
        return (OlapTable) masterGlobalStateMgr.getLocalMetastore().getTable(
                GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1);
    }

    private DatabaseTransactionMgr hasDeleteTxnMgr(boolean lake) throws AnalysisException {
        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return lake;
            }
        };
        return masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
    }

    private TransactionState hasDeleteTxn(long id, TransactionState.LoadJobSourceType source,
                                          TransactionStatus status, long version) {
        OlapTable table = hasDeleteTable();
        TransactionState txn = new TransactionState(GlobalStateMgrTestUtil.testDbId1, List.of(table.getId()), id,
                "has_delete_" + id, null, source, transactionSource, -1, 60_000);
        txn.setPrepareTime(System.currentTimeMillis());
        txn.setCommitTime(System.currentTimeMillis());
        if (status == TransactionStatus.VISIBLE) {
            txn.setFinishTime(System.currentTimeMillis());
        }
        txn.setTransactionStatus(status);
        txn.setFinishState(new TxnFinishState());
        addCommitInfo(txn, table.getId(), table.getPartition(GlobalStateMgrTestUtil.testPartition1)
                .getDefaultPhysicalPartition().getId(), version, System.currentTimeMillis());
        // Exercise the persisted transaction representation, with no DeleteJob callback registered.
        TransactionState restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(txn), TransactionState.class);
        assertEquals(source, restored.getSourceType());
        for (long callbackId : restored.getCallbackId()) {
            assertNull(masterTransMgr.getCallbackFactory().getCallback(callbackId));
        }
        return restored;
    }

    private static boolean hasDeletePlanAccepted(OlapTable table, long planStart) {
        // The actual final check used by createQueryPlanWithReTry, not a timestamp comparison in the test.
        return Deencapsulation.invoke(StatementPlanner.class, "checkOlapTableSchemaValid",
                Sets.newHashSet(table), planStart);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHasDeleteVisibleReplay(boolean lake) throws Exception {
        DatabaseTransactionMgr mgr = hasDeleteTxnMgr(lake);
        OlapTable table = hasDeleteTable();
        PhysicalPartition partition = table.getPartition(GlobalStateMgrTestUtil.testPartition1)
                .getDefaultPhysicalPartition();
        long base = partition.getVisibleVersion();
        long planStart = OptimisticVersion.generate();
        Assertions.assertFalse(table.hasDelete());
        mgr.replayUpsertTransactionState(hasDeleteTxn(91001, TransactionState.LoadJobSourceType.DELETE,
                TransactionStatus.VISIBLE, base + 1));
        assertTrue(table.hasDelete());
        assertEquals(base + 1, partition.getVisibleVersion());
        Assertions.assertFalse(hasDeletePlanAccepted(table, planStart));
        OlapTable image = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        assertTrue(image.hasDelete(), "the corrected flag survives a catalog image round trip");
        long invalidation = table.lastSchemaUpdateTime.get();
        mgr.replayUpsertTransactionState(hasDeleteTxn(91002, TransactionState.LoadJobSourceType.DELETE,
                TransactionStatus.VISIBLE, base + 2));
        assertTrue(table.hasDelete());
        assertEquals(invalidation, table.lastSchemaUpdateTime.get(), "only the first DELETE invalidates plans");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHasDeleteCommittedRecoveryAndAsyncFinish(boolean lake) throws Exception {
        DatabaseTransactionMgr mgr = hasDeleteTxnMgr(lake);
        OlapTable table = hasDeleteTable();
        PhysicalPartition partition = table.getPartition(GlobalStateMgrTestUtil.testPartition1)
                .getDefaultPhysicalPartition();
        long base = partition.getVisibleVersion();
        TransactionState committed = hasDeleteTxn(92001, TransactionState.LoadJobSourceType.DELETE,
                TransactionStatus.COMMITTED, base + 1);
        mgr.replayUpsertTransactionState(committed);
        Assertions.assertFalse(table.hasDelete());
        assertEquals(base, partition.getVisibleVersion());
        Assertions.assertFalse(new VisibleStateWaiter(committed).await(0, TimeUnit.MILLISECONDS));
        assertEquals(TransactionStatus.COMMITTED, committed.getTransactionStatus());
        // The client has stopped waiting. Publish completes without DeleteJob.commit/afterVisible.
        TransactionState visible = mgr.finishTransactionNew(committed, Sets.newHashSet());
        assertEquals(TransactionStatus.VISIBLE, visible.getTransactionStatus());
        assertTrue(table.hasDelete());
        assertEquals(base + 1, partition.getVisibleVersion());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHasDeleteOtherSourcesAndAbort(boolean lake) throws Exception {
        DatabaseTransactionMgr mgr = hasDeleteTxnMgr(lake);
        OlapTable table = hasDeleteTable();
        PhysicalPartition partition = table.getPartition(GlobalStateMgrTestUtil.testPartition1)
                .getDefaultPhysicalPartition();
        long base = partition.getVisibleVersion();
        long invalidation = table.lastSchemaUpdateTime.get();
        mgr.replayUpsertTransactionState(hasDeleteTxn(93001, TransactionState.LoadJobSourceType.DELETE,
                TransactionStatus.ABORTED, base + 1));
        Assertions.assertFalse(table.hasDelete());
        assertEquals(base, partition.getVisibleVersion());
        mgr.replayUpsertTransactionState(hasDeleteTxn(93002, TransactionState.LoadJobSourceType.FRONTEND,
                TransactionStatus.VISIBLE, base + 1));
        Assertions.assertFalse(table.hasDelete());
        assertEquals(invalidation, table.lastSchemaUpdateTime.get());
        if (lake) {
            mgr.replayUpsertTransactionState(hasDeleteTxn(93003, TransactionState.LoadJobSourceType.LAKE_COMPACTION,
                    TransactionStatus.VISIBLE, base + 2));
            Assertions.assertFalse(table.hasDelete());
            assertEquals(invalidation, table.lastSchemaUpdateTime.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHasDeleteConcurrentPlanInvalidation(boolean lake) throws Exception {
        DatabaseTransactionMgr mgr = hasDeleteTxnMgr(lake);
        OlapTable table = hasDeleteTable();
        PhysicalPartition partition = table.getPartition(GlobalStateMgrTestUtil.testPartition1)
                .getDefaultPhysicalPartition();
        long base = partition.getVisibleVersion();
        TransactionState committed = hasDeleteTxn(94001, TransactionState.LoadJobSourceType.DELETE,
                TransactionStatus.COMMITTED, base + 1);
        mgr.replayUpsertTransactionState(committed);
        long planStart = OptimisticVersion.generate();
        OlapTable snapshot = new OlapTable();
        Locker locker = new Locker();
        locker.lockTableWithIntensiveDbLock(committed.getDbId(), table.getId(), LockType.READ);
        try {
            table.copyOnlyForQuery(snapshot);
        } finally {
            locker.unLockTableWithIntensiveDbLock(committed.getDbId(), table.getId(), LockType.READ);
        }
        PhysicalPartition shared = snapshot.getPhysicalPartition(partition.getId());
        Assertions.assertSame(partition, shared);
        Assertions.assertFalse(snapshot.hasDelete());
        assertTrue(hasDeletePlanAccepted(table, planStart));
        CountDownLatch flagSet = new CountDownLatch(1);
        CountDownLatch allowInvalidate = new CountDownLatch(1);
        CountDownLatch beforePublish = new CountDownLatch(1);
        CountDownLatch allowPublish = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        new MockUp<TableProperty>() {
            @Mock
            public void setHasDelete(Invocation invocation, boolean hasDelete) throws InterruptedException {
                invocation.proceed(hasDelete);
                flagSet.countDown();
                assertTrue(allowInvalidate.await(10, TimeUnit.SECONDS));
            }
        };
        // Both OLAP and lake ultimately invoke this publication method.
        new MockUp<PhysicalPartition>() {
            @Mock
            public void setVisibleVersion(Invocation invocation, long version, long time) throws InterruptedException {
                assertTrue(table.hasDelete());
                Assertions.assertFalse(hasDeletePlanAccepted(table, planStart),
                        "old plans must be invalid before the DELETE version is published");
                beforePublish.countDown();
                assertTrue(allowPublish.await(10, TimeUnit.SECONDS));
                invocation.proceed(version, time);
            }
        };
        Thread publisher = new Thread(() -> {
            try {
                mgr.finishTransactionNew(committed, Sets.newHashSet());
            } catch (Throwable t) {
                failure.set(t);
            }
        }, "has-delete-publisher");
        publisher.start();
        try {
            assertTrue(flagSet.await(10, TimeUnit.SECONDS));
            assertTrue(table.hasDelete());
            Assertions.assertFalse(snapshot.hasDelete());
            assertEquals(base, shared.getVisibleVersion(), "flag mutation cannot publish the DELETE version");
            assertTrue(hasDeletePlanAccepted(table, planStart), "invalidation follows flag mutation");
            allowInvalidate.countDown();
            assertTrue(beforePublish.await(10, TimeUnit.SECONDS));
            assertEquals(base, shared.getVisibleVersion());
            Assertions.assertFalse(hasDeletePlanAccepted(table, planStart));
        } finally {
            allowInvalidate.countDown();
            allowPublish.countDown();
            publisher.join(10_000);
        }
        Assertions.assertFalse(publisher.isAlive());
        assertNull(failure.get());
        // Model a stale planner building scan ranges after publication, then doing its final validation.
        Assertions.assertFalse(snapshot.hasDelete());
        assertEquals(base + 1, shared.getVisibleVersion());
        Assertions.assertFalse(hasDeletePlanAccepted(table, planStart), "the stale plan must be retried");
        long retryStart = OptimisticVersion.generate();
        locker.lockTableWithIntensiveDbLock(committed.getDbId(), table.getId(), LockType.READ);
        try {
            table.copyOnlyForQuery(snapshot);
        } finally {
            locker.unLockTableWithIntensiveDbLock(committed.getDbId(), table.getId(), LockType.READ);
        }
        assertTrue(snapshot.hasDelete());
        assertEquals(base + 1, snapshot.getPhysicalPartition(partition.getId()).getVisibleVersion());
        assertTrue(hasDeletePlanAccepted(table, retryStart), "the refreshed plan is accepted");
    }

    @Test
    public void testHasDeleteBatchPublishesOnlyFinalVersion() throws Exception {
        DatabaseTransactionMgr mgr = hasDeleteTxnMgr(true);
        OlapTable table = hasDeleteTable();
        PhysicalPartition partition = table.getPartition(GlobalStateMgrTestUtil.testPartition1)
                .getDefaultPhysicalPartition();
        long base = partition.getVisibleVersion();
        long planStart = OptimisticVersion.generate();
        TransactionState before = hasDeleteTxn(95001, TransactionState.LoadJobSourceType.FRONTEND,
                TransactionStatus.VISIBLE, base + 1);
        TransactionState delete = hasDeleteTxn(95002, TransactionState.LoadJobSourceType.DELETE,
                TransactionStatus.VISIBLE, base + 2);
        TransactionState after = hasDeleteTxn(95003, TransactionState.LoadJobSourceType.FRONTEND,
                TransactionStatus.VISIBLE, base + 3);
        AtomicInteger publishes = new AtomicInteger();
        new MockUp<PhysicalPartition>() {
            @Mock
            public void setVisibleVersion(Invocation invocation, long version, long time) {
                assertEquals(base + 3, version, "no intermediate version may escape the batch");
                assertTrue(table.hasDelete());
                Assertions.assertFalse(hasDeletePlanAccepted(table, planStart));
                publishes.incrementAndGet();
                invocation.proceed(version, time);
            }
        };
        mgr.replayUpsertTransactionStateBatch(new TransactionStateBatch(List.of(before, delete, after)));
        assertEquals(1, publishes.get());
        assertEquals(base + 3, partition.getVisibleVersion());
        assertTrue(table.hasDelete());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHasDeleteReplayDroppedObjects(boolean lake) throws Exception {
        DatabaseTransactionMgr mgr = hasDeleteTxnMgr(lake);
        OlapTable table = hasDeleteTable();
        PhysicalPartition partition = table.getPartition(GlobalStateMgrTestUtil.testPartition1)
                .getDefaultPhysicalPartition();
        long base = partition.getVisibleVersion();
        TransactionState droppedTable = hasDeleteTxn(96001, TransactionState.LoadJobSourceType.DELETE,
                TransactionStatus.VISIBLE, base + 1);
        droppedTable.getIdToTableCommitInfos().clear();
        addCommitInfo(droppedTable, -100L, partition.getId(), base + 1, System.currentTimeMillis());
        mgr.replayUpsertTransactionState(droppedTable);
        Assertions.assertFalse(table.hasDelete());
        TransactionState droppedPartition = hasDeleteTxn(96002, TransactionState.LoadJobSourceType.DELETE,
                TransactionStatus.VISIBLE, base + 1);
        droppedPartition.getTableCommitInfo(table.getId()).getIdToPartitionCommitInfo().clear();
        addCommitInfo(droppedPartition, table.getId(), -100L, base + 1, System.currentTimeMillis());
        mgr.replayUpsertTransactionState(droppedPartition);
        assertTrue(table.hasDelete());
        assertEquals(base, partition.getVisibleVersion());
    }

    @Test
    public void testHasDeleteLegacySetterInvalidatesPlan() {
        OlapTable table = hasDeleteTable();
        long planStart = OptimisticVersion.generate();
        OlapTable snapshot = new OlapTable();
        // Under the read lock, as the planner copies a published table.
        try (AutoCloseableLock ignored = new AutoCloseableLock(GlobalStateMgrTestUtil.testDbId1, table.getId(),
                LockType.READ)) {
            table.copyOnlyForQuery(snapshot);
        }
        table.setHasDelete();
        Assertions.assertFalse(snapshot.hasDelete());
        assertTrue(table.hasDelete());
        Assertions.assertFalse(hasDeletePlanAccepted(table, planStart));
        long invalidation = table.lastSchemaUpdateTime.get();
        table.setHasDelete();
        assertEquals(invalidation, table.lastSchemaUpdateTime.get());
    }

    public void prepareCommittedTransaction() throws StarRocksException {
        long transactionId1 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable10,
                        transactionSource,
                        TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

        // commit a transaction
        TabletCommitInfo tabletCommitInfo1 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1,
                GlobalStateMgrTestUtil.testBackendId1);
        TabletCommitInfo tabletCommitInfo2 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1,
                GlobalStateMgrTestUtil.testBackendId2);
        TabletCommitInfo tabletCommitInfo3 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1,
                GlobalStateMgrTestUtil.testBackendId3);
        List<TabletCommitInfo> transTablets = Lists.newArrayList();
        transTablets.add(tabletCommitInfo1);
        transTablets.add(tabletCommitInfo2);
        transTablets.add(tabletCommitInfo3);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId1, transTablets,
                Lists.newArrayList(), null);
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        assertEquals(TransactionStatus.COMMITTED, masterDbTransMgr.getTxnState(transactionId1).getStatus());
        lableToTxnId.put(GlobalStateMgrTestUtil.testTxnLable10, transactionId1);

    }

    public Map<String, Long> addTransactionToTransactionMgr() throws StarRocksException {
        TransactionIdGenerator idGenerator = masterTransMgr.getTransactionIDGenerator();
        Assertions.assertEquals(idGenerator.peekNextTransactionId(), masterTransMgr.getMinActiveTxnId());
        Assertions.assertEquals(idGenerator.peekNextTransactionId(), masterTransMgr.getMinActiveCompactionTxnId());

        Map<String, Long> lableToTxnId = Maps.newHashMap();
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long transactionId1 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable1,
                        transactionSource,
                        TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

        Assertions.assertEquals(transactionId1, masterTransMgr.getMinActiveTxnId());
        Assertions.assertEquals(idGenerator.peekNextTransactionId(), masterTransMgr.getMinActiveCompactionTxnId());

        // commit a transaction
        List<TabletCommitInfo> transTablets = buildTabletCommitInfoList();
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId1, transTablets,
                Lists.newArrayList(), null);
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        assertEquals(TransactionStatus.COMMITTED, masterDbTransMgr.getTxnState(transactionId1).getStatus());

        Assertions.assertEquals(transactionId1, masterTransMgr.getMinActiveTxnId());
        Assertions.assertEquals(idGenerator.peekNextTransactionId(), masterTransMgr.getMinActiveCompactionTxnId());

        masterTransMgr.finishTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId1, null);
        lableToTxnId.put(GlobalStateMgrTestUtil.testTxnLable1, transactionId1);

        Assertions.assertEquals(idGenerator.peekNextTransactionId(), masterTransMgr.getMinActiveTxnId());
        Assertions.assertEquals(idGenerator.peekNextTransactionId(), masterTransMgr.getMinActiveCompactionTxnId());

        TransactionState.TxnCoordinator beTransactionSource =
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.BE, "be1");
        TransactionState.TxnCoordinator feTransactionSource =
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "fe1");
        long transactionId2 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable2,
                        beTransactionSource,
                        TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK,
                        Config.stream_load_default_timeout_second);
        long transactionId3 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable3,
                        beTransactionSource,
                        TransactionState.LoadJobSourceType.BACKEND_STREAMING,
                        Config.stream_load_default_timeout_second);
        long transactionId4 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable4,
                        beTransactionSource,
                        TransactionState.LoadJobSourceType.BACKEND_STREAMING,
                        Config.stream_load_default_timeout_second);
        long transactionId5 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable5,
                        feTransactionSource,
                        TransactionState.LoadJobSourceType.BACKEND_STREAMING,
                        Config.max_load_timeout_second);
        // for test batch
        long transactionId6 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable6,
                        beTransactionSource,
                        TransactionState.LoadJobSourceType.BACKEND_STREAMING,
                        Config.stream_load_default_timeout_second);
        long transactionId7 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable7,
                        beTransactionSource,
                        TransactionState.LoadJobSourceType.BACKEND_STREAMING,
                        Config.stream_load_default_timeout_second);
        long transactionId8 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable8,
                        beTransactionSource,
                        TransactionState.LoadJobSourceType.BACKEND_STREAMING,
                        Config.stream_load_default_timeout_second);


        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId6, transTablets,
                Lists.newArrayList(), null);
        assertEquals(TransactionStatus.COMMITTED, masterDbTransMgr.getTxnState(transactionId6).getStatus());
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId7, transTablets,
                Lists.newArrayList(), null);
        assertEquals(TransactionStatus.COMMITTED, masterDbTransMgr.getTxnState(transactionId7).getStatus());
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId8, transTablets,
                Lists.newArrayList(), null);
        assertEquals(TransactionStatus.COMMITTED, masterDbTransMgr.getTxnState(transactionId8).getStatus());

        lableToTxnId.put(GlobalStateMgrTestUtil.testTxnLable2, transactionId2);
        lableToTxnId.put(GlobalStateMgrTestUtil.testTxnLable3, transactionId3);
        lableToTxnId.put(GlobalStateMgrTestUtil.testTxnLable4, transactionId4);
        lableToTxnId.put(GlobalStateMgrTestUtil.testTxnLable5, transactionId5);

        lableToTxnId.put(GlobalStateMgrTestUtil.testTxnLable6, transactionId6);
        lableToTxnId.put(GlobalStateMgrTestUtil.testTxnLable7, transactionId7);
        lableToTxnId.put(GlobalStateMgrTestUtil.testTxnLable8, transactionId8);

        Assertions.assertEquals(transactionId2, masterTransMgr.getMinActiveTxnId());

        transactionGraph.add(transactionId6, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1));
        transactionGraph.add(transactionId7, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1));
        transactionGraph.add(transactionId8, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1));

        Deencapsulation.setField(masterDbTransMgr, "transactionGraph", transactionGraph);

        TransactionState transactionState1 = fakeEditLog.getTransaction(transactionId1);

        FakeGlobalStateMgr.setGlobalStateMgr(slaveGlobalStateMgr);
        slaveTransMgr.replayUpsertTransactionState(transactionState1);
        return lableToTxnId;
    }

    private List<TabletCommitInfo> buildTabletCommitInfoList() {
        return buildTabletCommitInfoList(GlobalStateMgrTestUtil.testTabletId1);
    }

    private List<TabletCommitInfo> buildTabletCommitInfoList(long tabletId) {
        TabletCommitInfo tabletCommitInfo1 = new TabletCommitInfo(tabletId,
                GlobalStateMgrTestUtil.testBackendId1);
        TabletCommitInfo tabletCommitInfo2 = new TabletCommitInfo(tabletId,
                GlobalStateMgrTestUtil.testBackendId2);
        TabletCommitInfo tabletCommitInfo3 = new TabletCommitInfo(tabletId,
                GlobalStateMgrTestUtil.testBackendId3);
        List<TabletCommitInfo> transTablets = Lists.newArrayList();
        transTablets.add(tabletCommitInfo1);
        transTablets.add(tabletCommitInfo2);
        transTablets.add(tabletCommitInfo3);
        return transTablets;
    }

    @Test
    public void testInternalOnePhasePreparePreservesOriginalDeadline() throws StarRocksException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long transactionId = masterTransMgr.beginTransaction(
                GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                "test_internal_one_phase_deadline",
                transactionSource,
                TransactionState.LoadJobSourceType.FRONTEND,
                Config.stream_load_default_timeout_second);
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        TransactionState transactionState = masterDbTransMgr.getTransactionState(transactionId);
        long originalDeadlineMs = transactionState.getPrepareTime() + transactionState.getTimeoutMs();

        Locker locker = new Locker();
        locker.lockTableWithIntensiveDbLock(
                GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1, LockType.WRITE);
        try {
            masterDbTransMgr.prepareTransaction(
                    transactionId, TransactionState.DEFAULT_PREPARED_TIMEOUT_MS,
                    buildTabletCommitInfoList(), Lists.newArrayList(), null,
                    TransactionState.TxnPrepareMode.INTERNAL_ONE_PHASE);
        } finally {
            locker.unLockTableWithIntensiveDbLock(
                    GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1, LockType.WRITE);
        }

        transactionState = masterDbTransMgr.getTransactionState(transactionId);
        assertEquals(TransactionStatus.PREPARED, transactionState.getTransactionStatus());
        assertEquals(originalDeadlineMs, transactionState.getTimeoutDeadlineMs());
    }

    @Test
    public void getLakeCompactionActiveTxnListTest() throws StarRocksException {
        TransactionState.TxnCoordinator feTransactionSource =
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "fe1");
        long committedCompactionTransactionId = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLableCompaction1,
                        feTransactionSource,
                        TransactionState.LoadJobSourceType.LAKE_COMPACTION,
                        Config.lake_compaction_default_timeout_second);

        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        List<TabletCommitInfo> transTablets = buildTabletCommitInfoList();
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, committedCompactionTransactionId, transTablets,
                Lists.newArrayList(), null);
        assertEquals(TransactionStatus.COMMITTED, masterDbTransMgr.getTxnState(committedCompactionTransactionId).getStatus());

        long preparedCompactionTransactionId = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLableCompaction2,
                        feTransactionSource,
                        TransactionState.LoadJobSourceType.LAKE_COMPACTION,
                        Config.lake_compaction_default_timeout_second);

        Map<Long, Long> compactionActiveTxnMap = masterDbTransMgr.getLakeCompactionActiveTxnMap();
        Assertions.assertEquals(2, compactionActiveTxnMap.size());
        Assertions.assertTrue(compactionActiveTxnMap.containsKey(committedCompactionTransactionId));
        Assertions.assertTrue(compactionActiveTxnMap.containsKey(preparedCompactionTransactionId));

        // global transaction stats check
        Map<Long, Long> globalCompactionActiveTxnMap = masterTransMgr.getLakeCompactionActiveTxnStats();
        Assertions.assertEquals(2, globalCompactionActiveTxnMap.size());
        Assertions.assertTrue(globalCompactionActiveTxnMap.containsKey(committedCompactionTransactionId));
        Assertions.assertTrue(globalCompactionActiveTxnMap.containsKey(preparedCompactionTransactionId));
    }

    @Test
    public void testLakeCompactionTxnRemovesStartupMapOnVisible() throws StarRocksException {
        // Use the real GlobalStateMgr in tests so that GlobalStateMgr.getCurrentState() works as expected.
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        CompactionMgr compactionMgr = masterGlobalStateMgr.getCompactionMgr();
        @SuppressWarnings("unchecked")
        Map<Long, Long> startupActiveMap =
                Deencapsulation.getField(compactionMgr, "remainedActiveCompactionTxnWhenStart");
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);

        TransactionState.TxnCoordinator feTransactionSource =
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "fe1");
        long tableId = GlobalStateMgrTestUtil.testTableId1;
        long txnId = 123456L;
        TransactionState txnState = new TransactionState(
                GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(tableId),
                txnId,
                "test_lake_compaction_txn_single",
                null,
                TransactionState.LoadJobSourceType.LAKE_COMPACTION,
                feTransactionSource,
                -1L,
                Config.lake_compaction_default_timeout_second * 1000L);

        // Register txn as running in db transaction manager.
        Deencapsulation.invoke(masterDbTransMgr, "unprotectUpsertTransactionState", txnState);

        // Simulate that this txn was active when FE restarted.
        startupActiveMap.put(txnId, tableId);
        Assertions.assertTrue(startupActiveMap.containsKey(txnId));

        // Simulate the txn becoming VISIBLE and being replayed/applied.
        txnState.setTransactionStatus(TransactionStatus.VISIBLE);
        Deencapsulation.invoke(masterDbTransMgr, "unprotectUpsertTransactionState", txnState);

        // The startup active compaction map should be cleaned for this lake compaction txn.
        Assertions.assertFalse(startupActiveMap.containsKey(txnId));
    }

    @Test
    public void testNormal() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        assertEquals(8, masterDbTransMgr.getTransactionNum());
        assertEquals(6, masterDbTransMgr.getRunningTxnNums());
        assertEquals(1, masterDbTransMgr.getRunningRoutineLoadTxnNums());
        assertEquals(1, masterDbTransMgr.getFinishedTxnNums());
        DatabaseTransactionMgr slaveDbTransMgr =
                slaveTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        assertEquals(1, slaveDbTransMgr.getTransactionNum());
        assertEquals(1, slaveDbTransMgr.getFinishedTxnNums());

        assertEquals(1, masterDbTransMgr.unprotectedGetTxnIdsByLabel(GlobalStateMgrTestUtil.testTxnLable1).size());
        assertEquals(1, masterDbTransMgr.unprotectedGetTxnIdsByLabel(GlobalStateMgrTestUtil.testTxnLable2).size());
        assertEquals(1, masterDbTransMgr.unprotectedGetTxnIdsByLabel(GlobalStateMgrTestUtil.testTxnLable3).size());
        assertEquals(1, masterDbTransMgr.unprotectedGetTxnIdsByLabel(GlobalStateMgrTestUtil.testTxnLable4).size());

        Long txnId1 =
                masterDbTransMgr.unprotectedGetTxnIdsByLabel(GlobalStateMgrTestUtil.testTxnLable1).iterator().next();
        assertEquals(txnId1, lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1));
        TransactionState transactionState1 =
                masterDbTransMgr.getTransactionState(lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1));
        assertEquals(txnId1.longValue(), transactionState1.getTransactionId());
        assertEquals(TransactionStatus.VISIBLE, transactionState1.getTransactionStatus());
        assertEquals(TransactionStatus.VISIBLE, masterDbTransMgr.getTxnState(txnId1.longValue()).getStatus());

        Long txnId2 =
                masterDbTransMgr.unprotectedGetTxnIdsByLabel(GlobalStateMgrTestUtil.testTxnLable2).iterator().next();
        assertEquals(txnId2, lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable2));
        TransactionState transactionState2 = masterDbTransMgr.getTransactionState(txnId2);
        assertEquals(txnId2.longValue(), transactionState2.getTransactionId());
        assertEquals(TransactionStatus.PREPARE, transactionState2.getTransactionStatus());
        assertEquals(TransactionStatus.PREPARE, masterDbTransMgr.getTxnState(txnId2.longValue()).getStatus());

        assertEquals(TransactionStatus.UNKNOWN, masterDbTransMgr.getTxnState(12134).getStatus());
    }

    @Test
    public void testEmptyShadowRewriteTxnCommitsWithoutNoRowsError() throws StarRocksException {
        // Regression: an empty-partition range rewrite produces zero rows, but its SHADOW_REWRITE txn must
        // still commit so the flip can anchor an empty op_schema_change@W on that partition. With
        // empty_load_as_error on (the default), the empty-load guard must exempt SHADOW_REWRITE just as it
        // exempts INSERT_STREAMING; otherwise the commit aborts with ERR_NO_ROWS_IMPORTED and cancels the
        // whole schema change.
        boolean savedEmptyLoadAsError = Config.empty_load_as_error;
        Config.empty_load_as_error = true;
        try {
            DatabaseTransactionMgr masterDbTransMgr =
                    masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);

            // Control: a non-exempt (FRONTEND) txn committing with no tablets DOES hit the guard, proving
            // empty_load_as_error is in effect for this fixture.
            long frontendTxnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                    Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                    "empty_frontend_label", transactionSource,
                    TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
            assertThrows(TransactionCommitFailedException.class, () ->
                    masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, frontendTxnId,
                            Lists.newArrayList(), Lists.newArrayList(), null));

            // A SHADOW_REWRITE txn committing with no tablets must NOT throw and must reach COMMITTED.
            long shadowTxnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                    Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                    "empty_shadow_rewrite_label", transactionSource,
                    TransactionState.LoadJobSourceType.SHADOW_REWRITE, Config.stream_load_default_timeout_second);
            masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, shadowTxnId,
                    Lists.newArrayList(), Lists.newArrayList(), null);
            assertEquals(TransactionStatus.COMMITTED, masterDbTransMgr.getTxnState(shadowTxnId).getStatus());
        } finally {
            Config.empty_load_as_error = savedEmptyLoadAsError;
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 10})
    public void testEmptyKafkaRoutineLoadTxnCommitsAndBecomesVisible(long unselectedRows) throws StarRocksException {
        boolean savedEmptyLoadAsError = Config.empty_load_as_error;
        Config.empty_load_as_error = true;
        try {
            DatabaseTransactionMgr masterDbTransMgr =
                    masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
            long jobId = 20000;
            KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(jobId, "empty_kafka_job",
                    GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1, "broker:9092", "topic");
            masterTransMgr.getCallbackFactory().addCallback(job);
            long txnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                    Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), "empty_kafka_label", null,
                    transactionSource, TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK, jobId,
                    Config.stream_load_default_timeout_second);
            UUID taskId = UUID.randomUUID();
            KafkaTaskInfo task = new KafkaTaskInfo(taskId, job, 10000, 0, Map.of(0, 100L), 60000);
            Deencapsulation.setField(task, "txnId", txnId);
            Deencapsulation.setField(job, "routineLoadTaskInfoList", Lists.newArrayList(task));
            RLTaskTxnCommitAttachment attachment = new RLTaskTxnCommitAttachment(
                    emptyKafkaRoutineLoadAttachment(jobId, taskId, unselectedRows));

            // Both WHERE-only filtering and a control-record-only batch must commit their consumed positions.
            masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, txnId,
                    Lists.newArrayList(), Lists.newArrayList(), attachment);
            assertEquals(TransactionStatus.COMMITTED, masterDbTransMgr.getTxnState(txnId).getStatus());
            assertEquals(110L, ((KafkaProgress) job.getProgress()).getOffsetByPartition(0));
            masterDbTransMgr.finishTransaction(txnId, Sets.newHashSet(), 0);
            assertEquals(TransactionStatus.VISIBLE, masterDbTransMgr.getTxnState(txnId).getStatus());
        } finally {
            Config.empty_load_as_error = savedEmptyLoadAsError;
        }
    }

    private static TRLTaskTxnCommitAttachment emptyKafkaRoutineLoadAttachment(long jobId, UUID taskId,
                                                                              long unselectedRows) {
        TKafkaRLTaskProgress progress = new TKafkaRLTaskProgress();
        progress.setPartitionCmtOffset(Map.of(0, 109L));
        progress.setPartitionCmtOffsetTimestamp(Map.of(0, 1000L));
        TRLTaskTxnCommitAttachment attachment = new TRLTaskTxnCommitAttachment();
        attachment.setJobId(jobId);
        attachment.setId(new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits()));
        attachment.setLoadSourceType(TLoadSourceType.KAFKA);
        attachment.setKafkaRLTaskProgress(progress);
        attachment.setUnselectedRows(unselectedRows);
        return attachment;
    }

    @ParameterizedTest
    @ValueSource(strings = {"BACKEND_STREAMING", "BATCH_LOAD_JOB", "FRONTEND"})
    public void testEmptyNonRoutineLoadTxnStillRejected(String sourceName) throws StarRocksException {
        boolean savedEmptyLoadAsError = Config.empty_load_as_error;
        Config.empty_load_as_error = true;
        try {
            long txnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                    Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), "empty_non_routine_label", transactionSource,
                    TransactionState.LoadJobSourceType.valueOf(sourceName), Config.stream_load_default_timeout_second);
            RLTaskTxnCommitAttachment attachment = new RLTaskTxnCommitAttachment(
                    emptyKafkaRoutineLoadAttachment(20000, UUID.randomUUID(), 0));
            TransactionCommitFailedException exception = assertThrows(TransactionCommitFailedException.class, () ->
                    masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, txnId,
                            Lists.newArrayList(), Lists.newArrayList(), attachment));
            assertThat(exception.getMessage(), containsString("No rows were imported from upstream"));
        } finally {
            Config.empty_load_as_error = savedEmptyLoadAsError;
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing_attachment", "manual_attachment", "missing_progress", "pulsar",
            "non_retryable", "loaded_rows"})
    public void testEmptyRoutineLoadTxnRequiresSuccessfulKafkaProgress(String condition) throws StarRocksException {
        boolean savedEmptyLoadAsError = Config.empty_load_as_error;
        Config.empty_load_as_error = true;
        try {
            long txnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                    Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), "empty_routine_invalid_label", transactionSource,
                    TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK, Config.stream_load_default_timeout_second);
            TRLTaskTxnCommitAttachment thriftAttachment = emptyKafkaRoutineLoadAttachment(20000, UUID.randomUUID(), 0);
            TxnCommitAttachment attachment;
            switch (condition) {
                case "missing_attachment":
                    attachment = null;
                    break;
                case "manual_attachment":
                    attachment = new ManualLoadTxnCommitAttachment();
                    break;
                case "missing_progress":
                    attachment = new RLTaskTxnCommitAttachment();
                    break;
                case "pulsar":
                    thriftAttachment.setLoadSourceType(TLoadSourceType.PULSAR);
                    thriftAttachment.setPulsarRLTaskProgress(new TPulsarRLTaskProgress());
                    attachment = new RLTaskTxnCommitAttachment(thriftAttachment);
                    break;
                case "non_retryable":
                    thriftAttachment.setNonRetryable(true);
                    attachment = new RLTaskTxnCommitAttachment(thriftAttachment);
                    break;
                case "loaded_rows":
                    thriftAttachment.setLoadedRows(1);
                    attachment = new RLTaskTxnCommitAttachment(thriftAttachment);
                    break;
                default:
                    throw new AssertionError(condition);
            }
            TransactionCommitFailedException exception = assertThrows(TransactionCommitFailedException.class, () ->
                    masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, txnId,
                            Lists.newArrayList(), Lists.newArrayList(), attachment));
            assertThat(exception.getMessage(), containsString("No rows were imported from upstream"));
        } finally {
            Config.empty_load_as_error = savedEmptyLoadAsError;
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testEmptyKafkaRoutineLoadTxnStillRequiresActiveTask(boolean registerJob) throws StarRocksException {
        boolean savedEmptyLoadAsError = Config.empty_load_as_error;
        Config.empty_load_as_error = true;
        try {
            long jobId = 20000;
            KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(jobId, "empty_kafka_inactive_job",
                    GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1, "broker:9092", "topic");
            if (registerJob) {
                masterTransMgr.getCallbackFactory().addCallback(job);
            }
            long txnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                    Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), "empty_kafka_inactive_label", null,
                    transactionSource, TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK, jobId,
                    Config.stream_load_default_timeout_second);
            RLTaskTxnCommitAttachment attachment = new RLTaskTxnCommitAttachment(
                    emptyKafkaRoutineLoadAttachment(jobId, UUID.randomUUID(), 0));
            assertThrows(TransactionException.class, () ->
                    masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, txnId,
                            Lists.newArrayList(), Lists.newArrayList(), attachment));
            assertEquals(TransactionStatus.PREPARED,
                    masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1)
                            .getTxnState(txnId).getStatus());
            assertFalse(((KafkaProgress) job.getProgress()).hasPartition());
        } finally {
            Config.empty_load_as_error = savedEmptyLoadAsError;
        }
    }

    @Test
    public void testAbortTransactionWithAttachment() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId1 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);
        Throwable exception = assertThrows(StarRocksException.class, () -> {
            TxnCommitAttachment txnCommitAttachment = new RLTaskTxnCommitAttachment();
            masterDbTransMgr.abortTransaction(txnId1, "test abort transaction", txnCommitAttachment);
        });
        assertThat(exception.getMessage(), containsString("transaction not found"));
    }

    @Test
    public void testAbortTransaction() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);

        long txnId2 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable2);
        masterDbTransMgr.abortTransaction(txnId2, "test abort transaction", null);
        assertEquals(6, masterDbTransMgr.getRunningTxnNums());
        assertEquals(0, masterDbTransMgr.getRunningRoutineLoadTxnNums());
        assertEquals(2, masterDbTransMgr.getFinishedTxnNums());
        assertEquals(8, masterDbTransMgr.getTransactionNum());
        assertEquals(TransactionStatus.ABORTED, masterDbTransMgr.getTxnState(txnId2).getStatus());

        long txnId3 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable3);
        masterDbTransMgr.abortTransaction(txnId3, "test abort transaction", null);
        assertEquals(5, masterDbTransMgr.getRunningTxnNums());
        assertEquals(0, masterDbTransMgr.getRunningRoutineLoadTxnNums());
        assertEquals(3, masterDbTransMgr.getFinishedTxnNums());
        assertEquals(8, masterDbTransMgr.getTransactionNum());
        assertEquals(TransactionStatus.ABORTED, masterDbTransMgr.getTxnState(txnId3).getStatus());
    }

    @Test
    public void testFinishTransactionTableRemove() throws StarRocksException {
        prepareCommittedTransaction();
        new MockUp<Database>() {
            @Mock
            public Table getTable(long tableId) {
                return null;
            }
        };

        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);

        long txnId = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable10);
        masterDbTransMgr.finishTransaction(txnId, null, 0);
        assertEquals(TransactionStatus.VISIBLE, masterDbTransMgr.getTxnState(txnId).getStatus());
    }


    @Test
    public void testFinishTransactionPartitionRemove() throws StarRocksException {
        prepareCommittedTransaction();
        new MockUp<OlapTable>() {
            @Mock
            public PhysicalPartition getPhysicalPartition(long partitionId) {
                return null;
            }
        };

        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);

        long txnId = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable10);
        masterDbTransMgr.finishTransaction(txnId, null, 0);
        assertEquals(TransactionStatus.VISIBLE, masterDbTransMgr.getTxnState(txnId).getStatus());
    }

    @Test
    public void getMaxCommittedTxnPendingPublishMsTest() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);

        // setUp() seeds several committed transactions; the metric reports the pending-publish time of the oldest one.
        // getCommittedTxnList() is sorted ascending by commit time, so the first entry is the oldest.
        List<TransactionState> committedTxns = masterDbTransMgr.getCommittedTxnList();
        Assertions.assertFalse(committedTxns.isEmpty());
        long oldestCommitTime = committedTxns.get(0).getCommitTime();

        // pending-publish time is measured from the oldest commit time; use a fixed "now" for a deterministic assertion
        assertEquals(5000L, masterDbTransMgr.getMaxCommittedTxnPendingPublishMs(oldestCommitTime + 5000L));
        // a "now" earlier than the commit time must be clamped to 0, never negative
        assertEquals(0L, masterDbTransMgr.getMaxCommittedTxnPendingPublishMs(oldestCommitTime - 1000L));

        // once every committed transaction becomes visible, nothing is sitting in committed status
        for (TransactionState txn : committedTxns) {
            masterDbTransMgr.finishTransaction(txn.getTransactionId(), null, 0);
        }
        Assertions.assertTrue(masterDbTransMgr.getCommittedTxnList().isEmpty());
        assertEquals(0L, masterDbTransMgr.getMaxCommittedTxnPendingPublishMs(System.currentTimeMillis()));
    }

    @Test
    public void testAbortTransactionWithNotFoundException() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);

        long txnId1 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);
        Throwable exception = assertThrows(StarRocksException.class,
                () -> masterDbTransMgr.abortTransaction(txnId1, "test abort transaction", null));
        assertThat(exception.getMessage(), containsString("transaction not found"));
    }

    @Test
    public void testGetTransactionIdByCoordinateBe() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        List<Pair<Long, Long>> transactionInfoList = masterDbTransMgr.getTransactionIdByCoordinateBe("be1", 10);
        assertEquals(6, transactionInfoList.size());
        assertEquals(GlobalStateMgrTestUtil.testDbId1, transactionInfoList.get(0).first.longValue());
        assertEquals(TransactionStatus.PREPARE,
                masterDbTransMgr.getTransactionState(transactionInfoList.get(0).second).getTransactionStatus());
    }

    @Test
    public void testGetSingleTranInfo() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);
        List<List<String>> singleTranInfos =
                masterDbTransMgr.getSingleTranInfo(GlobalStateMgrTestUtil.testDbId1, txnId);
        assertEquals(1, singleTranInfos.size());
        List<String> txnInfo = singleTranInfos.get(0);
        assertEquals("1000", txnInfo.get(0));
        assertEquals(GlobalStateMgrTestUtil.testTxnLable1, txnInfo.get(1));
        assertEquals("FE: localfe", txnInfo.get(2));
        assertEquals("VISIBLE", txnInfo.get(3));
        assertEquals("FRONTEND", txnInfo.get(4));
        long currentTime = System.currentTimeMillis();
        assertTrue(currentTime > TimeUtils.timeStringToLong(txnInfo.get(5)));
        assertTrue(currentTime > TimeUtils.timeStringToLong(txnInfo.get(6)));
        assertTrue(currentTime > TimeUtils.timeStringToLong(txnInfo.get(7)));
        assertTrue(currentTime > TimeUtils.timeStringToLong(txnInfo.get(8)));
        assertTrue(currentTime > TimeUtils.timeStringToLong(txnInfo.get(9)));
        assertEquals("", txnInfo.get(10));
        assertEquals("0", txnInfo.get(11));
        assertEquals("[-1]", txnInfo.get(12));
        assertEquals(String.valueOf(Config.stream_load_default_timeout_second * 1000L), txnInfo.get(13));
        assertEquals(String.valueOf(Config.prepared_transaction_default_timeout_second * 1000L), txnInfo.get(14));
    }

    @Test
    public void testRemoveExpiredTxns() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        Config.label_keep_max_second = -1;
        long currentMillis = System.currentTimeMillis();
        masterDbTransMgr.removeExpiredTxns(currentMillis);
        assertEquals(0, masterDbTransMgr.getFinishedTxnNums());
        assertEquals(7, masterDbTransMgr.getTransactionNum());
        assertNull(masterDbTransMgr.unprotectedGetTxnIdsByLabel(GlobalStateMgrTestUtil.testTxnLable1));
    }

<<<<<<< HEAD
=======
    // Makes the cleanup of one finished transaction fail at the only step that is not a plain map removal, and
    // counts how often the work that follows the cleanup loop runs.
    private void failCleanupOf(long txnId, AtomicInteger evictExpiredCalls) {
        new MockUp<TxnTerminalStateCache>() {
            @Mock
            void put(Invocation invocation, TransactionState state) {
                if (state.getTransactionId() == txnId) {
                    throw new IllegalStateException("injected terminal state cache failure");
                }
                invocation.proceed(state);
            }

            @Mock
            void evictExpired(Invocation invocation) {
                evictExpiredCalls.incrementAndGet();
                invocation.proceed();
            }
        };
    }

    private static Metric<?> txnCleanupMetric(String name) {
        for (Metric<?> metric : MetricRepo.getMetricsByName(name)) {
            for (MetricLabel label : metric.getLabels()) {
                if (label.getKey().equals("module") && label.getValue().equals("txn")) {
                    return metric;
                }
            }
        }
        return null;
    }

    // The label mapping of a finished transaction is already gone, which is what a transaction that was queued
    // twice looks like the second time it is cleaned. The round must finish and must not report a failure.
    @Test
    public void testRemoveExpiredTxnsToleratesReleasedLabel() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId1 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);
        Map<String, Object> labelToTxnIds = Deencapsulation.getField(masterDbTransMgr, "labelToTxnIds");
        assertNotNull(labelToTxnIds.remove(GlobalStateMgrTestUtil.testTxnLable1));
        long failedBefore = MetricRepo.COUNTER_TXN_CLEANUP_FAILED.getValue();

        Config.label_keep_max_second = -1;
        masterDbTransMgr.removeExpiredTxns(System.currentTimeMillis());

        assertEquals(0, masterDbTransMgr.getFinishedTxnNums());
        assertNull(masterDbTransMgr.getTransactionState(txnId1));
        assertEquals(failedBefore, MetricRepo.COUNTER_TXN_CLEANUP_FAILED.getValue().longValue());
    }

    // One finished transaction cannot be cleaned. The ones behind it are still cleaned in the same round, the
    // failure is counted, and the transaction that failed is left as it was so that it can still be queried.
    @Test
    public void testRemoveExpiredTxnsGoesOnAfterOneTransactionFails() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId1 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);
        long txnId2 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable2);
        long txnId3 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable3);
        masterDbTransMgr.abortTransaction(txnId2, "aborted for cleanup test", null);
        masterDbTransMgr.abortTransaction(txnId3, "aborted for cleanup test", null);
        assertEquals(3, masterDbTransMgr.getFinishedTxnNums());

        // txnId1 finished first, so it is cleaned first and the other two are behind it.
        AtomicInteger evictExpiredCalls = new AtomicInteger();
        failCleanupOf(txnId1, evictExpiredCalls);
        long failedBefore = MetricRepo.COUNTER_TXN_CLEANUP_FAILED.getValue();

        Config.label_keep_max_second = -1;
        masterDbTransMgr.removeExpiredTxns(System.currentTimeMillis());

        assertEquals(0, masterDbTransMgr.getFinishedTxnNums());
        assertNull(masterDbTransMgr.getTransactionState(txnId2));
        assertNull(masterDbTransMgr.getTransactionState(txnId3));
        assertTrue(evictExpiredCalls.get() > 0, "the work after the cleanup loop must still run");
        assertEquals(failedBefore + 1, MetricRepo.COUNTER_TXN_CLEANUP_FAILED.getValue().longValue());

        assertEquals(TransactionStatus.VISIBLE, masterDbTransMgr.getTransactionState(txnId1).getTransactionStatus());
        assertNotNull(masterDbTransMgr.unprotectedGetTxnIdsByLabel(GlobalStateMgrTestUtil.testTxnLable1));
        // It has left the deque but is still held in memory, so historical_object_num goes on counting it.
        assertEquals(1, masterDbTransMgr.getFinalStatusTxnNum());
    }

    // A transaction that fails to be cleaned has left the deque all the same, so it uses up its share of the
    // count-based quota. Otherwise every failure would evict one more transaction that has not expired.
    @Test
    public void testFailedTransactionCountsAgainstEvictionQuota() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId1 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);
        long txnId2 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable2);
        long txnId3 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable3);
        long txnId4 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable4);
        masterDbTransMgr.abortTransaction(txnId2, "aborted for cleanup test", null);
        masterDbTransMgr.abortTransaction(txnId3, "aborted for cleanup test", null);
        masterDbTransMgr.abortTransaction(txnId4, "aborted for cleanup test", null);
        assertEquals(4, masterDbTransMgr.getFinishedTxnNums());
        failCleanupOf(txnId1, new AtomicInteger());
        long evictedBefore = MetricRepo.COUNTER_TXN_COUNT_EVICTION.getValueLeader();

        // None of them is old enough, and the count allows for two fewer than there are.
        Config.label_keep_max_second = 3600;
        Config.label_keep_max_num = masterDbTransMgr.getTransactionNum() - 2;
        masterDbTransMgr.removeExpiredTxns(System.currentTimeMillis());

        // Exactly two left the deque: the one that failed and the one behind it.
        assertEquals(2, masterDbTransMgr.getFinishedTxnNums());
        assertNull(masterDbTransMgr.getTransactionState(txnId2));
        assertNotNull(masterDbTransMgr.getTransactionState(txnId3));
        assertNotNull(masterDbTransMgr.getTransactionState(txnId4));
        // Only the one that was really removed is reported as evicted by count: the one that failed can
        // still be queried.
        assertNotNull(masterDbTransMgr.getTransactionState(txnId1));
        assertEquals(evictedBefore + 1, MetricRepo.COUNTER_TXN_COUNT_EVICTION.getValueLeader().longValue());
    }

    // The checkpoint worker cleans a throwaway copy of the state. A failure there is not reported, like the
    // eviction metrics of the same method.
    @Test
    public void testCleanupFailureOnCheckpointThreadIsNotCounted() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        failCleanupOf(lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1), new AtomicInteger());
        long failedBefore = MetricRepo.COUNTER_TXN_CLEANUP_FAILED.getValue();

        new MockUp<GlobalStateMgr>() {
            @Mock
            public static boolean isCheckpointThread() {
                return true;
            }
        };
        Config.label_keep_max_second = -1;
        masterDbTransMgr.removeExpiredTxns(System.currentTimeMillis());

        assertEquals(0, masterDbTransMgr.getFinishedTxnNums());
        assertEquals(failedBefore, MetricRepo.COUNTER_TXN_CLEANUP_FAILED.getValue().longValue());
    }

    // historical_object_num reports the finished transactions kept in memory, whichever way they come and go.
    @Test
    public void testHistoricalObjectNumFollowsFinishedTransactions() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId1 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);
        long txnId2 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable2);
        long txnId3 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable3);
        assertEquals(1, masterDbTransMgr.getFinalStatusTxnNum());
        masterDbTransMgr.abortTransaction(txnId2, "aborted for cleanup test", null);
        masterDbTransMgr.abortTransaction(txnId3, "aborted for cleanup test", null);
        assertEquals(3, masterDbTransMgr.getFinalStatusTxnNum());

        Metric<?> historicalNum = txnCleanupMetric("historical_object_num");
        Metric<?> failed = txnCleanupMetric("cleanup_failed_total");
        assertNotNull(historicalNum);
        assertNotNull(failed);
        long retained = masterTransMgr.getFinalStatusTxnNum();
        assertTrue(retained >= 3, "retained " + retained);
        assertEquals(retained, ((Long) historicalNum.getValue()).longValue());

        PrometheusMetricVisitor visitor = new PrometheusMetricVisitor("starrocks_fe");
        visitor.visit(historicalNum);
        visitor.visit(failed);
        String output = visitor.build();
        assertTrue(output.contains("starrocks_fe_historical_object_num{module=\"txn\"} " + retained + "\n"), output);
        assertTrue(output.contains("starrocks_fe_cleanup_failed_total{module=\"txn\"} "), output);

        // deleteTransaction() takes the oldest finished transaction out of the deque.
        masterDbTransMgr.deleteTransaction(masterDbTransMgr.getTransactionState(txnId1));
        assertEquals(2, masterDbTransMgr.getFinalStatusTxnNum());

        Config.label_keep_max_second = -1;
        masterDbTransMgr.removeExpiredTxns(System.currentTimeMillis());
        assertEquals(0, masterDbTransMgr.getFinalStatusTxnNum());
        assertEquals(retained - 3, ((Long) historicalNum.getValue()).longValue());
    }

    // Evicts every finished transaction in testDbId1 by count while keeping all of them young.
    private DatabaseTransactionMgr evictFinishedByCount() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        Config.label_keep_max_second = 3600;
        Config.label_keep_max_num = 0;
        Config.transaction_terminal_state_cache_num = 50000;
        masterDbTransMgr.removeExpiredTxns(System.currentTimeMillis());
        return masterDbTransMgr;
    }

    private long beginWithLabel(String label) throws StarRocksException {
        return masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), label, transactionSource,
                TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
    }

    private TransactionState newExplicitTxnState(long txnId, String label) {
        return new TransactionState(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), txnId, label, null,
                TransactionState.LoadJobSourceType.FRONTEND, transactionSource, -1,
                Config.stream_load_default_timeout_second * 1000L);
    }

    // A label whose full state was evicted by count, while its VISIBLE outcome is still retained, stays
    // taken exactly as it would with the full state present.
    @Test
    public void testBeginRejectsLabelWhileRetainedOutcomeIsVisible() throws StarRocksException {
        String label = GlobalStateMgrTestUtil.testTxnLable1;
        long txnId1 = lableToTxnId.get(label);
        DatabaseTransactionMgr masterDbTransMgr = evictFinishedByCount();
        assertNull(masterDbTransMgr.unprotectedGetTxnIdsByLabel(label));

        assertThrows(LabelAlreadyUsedException.class, () -> beginWithLabel(label));

        // Both lookups still describe the original transaction.
        assertEquals(TransactionStatus.VISIBLE, masterDbTransMgr.getTxnState(txnId1).getStatus());
        assertEquals(txnId1, masterDbTransMgr.getLabelState(label).getTxnId());
    }

    // The explicit-transaction registration checks the label through the same method.
    @Test
    public void testUpsertRejectsLabelWhileRetainedOutcomeIsVisible() throws StarRocksException {
        String label = GlobalStateMgrTestUtil.testTxnLable1;
        DatabaseTransactionMgr masterDbTransMgr = evictFinishedByCount();
        long newTxnId = masterTransMgr.getTransactionIDGenerator().getNextTransactionId();
        TransactionState explicitTxn = newExplicitTxnState(newTxnId, label);

        assertThrows(LabelAlreadyUsedException.class, () -> masterDbTransMgr.upsertTransactionState(explicitTxn));
        assertNull(masterDbTransMgr.getTransactionState(newTxnId));
    }

    // SQL BEGIN WITH LABEL checks every database before registering, so a held label fails at BEGIN
    // rather than at the first statement.
    @Test
    public void testExplicitBeginWithLabelRejectsLabelWhileRetainedOutcomeIsVisible() throws StarRocksException {
        String label = GlobalStateMgrTestUtil.testTxnLable1;
        evictFinishedByCount();
        long newTxnId = masterTransMgr.getTransactionIDGenerator().getNextTransactionId();
        ExplicitTxnState explicitTxnState = new ExplicitTxnState();
        explicitTxnState.setTransactionState(newExplicitTxnState(newTxnId, label));

        assertThrows(LabelAlreadyUsedException.class,
                () -> masterTransMgr.addTransactionStateWithLabelCheck(newTxnId, explicitTxnState));
    }

    // An ABORTED outcome does not hold its label, matching the live check.
    @Test
    public void testBeginReusesLabelWhenRetainedOutcomeIsAborted() throws StarRocksException {
        String label = "terminal_cache_reuse_aborted_label";
        long abortedTxnId = beginWithLabel(label);
        masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1)
                .abortTransaction(abortedTxnId, "aborted for label reuse test", null);
        DatabaseTransactionMgr masterDbTransMgr = evictFinishedByCount();
        assertNull(masterDbTransMgr.getTransactionState(abortedTxnId));

        assertTrue(beginWithLabel(label) > abortedTxnId);
    }

    // Once the retained outcome is older than label_keep_max_second it no longer holds the label.
    @Test
    public void testBeginReusesLabelAfterRetainedOutcomeAgesOut() throws StarRocksException {
        String label = GlobalStateMgrTestUtil.testTxnLable1;
        long txnId1 = lableToTxnId.get(label);
        evictFinishedByCount();
        // A negative window makes every retained outcome older than it, without waiting.
        Config.label_keep_max_second = -1;

        assertTrue(beginWithLabel(label) > txnId1);
    }

    // Disabling the cache at runtime stops it from holding labels too.
    @Test
    public void testBeginReusesLabelWhenCacheDisabled() throws StarRocksException {
        String label = GlobalStateMgrTestUtil.testTxnLable1;
        long txnId1 = lableToTxnId.get(label);
        evictFinishedByCount();
        Config.transaction_terminal_state_cache_num = 0;

        assertTrue(beginWithLabel(label) > txnId1);
    }

    // Evict a finished (VISIBLE) transaction purely by count (label_keep_max_num), not by age, then
    // re-commit/probe it: the terminal-state cache must answer definitively instead of "not found".
    @Test
    public void testRecommitVisibleTxnAfterCountEviction() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId1 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);
        // Sanity: it is VISIBLE and present before eviction.
        assertEquals(TransactionStatus.VISIBLE, masterDbTransMgr.getTxnState(txnId1).getStatus());

        // Force count-based eviction while keeping age well under the age threshold.
        Config.label_keep_max_second = 3600;
        Config.label_keep_max_num = 0;
        Config.transaction_terminal_state_cache_num = 50000;
        masterDbTransMgr.removeExpiredTxns(System.currentTimeMillis());

        // Full state is gone from both maps and the label index.
        assertNull(masterDbTransMgr.getTransactionState(txnId1));
        assertNull(masterDbTransMgr.unprotectedGetTxnIdsByLabel(GlobalStateMgrTestUtil.testTxnLable1));
        assertTrue(masterDbTransMgr.getTerminalStateCacheSize() > 0);

        // Re-commit of the evicted VISIBLE txn is answered as idempotent success (no exception).
        VisibleStateWaiter waiter = masterDbTransMgr.commitPreparedTransaction(txnId1);
        Assertions.assertNotNull(waiter);
        assertTrue(waiter.await(1, TimeUnit.SECONDS));

        // Re-prepare of the evicted VISIBLE txn also succeeds idempotently.
        masterDbTransMgr.prepareTransaction(txnId1, TransactionState.DEFAULT_PREPARED_TIMEOUT_MS,
                Lists.newArrayList(), Lists.newArrayList(), null,
                TransactionState.TxnPrepareMode.INTERNAL_ONE_PHASE);

        // Status probes by id and by label distinguish "committed then cleaned up" from "never existed".
        assertEquals(TransactionStatus.VISIBLE, masterDbTransMgr.getTxnState(txnId1).getStatus());
        assertEquals(TransactionStatus.VISIBLE,
                masterDbTransMgr.getLabelState(GlobalStateMgrTestUtil.testTxnLable1).getStatus());

        // A transaction that never existed still returns UNKNOWN / not-found.
        assertEquals(TransactionStatus.UNKNOWN, masterDbTransMgr.getTxnState(999999L).getStatus());
        assertThrows(TransactionNotFoundException.class,
                () -> masterDbTransMgr.commitPreparedTransaction(999999L));
    }

    // An ABORTED transaction evicted by count must NOT be reported as a successful commit - a false
    // success after a truncate-then-resume would silently drop data.
    @Test
    public void testRecommitAbortedTxnAfterCountEvictionFails() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long abortedTxnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                "terminal_cache_aborted_label", transactionSource,
                TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        masterDbTransMgr.abortTransaction(abortedTxnId, "aborted for terminal cache test", null);
        assertEquals(TransactionStatus.ABORTED, masterDbTransMgr.getTxnState(abortedTxnId).getStatus());

        Config.label_keep_max_second = 3600;
        Config.label_keep_max_num = 0;
        Config.transaction_terminal_state_cache_num = 50000;
        masterDbTransMgr.removeExpiredTxns(System.currentTimeMillis());
        assertNull(masterDbTransMgr.getTransactionState(abortedTxnId));

        // Re-commit of an evicted ABORTED txn fails the commit rather than faking success.
        assertThrows(TransactionCommitFailedException.class,
                () -> masterDbTransMgr.commitPreparedTransaction(abortedTxnId));
        assertEquals(TransactionStatus.ABORTED, masterDbTransMgr.getTxnState(abortedTxnId).getStatus());
    }

    // With the cache disabled, behavior falls back to the legacy "transaction not found".
    @Test
    public void testTerminalCacheDisabledFallsBackToNotFound() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId1 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);

        Config.label_keep_max_second = 3600;
        Config.label_keep_max_num = 0;
        Config.transaction_terminal_state_cache_num = 0;
        masterDbTransMgr.removeExpiredTxns(System.currentTimeMillis());

        assertEquals(0, masterDbTransMgr.getTerminalStateCacheSize());
        assertThrows(TransactionNotFoundException.class,
                () -> masterDbTransMgr.commitPreparedTransaction(txnId1));
        assertEquals(TransactionStatus.UNKNOWN, masterDbTransMgr.getTxnState(txnId1).getStatus());
    }

    // Disabling the cache at runtime (after it already holds entries) must stop reads too, not just
    // writes: a previously-cached VISIBLE outcome should no longer answer a re-commit/probe.
    @Test
    public void testTerminalCacheDisableAfterPopulatedStopsReads() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId1 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);

        // Populate the cache via count-eviction while it is enabled.
        Config.label_keep_max_second = 3600;
        Config.label_keep_max_num = 0;
        Config.transaction_terminal_state_cache_num = 50000;
        masterDbTransMgr.removeExpiredTxns(System.currentTimeMillis());
        assertTrue(masterDbTransMgr.getTerminalStateCacheSize() > 0);
        // While enabled, the evicted VISIBLE txn is answered from the cache.
        assertEquals(TransactionStatus.VISIBLE, masterDbTransMgr.getTxnState(txnId1).getStatus());

        // Disable at runtime: reads must now return nothing, even though entries remain.
        Config.transaction_terminal_state_cache_num = 0;
        assertEquals(TransactionStatus.UNKNOWN, masterDbTransMgr.getTxnState(txnId1).getStatus());
        assertThrows(TransactionNotFoundException.class,
                () -> masterDbTransMgr.commitPreparedTransaction(txnId1));
    }

    // The proactive age-sweep must fire through the real removeExpiredTxns() wiring, not just a direct
    // cache call. Populate the cache by count-eviction (which also drains the finished-txn deque, so the
    // db is idle), age the cached entries out, and confirm a later removeExpiredTxns() releases them even
    // though its count/age loop has nothing to do.
    @Test
    public void testRemoveExpiredTxnsSweepsAgedCacheOnIdleDb() throws StarRocksException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);

        // Populate the cache by count-eviction; this drains the finished-txn deque, leaving the db idle.
        Config.label_keep_max_second = 3600;
        Config.label_keep_max_num = 0;
        Config.transaction_terminal_state_cache_num = 50000;
        masterDbTransMgr.removeExpiredTxns(System.currentTimeMillis());
        assertTrue(masterDbTransMgr.getTerminalStateCacheSize() > 0);

        // Age the cached outcomes out. The deque is empty now, so removeExpiredTxns()'s count/age loop
        // breaks immediately; only the proactive evictExpired() sweep can release the memory.
        Config.label_keep_max_second = -1;
        masterDbTransMgr.removeExpiredTxns(System.currentTimeMillis());
        assertEquals(0, masterDbTransMgr.getTerminalStateCacheSize());
    }

    // Repro + regression for the production 2PC re-commit path used by the Flink connector on
    // savepoint/resume. GlobalTransactionMgr.prepareTransaction/commitPreparedTransaction dereference
    // getTransactionState(...).getTableIdList() to lock tables BEFORE delegating to
    // DatabaseTransactionMgr, so a count-evicted (already-VISIBLE) transaction NPEs there and never
    // reaches the terminal-state cache fallback. After the fix, both must resolve the evicted txn
    // from the cache (idempotent success) instead of throwing.
    @Test
    public void testRecommitEvictedTxnViaGlobalTransactionMgr2PCPath() throws StarRocksException {
        long txnId1 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);

        // Evict the finished (VISIBLE) txn purely by count (ignores age), populating the cache.
        Config.label_keep_max_second = 3600;
        Config.label_keep_max_num = 0;
        Config.transaction_terminal_state_cache_num = 50000;
        masterDbTransMgr.removeExpiredTxns(System.currentTimeMillis());
        assertNull(masterDbTransMgr.getTransactionState(txnId1));

        // Production 2PC entry points (GlobalTransactionMgr, not the db mgr directly). Must NOT NPE
        // and must return idempotent success from the terminal-state cache.
        masterTransMgr.prepareTransaction(GlobalStateMgrTestUtil.testDbId1, txnId1,
                TransactionState.DEFAULT_PREPARED_TIMEOUT_MS, Lists.newArrayList(), Lists.newArrayList(), null);
        masterTransMgr.commitPreparedTransaction(GlobalStateMgrTestUtil.testDbId1, txnId1, 10000);

        // A truly-unknown txn still fails as not-found (not NPE) through the same path.
        assertThrows(TransactionNotFoundException.class,
                () -> masterTransMgr.commitPreparedTransaction(GlobalStateMgrTestUtil.testDbId1, 999999L, 10000));
    }

>>>>>>> fdd0953cc28... [Enhancement] Keep cleaning finished transactions when one of them fails (#72523)
    @Test
    public void testGetTableTransInfo() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        Long txnId = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);
        List<List<Comparable>> tableTransInfos = masterDbTransMgr.getTableTransInfo(txnId);
        assertEquals(1, tableTransInfos.size());
        List<Comparable> tableTransInfo = tableTransInfos.get(0);
        assertEquals(2, tableTransInfo.size());
        assertEquals(2L, tableTransInfo.get(0));
        assertEquals("103", tableTransInfo.get(1));
    }

    @Test
    public void testGetPartitionTransInfo() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        Long txnId = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);
        List<List<Comparable>> partitionTransInfos =
                masterDbTransMgr.getPartitionTransInfo(txnId, GlobalStateMgrTestUtil.testTableId1);
        assertEquals(1, partitionTransInfos.size());
        List<Comparable> partitionTransInfo = partitionTransInfos.get(0);
        assertEquals(2, partitionTransInfo.size());
        assertEquals(103L, partitionTransInfo.get(0));
        assertEquals(13L, partitionTransInfo.get(1));
    }

    @Test
    public void testDeleteTransaction() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);
        TransactionState transactionState = masterDbTransMgr.getTransactionState(txnId);
        masterDbTransMgr.deleteTransaction(transactionState);
        assertEquals(6, masterDbTransMgr.getRunningTxnNums());
        assertEquals(1, masterDbTransMgr.getRunningRoutineLoadTxnNums());
        assertEquals(0, masterDbTransMgr.getFinishedTxnNums());
        assertEquals(7, masterDbTransMgr.getTransactionNum());
        assertNull(masterDbTransMgr.unprotectedGetTxnIdsByLabel(GlobalStateMgrTestUtil.testTxnLable1));
    }

    @Test
    public void testCheckRunningTxnExceedLimit() {
        int maxRunningTxnNumPerDb = Config.max_running_txn_num_per_db;
        DatabaseTransactionMgr mgr = new DatabaseTransactionMgr(0, masterGlobalStateMgr);
        Deencapsulation.setField(mgr, "runningTxnNums", maxRunningTxnNumPerDb);
        ExceptionChecker.expectThrowsNoException(
                () -> mgr.checkRunningTxnExceedLimit(TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK));
        ExceptionChecker.expectThrowsNoException(
                () -> mgr.checkRunningTxnExceedLimit(TransactionState.LoadJobSourceType.LAKE_COMPACTION));
        ExceptionChecker.expectThrows(RunningTxnExceedException.class,
                () -> mgr.checkRunningTxnExceedLimit(TransactionState.LoadJobSourceType.BACKEND_STREAMING));
    }

    @Test
    public void testGetReadyToPublishTxnListBatch() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        List<TransactionStateBatch> stateBatchesList = masterDbTransMgr.getReadyToPublishTxnListBatch();
        assertEquals(1, stateBatchesList.size());
        assertEquals(3, stateBatchesList.get(0).size());

        // Table was dropped before committing the txn 'testTxnLabel8'
        masterDbTransMgr.getLabelTransactionState(GlobalStateMgrTestUtil.testTxnLable8)
                .removeTable(GlobalStateMgrTestUtil.testTableId1);
        stateBatchesList = masterDbTransMgr.getReadyToPublishTxnListBatch();
        assertEquals(1, stateBatchesList.size());
        assertEquals(2, stateBatchesList.get(0).size());

        // Table was dropped before committing the txn 'testTxnLabel7'
        masterDbTransMgr.getLabelTransactionState(GlobalStateMgrTestUtil.testTxnLable7)
                .removeTable(GlobalStateMgrTestUtil.testTableId1);
        stateBatchesList = masterDbTransMgr.getReadyToPublishTxnListBatch();
        assertEquals(1, stateBatchesList.size());
        assertEquals(1, stateBatchesList.get(0).size());

        // Table was dropped before committing the txn 'testTxnLabel6'
        masterDbTransMgr.getLabelTransactionState(GlobalStateMgrTestUtil.testTxnLable6)
                .removeTable(GlobalStateMgrTestUtil.testTableId1);
        stateBatchesList = masterDbTransMgr.getReadyToPublishTxnListBatch();
        assertEquals(1, stateBatchesList.size());
        assertEquals(1, stateBatchesList.get(0).size());
    }

    @Test
    public void testGetReadyToPublishTxnListBatchWithReplicationTxn() throws StarRocksException {

        // begin transaction
        long replicationTransactionId1 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLableReplication1,
                        transactionSource,
                        TransactionState.LoadJobSourceType.REPLICATION, Config.replication_transaction_timeout_sec);

        // commit a transaction
        TabletCommitInfo tabletCommitInfo1 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1,
                GlobalStateMgrTestUtil.testBackendId1);
        TabletCommitInfo tabletCommitInfo2 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1,
                GlobalStateMgrTestUtil.testBackendId2);
        List<TabletCommitInfo> transTablets = Lists.newArrayList();
        transTablets.add(tabletCommitInfo1);
        transTablets.add(tabletCommitInfo2);

        Map<Long, Long> partitionVersions = new HashMap<>();
        Table table = masterGlobalStateMgr.getLocalMetastore().getTable(GlobalStateMgrTestUtil.testDbId1,
                GlobalStateMgrTestUtil.testTableId1);
        for (Partition partition : table.getPartitions()) {
            partitionVersions.put(partition.getDefaultPhysicalPartition().getId(),
                    partition.getDefaultPhysicalPartition().getVisibleVersion() + 2);
        }

        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, replicationTransactionId1, transTablets,
                Lists.newArrayList(), new ReplicationTxnCommitAttachment(partitionVersions, partitionVersions));

        // transactionGraph have 4 transactions total, and the last one is a replication transaction
        transactionGraph.add(replicationTransactionId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1));

        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        List<TransactionStateBatch> stateBatchesList = masterDbTransMgr.getReadyToPublishTxnListBatch();
        assertEquals(4, masterDbTransMgr.getCommittedTxnList().size());
        assertEquals(1, stateBatchesList.size());
        assertEquals(3, stateBatchesList.get(0).size());

        // Let's finish the first batch transactions
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long txnId6 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable6);
        TransactionState transactionState6 = masterDbTransMgr.getTransactionState(txnId6);
        long txnId7 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable7);
        TransactionState transactionState7 = masterDbTransMgr.getTransactionState(txnId7);
        long txnId8 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable8);
        TransactionState transactionState8 = masterDbTransMgr.getTransactionState(txnId8);
        List<TransactionState> states = new ArrayList<>();
        states.add(transactionState6);
        states.add(transactionState7);
        states.add(transactionState8);

        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return true;
            }
        };

        TransactionStateBatch stateBatch = new TransactionStateBatch(states);
        masterTransMgr.finishTransactionBatch(GlobalStateMgrTestUtil.testDbId1, stateBatch, null);

        // after the first batch transactions are finished, the transactionGraph has only on transaction state
        stateBatchesList = masterDbTransMgr.getReadyToPublishTxnListBatch();
        assertEquals(1, masterDbTransMgr.getCommittedTxnList().size());
        assertEquals(TransactionType.TXN_REPLICATION, masterDbTransMgr.getCommittedTxnList().get(0).getTransactionType());
        assertEquals(1, stateBatchesList.size());
        assertEquals(1, stateBatchesList.get(0).size());

        // Add one more normal transaction after the replication transaction.
        // The batching logic should process the replication transaction in its own batch first,
        // and then the new normal transaction will be in a separate batch.
        long transactionId9 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable9,
                        transactionSource,
                        TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId9, transTablets,
                Lists.newArrayList(), null);
        stateBatchesList = masterDbTransMgr.getReadyToPublishTxnListBatch();
        assertEquals(2, masterDbTransMgr.getCommittedTxnList().size());
        assertEquals(1, stateBatchesList.size());
        assertEquals(1, stateBatchesList.get(0).size());
    }

    @Test
    public void testGetReadyToPublishTxnListBatchWithDeleteTxn() throws StarRocksException {
        // Test case: DELETE transactions should not be batched with normal transactions.
        // Setup: Create transactions in order: normal -> DELETE -> normal -> normal
        // Expected batches:
        // Batch 1: [txn_normal_0] (cut off before DELETE)
        // Batch 2: [txn_delete] (separate due to DELETE source type)
        // Batch 3: [txn_normal_1, txn_normal_2] (can be batched together)

        // First, finish the existing committed transactions to start fresh
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId6 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable6);
        TransactionState transactionState6 = masterDbTransMgr.getTransactionState(txnId6);
        long txnId7 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable7);
        TransactionState transactionState7 = masterDbTransMgr.getTransactionState(txnId7);
        long txnId8 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable8);
        TransactionState transactionState8 = masterDbTransMgr.getTransactionState(txnId8);
        List<TransactionState> states = new ArrayList<>();
        states.add(transactionState6);
        states.add(transactionState7);
        states.add(transactionState8);

        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return true;
            }
        };

        TransactionStateBatch stateBatch = new TransactionStateBatch(states);
        masterTransMgr.finishTransactionBatch(GlobalStateMgrTestUtil.testDbId1, stateBatch, null);

        // Create a new transaction graph for the test
        TransactionGraph newTransactionGraph = new TransactionGraph();
        Deencapsulation.setField(masterDbTransMgr, "transactionGraph", newTransactionGraph);

        // Begin and commit a normal transaction
        List<TabletCommitInfo> transTablets = buildTabletCommitInfoList();
        long normalTxn1 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        "testDeleteBatch_normal1",
                        transactionSource,
                        TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, normalTxn1, transTablets,
                Lists.newArrayList(), null);
        newTransactionGraph.add(normalTxn1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1));

        // Begin and commit a DELETE transaction
        long deleteTxn = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        "testDeleteBatch_delete",
                        transactionSource,
                        TransactionState.LoadJobSourceType.DELETE, Config.stream_load_default_timeout_second);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, deleteTxn, transTablets,
                Lists.newArrayList(), null);
        newTransactionGraph.add(deleteTxn, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1));

        // Begin and commit two more normal transactions
        long normalTxn2 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        "testDeleteBatch_normal2",
                        transactionSource,
                        TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, normalTxn2, transTablets,
                Lists.newArrayList(), null);
        newTransactionGraph.add(normalTxn2, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1));

        long normalTxn3 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        "testDeleteBatch_normal3",
                        transactionSource,
                        TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, normalTxn3, transTablets,
                Lists.newArrayList(), null);
        newTransactionGraph.add(normalTxn3, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1));

        // Verify committed transactions
        assertEquals(4, masterDbTransMgr.getCommittedTxnList().size());

        // Get batches and verify DELETE transaction is not batched with normal transactions
        List<TransactionStateBatch> stateBatchesList = masterDbTransMgr.getReadyToPublishTxnListBatch();

        // First batch should be the first normal transaction only (cut off before DELETE)
        assertEquals(1, stateBatchesList.size());
        assertEquals(1, stateBatchesList.get(0).size());
        assertEquals(normalTxn1, stateBatchesList.get(0).getTransactionStates().get(0).getTransactionId());

        // Finish the first batch
        masterTransMgr.finishTransactionBatch(GlobalStateMgrTestUtil.testDbId1, stateBatchesList.get(0), null);

        // Get next batches - should be DELETE transaction alone
        stateBatchesList = masterDbTransMgr.getReadyToPublishTxnListBatch();
        assertEquals(1, stateBatchesList.size());
        assertEquals(1, stateBatchesList.get(0).size());
        assertEquals(deleteTxn, stateBatchesList.get(0).getTransactionStates().get(0).getTransactionId());
        assertEquals(TransactionState.LoadJobSourceType.DELETE,
                stateBatchesList.get(0).getTransactionStates().get(0).getSourceType());

        // Finish the DELETE batch
        masterTransMgr.finishTransactionBatch(GlobalStateMgrTestUtil.testDbId1, stateBatchesList.get(0), null);

        // Get next batches - should be the remaining normal transactions batched together
        stateBatchesList = masterDbTransMgr.getReadyToPublishTxnListBatch();
        assertEquals(1, stateBatchesList.size());
        // The two remaining normal transactions should be batched together
        assertEquals(2, stateBatchesList.get(0).size());
        assertEquals(normalTxn2, stateBatchesList.get(0).getTransactionStates().get(0).getTransactionId());
        assertEquals(normalTxn3, stateBatchesList.get(0).getTransactionStates().get(1).getTransactionId());
    }

    @Test
    public void testFinishTransactionBatch() throws StarRocksException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId6 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable6);
        TransactionState transactionState6 = masterDbTransMgr.getTransactionState(txnId6);
        long txnId7 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable7);
        TransactionState transactionState7 = masterDbTransMgr.getTransactionState(txnId7);
        long txnId8 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable8);
        TransactionState transactionState8 = masterDbTransMgr.getTransactionState(txnId8);
        List<TransactionState> states = new ArrayList<>();
        states.add(transactionState6);
        states.add(transactionState7);
        states.add(transactionState8);

        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return true;
            }
        };

        List<Long> loadRowsTxnIds = new ArrayList<>();
        new MockUp<AnalyzeMgr>() {
            @Mock
            public void updateLoadRows(TransactionState transactionState) {
                loadRowsTxnIds.add(transactionState.getTransactionId());
            }
        };

        TransactionStateBatch stateBatch = new TransactionStateBatch(states);
        masterTransMgr.finishTransactionBatch(GlobalStateMgrTestUtil.testDbId1, stateBatch, null);

        assertEquals(3, masterDbTransMgr.getRunningTxnNums());
        assertEquals(4, masterDbTransMgr.getFinishedTxnNums());
        assertEquals(TransactionStatus.VISIBLE, masterDbTransMgr.getTransactionState(txnId6).getTransactionStatus());
        assertEquals(TransactionStatus.VISIBLE, masterDbTransMgr.getTransactionState(txnId7).getTransactionStatus());
        assertEquals(TransactionStatus.VISIBLE, masterDbTransMgr.getTransactionState(txnId8).getTransactionStatus());
        // every txn of the batch updates load rows, as an individually published txn does
        assertEquals(Lists.newArrayList(txnId6, txnId7, txnId8), loadRowsTxnIds);

        FakeGlobalStateMgr.setGlobalStateMgr(slaveGlobalStateMgr);
        TransactionStateBatch replayStateBatch = new TransactionStateBatch(List.of(
                fakeEditLog.getTransaction(txnId6),
                fakeEditLog.getTransaction(txnId7),
                fakeEditLog.getTransaction(txnId8)));
        loadRowsTxnIds.clear();
        slaveTransMgr.replayUpsertTransactionStateBatch(replayStateBatch);
        assertEquals(4, masterDbTransMgr.getFinishedTxnNums());
        // the follower counts them too when replaying the batch
        assertEquals(Lists.newArrayList(txnId6, txnId7, txnId8), loadRowsTxnIds);
    }

    // The committed txns 6, 7 and 8 of the fixture, alone in a fresh graph, so that the next publish batch
    // from txn 6 is [6, 7, 8].
    private DatabaseTransactionMgr dbTransMgrWithThreeBatchableTxns() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        TransactionGraph graph = new TransactionGraph();
        for (String label : List.of(GlobalStateMgrTestUtil.testTxnLable6, GlobalStateMgrTestUtil.testTxnLable7,
                GlobalStateMgrTestUtil.testTxnLable8)) {
            graph.add(lableToTxnId.get(label), Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1));
        }
        Deencapsulation.setField(masterDbTransMgr, "transactionGraph", graph);
        return masterDbTransMgr;
    }

    // As the publish daemon does when it sends a publish attempt for these txns.
    private static void markSent(DatabaseTransactionMgr mgr, long... txnIds) {
        for (long txnId : txnIds) {
            mgr.getTransactionState(txnId).setHasSendTask(true);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRetryBatchTakesOnlyTheTxnsOfTheLastAttempt(boolean multiTable) throws AnalysisException {
        boolean oldMultiTable = Config.lake_enable_batch_publish_multi_table;
        Config.lake_enable_batch_publish_multi_table = multiTable;
        try {
            DatabaseTransactionMgr masterDbTransMgr = dbTransMgrWithThreeBatchableTxns();
            long txnId6 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable6);
            long txnId7 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable7);
            long txnId8 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable8);
            List<TransactionStateBatch> batches = masterDbTransMgr.getReadyToPublishTxnListBatch();
            assertEquals(1, batches.size());
            assertEquals(List.of(txnId6, txnId7, txnId8), batches.get(0).getTxnIds());

            // An attempt [6, 7] did not finish and txn 8 committed after it: the retry must leave txn 8 out.
            markSent(masterDbTransMgr, txnId6, txnId7);
            for (int round = 0; round < 2; round++) {
                batches = masterDbTransMgr.getReadyToPublishTxnListBatch();
                assertEquals(1, batches.size());
                assertEquals(List.of(txnId6, txnId7), batches.get(0).getTxnIds());
            }
        } finally {
            Config.lake_enable_batch_publish_multi_table = oldMultiTable;
        }
    }

    @Test
    public void testRetryOfAOneTxnBatchStaysAlone() throws AnalysisException {
        int oldMinVersionNum = Config.lake_batch_publish_min_version_num;
        Config.lake_batch_publish_min_version_num = 3;
        try {
            DatabaseTransactionMgr masterDbTransMgr = dbTransMgrWithThreeBatchableTxns();
            long txnId6 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable6);
            // Txn 6 was sent alone: its retry stays alone even though 7 and 8 are ready to join it, and even
            // though a fresh batch would need three txns.
            markSent(masterDbTransMgr, txnId6);
            List<TransactionStateBatch> batches = masterDbTransMgr.getReadyToPublishTxnListBatch();
            assertEquals(1, batches.size());
            assertEquals(List.of(txnId6), batches.get(0).getTxnIds());
        } finally {
            Config.lake_batch_publish_min_version_num = oldMinVersionNum;
        }
    }

    @Test
    public void testRetryTakesInNewTxnsWhenRetryFreezeIsOff() throws AnalysisException {
        boolean oldRetryFreeze = Config.lake_enable_batch_publish_retry_freeze;
        Config.lake_enable_batch_publish_retry_freeze = false;
        try {
            DatabaseTransactionMgr masterDbTransMgr = dbTransMgrWithThreeBatchableTxns();
            long txnId6 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable6);
            long txnId7 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable7);
            long txnId8 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable8);
            markSent(masterDbTransMgr, txnId6, txnId7);
            List<TransactionStateBatch> batches = masterDbTransMgr.getReadyToPublishTxnListBatch();
            assertEquals(1, batches.size());
            assertEquals(List.of(txnId6, txnId7, txnId8), batches.get(0).getTxnIds());
        } finally {
            Config.lake_enable_batch_publish_retry_freeze = oldRetryFreeze;
        }
    }

    private static TransactionState makeVisibleBatchTxn(long txnId, List<Long> tableIds) {
        return new TransactionState(GlobalStateMgrTestUtil.testDbId1, tableIds, txnId,
                "replay_mt_" + txnId, UUIDUtil.genTUniqueId(),
                TransactionState.LoadJobSourceType.FRONTEND,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "localfe"),
                -1, 60 * 1000L);
    }

    private static void addCommitInfo(TransactionState txn, long tableId, long physicalPartitionId,
                                      long version, long versionTime) {
        TableCommitInfo tableCommitInfo = txn.getTableCommitInfo(tableId);
        if (tableCommitInfo == null) {
            tableCommitInfo = new TableCommitInfo(tableId);
            txn.putIdToTableCommitInfo(tableId, tableCommitInfo);
        }
        tableCommitInfo.addPartitionCommitInfo(new PartitionCommitInfo(physicalPartitionId, version, versionTime));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testReplayMultiTableTransactionStateBatch(boolean deleteOnlySubset) throws StarRocksException {
        long table2Id = 20000L;
        long partition2Id = 20001L;

        // Register a second lake-style table into the slave catalog only: replay is a
        // follower-side path and must apply the visible logs of every table in the batch.
        FakeGlobalStateMgr.setGlobalStateMgr(slaveGlobalStateMgr);
        MaterializedIndex index2 = new MaterializedIndex(table2Id, IndexState.NORMAL);
        RandomDistributionInfo distributionInfo = new RandomDistributionInfo(10);
        Partition partition2 = new Partition(partition2Id, partition2Id + 100, "testTable2",
                index2, distributionInfo);
        partition2.getDefaultPhysicalPartition().updateVisibleVersion(GlobalStateMgrTestUtil.testStartVersion);
        partition2.getDefaultPhysicalPartition().setNextVersion(GlobalStateMgrTestUtil.testStartVersion + 1);
        List<Column> columns = new ArrayList<>();
        Column k1 = new Column("k1", IntegerType.INT);
        k1.setIsKey(true);
        columns.add(k1);
        columns.add(new Column("v", FloatType.DOUBLE, false, AggregateType.SUM, "0", ""));
        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(partition2Id, DataProperty.DEFAULT_DATA_PROPERTY);
        partitionInfo.setReplicationNum(partition2Id, (short) 3);
        OlapTable table2 = new OlapTable(table2Id, "testTable2", columns, KeysType.AGG_KEYS,
                partitionInfo, distributionInfo);
        table2.addPartition(partition2);
        table2.setIndexMeta(table2Id, "testTable2", columns, 0, GlobalStateMgrTestUtil.testSchemaHash1,
                (short) 1, TStorageType.COLUMN, KeysType.AGG_KEYS);
        table2.setBaseIndexMetaId(table2Id);
        Database slaveDb = slaveGlobalStateMgr.getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDbId1);
        slaveDb.registerTableUnlocked(table2);

        OlapTable slaveTable1 = (OlapTable) slaveGlobalStateMgr.getLocalMetastore()
                .getTable(slaveDb.getId(), GlobalStateMgrTestUtil.testTableId1);
        PhysicalPartition slaveT1Partition = slaveTable1.getPartition(GlobalStateMgrTestUtil.testPartition1)
                .getDefaultPhysicalPartition();
        PhysicalPartition slaveT2Partition = partition2.getDefaultPhysicalPartition();
        long t1BaseVersion = slaveT1Partition.getVisibleVersion();
        long t2BaseVersion = slaveT2Partition.getVisibleVersion();

        // txnA and txnB write both tables, txnC writes only table1 (a subset of the head set)
        long versionTime = System.currentTimeMillis();
        List<Long> bothTables = Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1, table2Id);
        TransactionState txnA = makeVisibleBatchTxn(9001L, bothTables);
        addCommitInfo(txnA, GlobalStateMgrTestUtil.testTableId1, slaveT1Partition.getId(),
                t1BaseVersion + 1, versionTime);
        addCommitInfo(txnA, table2Id, slaveT2Partition.getId(), t2BaseVersion + 1, versionTime);
        TransactionState txnB = makeVisibleBatchTxn(9002L, bothTables);
        addCommitInfo(txnB, GlobalStateMgrTestUtil.testTableId1, slaveT1Partition.getId(),
                t1BaseVersion + 2, versionTime);
        addCommitInfo(txnB, table2Id, slaveT2Partition.getId(), t2BaseVersion + 2, versionTime);
        TransactionState txnC = new TransactionState(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), 9003L, "replay_subset", null,
                deleteOnlySubset ? TransactionState.LoadJobSourceType.DELETE : TransactionState.LoadJobSourceType.FRONTEND,
                transactionSource, -1, 60_000);
        addCommitInfo(txnC, GlobalStateMgrTestUtil.testTableId1, slaveT1Partition.getId(),
                t1BaseVersion + 3, versionTime);

        TransactionStateBatch stateBatch = new TransactionStateBatch(Lists.newArrayList(txnA, txnB, txnC));
        stateBatch.setTransactionVisibleInfo();

        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return true;
            }
        };
        List<Long> loadRowsTxnIds = new ArrayList<>();
        new MockUp<AnalyzeMgr>() {
            @Mock
            public void updateLoadRows(TransactionState transactionState) {
                loadRowsTxnIds.add(transactionState.getTransactionId());
            }
        };

        slaveTransMgr.replayUpsertTransactionStateBatch(stateBatch);

        // both tables' visible versions advanced; table2 only by the two txns that write it
        assertEquals(t1BaseVersion + 3, slaveT1Partition.getVisibleVersion());
        assertEquals(t2BaseVersion + 2, slaveT2Partition.getVisibleVersion());
        // every txn of the batch updates load rows, as an individually published txn does
        assertEquals(Lists.newArrayList(9001L, 9002L, 9003L), loadRowsTxnIds);
        assertEquals(deleteOnlySubset, slaveTable1.hasDelete());
        Assertions.assertFalse(table2.hasDelete(), "the DELETE does not write table2");

        DatabaseTransactionMgr slaveDbTransMgr =
                slaveTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        assertEquals(TransactionStatus.VISIBLE, slaveDbTransMgr.getTransactionState(9001L).getTransactionStatus());
        assertEquals(TransactionStatus.VISIBLE, slaveDbTransMgr.getTransactionState(9002L).getTransactionStatus());
        assertEquals(TransactionStatus.VISIBLE, slaveDbTransMgr.getTransactionState(9003L).getTransactionStatus());
    }

    /**
     * StarRocksTest#12648: a follower replays one VISIBLE record of a transaction that wrote two partitions of a
     * table. The leader moved both partitions' visible versions under the table WRITE lock; the replay has to as
     * well, or a reader holding the table lock -- a query planning on the follower -- sees the transaction in one
     * partition and not in the other.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testReplayVisibleTransactionHoldsTableWriteLock(boolean lake) throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(slaveGlobalStateMgr);
        long dbId = GlobalStateMgrTestUtil.testDbId1;
        OlapTable table = (OlapTable) slaveGlobalStateMgr.getLocalMetastore()
                .getTable(dbId, GlobalStateMgrTestUtil.testTableId1);
        PhysicalPartition first = table.getPartition(GlobalStateMgrTestUtil.testPartition1)
                .getDefaultPhysicalPartition();
        long base = first.getVisibleVersion();

        // A second partition of the same table, at the same version.
        long partition2Id = 30001L;
        Partition partition2 = new Partition(partition2Id, partition2Id + 100, "p2",
                new MaterializedIndex(GlobalStateMgrTestUtil.testIndexId1, IndexState.NORMAL),
                new RandomDistributionInfo(10));
        PhysicalPartition second = partition2.getDefaultPhysicalPartition();
        second.updateVisibleVersion(base);
        second.setNextVersion(base + 1);
        table.getPartitionInfo().setDataProperty(partition2Id, DataProperty.DEFAULT_DATA_PROPERTY);
        table.getPartitionInfo().setReplicationNum(partition2Id, (short) 3);
        table.addPartition(partition2);

        TransactionState txn = new TransactionState(dbId, List.of(table.getId()), 97001L, "replay_two_partitions",
                null, TransactionState.LoadJobSourceType.FRONTEND, transactionSource, -1, 60_000);
        long now = System.currentTimeMillis();
        txn.setPrepareTime(now);
        txn.setCommitTime(now);
        txn.setFinishTime(now);
        txn.setTransactionStatus(TransactionStatus.VISIBLE);
        txn.setFinishState(new TxnFinishState());
        addCommitInfo(txn, table.getId(), first.getId(), base + 1, now);
        addCommitInfo(txn, table.getId(), second.getId(), base + 1, now);
        // What the follower reads back from the journal.
        TransactionState replayed = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(txn), TransactionState.class);

        if (lake) {
            new MockUp<Table>() {
                @Mock
                public boolean isCloudNativeTableOrMaterializedView() {
                    return true;
                }
            };
        }
        // Stop the replayer right after it has published the first of the two partitions.
        String replayerName = "follower-replayer";
        CountDownLatch onePublished = new CountDownLatch(1);
        CountDownLatch allowRest = new CountDownLatch(1);
        AtomicBoolean paused = new AtomicBoolean(false);
        new MockUp<PhysicalPartition>() {
            @Mock
            public void setVisibleVersion(Invocation invocation, long version, long time) throws InterruptedException {
                invocation.proceed(version, time);
                if (Thread.currentThread().getName().equals(replayerName) && paused.compareAndSet(false, true)) {
                    onePublished.countDown();
                    assertTrue(allowRest.await(10, TimeUnit.SECONDS));
                }
            }
        };

        DatabaseTransactionMgr mgr = slaveTransMgr.getDatabaseTransactionMgr(dbId);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread replayer = new Thread(() -> {
            try {
                mgr.replayUpsertTransactionState(replayed);
            } catch (Throwable t) {
                failure.set(t);
            }
        }, replayerName);
        replayer.start();
        try {
            assertTrue(onePublished.await(10, TimeUnit.SECONDS));
            // A query planning on the follower now asks for the table READ lock.
            Locker locker = new Locker();
            boolean locked = locker.tryLockTablesWithIntensiveDbLock(dbId, List.of(table.getId()), LockType.READ,
                    200, TimeUnit.MILLISECONDS);
            long seenFirst = first.getVisibleVersion();
            long seenSecond = second.getVisibleVersion();
            if (locked) {
                locker.unLockTablesWithIntensiveDbLock(dbId, List.of(table.getId()), LockType.READ);
            }
            Assertions.assertFalse(locked, "a reader holding the table lock got in between the partitions of one "
                    + "transaction and saw versions " + seenFirst + " and " + seenSecond);
        } finally {
            allowRest.countDown();
            replayer.join(10_000);
        }
        Assertions.assertFalse(replayer.isAlive());
        assertNull(failure.get());
        assertEquals(base + 1, first.getVisibleVersion());
        assertEquals(base + 1, second.getVisibleVersion());
        assertEquals(TransactionStatus.VISIBLE, mgr.getTransactionState(97001L).getTransactionStatus());
    }

    @Test
    public void testFinishTransactionBatchReturnsLatestStateBatch() throws StarRocksException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId6 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable6);
        long txnId7 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable7);
        long txnId8 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable8);
        TransactionState transactionState6 = masterDbTransMgr.getTransactionState(txnId6);
        TransactionState transactionState7 = masterDbTransMgr.getTransactionState(txnId7);
        TransactionState transactionState8 = masterDbTransMgr.getTransactionState(txnId8);

        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return true;
            }
        };

        TransactionStateBatch stateBatch = new TransactionStateBatch(
                List.of(transactionState6, transactionState7, transactionState8));
        Map<ComputeNode, List<Long>> nodeToTablets = Maps.newHashMap();
        nodeToTablets.put(new ComputeNode(10001L, "host", 9050), Lists.newArrayList(10002L));
        stateBatch.putBeTablets(10003L, nodeToTablets);

        TransactionStateBatch latestStateBatch =
                masterTransMgr.finishTransactionBatch(GlobalStateMgrTestUtil.testDbId1, stateBatch, null);

        Assertions.assertNotSame(stateBatch, latestStateBatch);
        assertEquals(TransactionStatus.COMMITTED, stateBatch.getTransactionStates().get(0).getTransactionStatus());
        assertEquals(TransactionStatus.VISIBLE, latestStateBatch.getTransactionStates().get(0).getTransactionStatus());
        Assertions.assertSame(stateBatch.getPartitionToTablets(), latestStateBatch.getPartitionToTablets());
        Assertions.assertSame(masterDbTransMgr.getTransactionState(txnId6), latestStateBatch.getTransactionStates().get(0));
        Assertions.assertSame(masterDbTransMgr.getTransactionState(txnId7), latestStateBatch.getTransactionStates().get(1));
        Assertions.assertSame(masterDbTransMgr.getTransactionState(txnId8), latestStateBatch.getTransactionStates().get(2));
    }

    @Test
    public void testFinishTransactionBatchEditLogException() throws StarRocksException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId6 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable6);
        long txnId7 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable7);
        long txnId8 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable8);
        TransactionStateBatch stateBatch = new TransactionStateBatch(List.of(
                masterDbTransMgr.getTransactionState(txnId6),
                masterDbTransMgr.getTransactionState(txnId7),
                masterDbTransMgr.getTransactionState(txnId8)));

        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return true;
            }
        };

        EditLog spyEditLog = spy(masterGlobalStateMgr.getEditLog());
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logInsertTransactionStateBatch(any(TransactionStateBatch.class), any());
        EditLog originalEditLog = replaceDatabaseTransactionMgrEditLog(masterDbTransMgr, spyEditLog);
        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> masterTransMgr.finishTransactionBatch(GlobalStateMgrTestUtil.testDbId1, stateBatch, null));
            assertEditLogWriteFailed(exception);
            assertEquals(TransactionStatus.COMMITTED, masterDbTransMgr.getTransactionState(txnId6).getTransactionStatus());
            assertEquals(TransactionStatus.COMMITTED, masterDbTransMgr.getTransactionState(txnId7).getTransactionStatus());
            assertEquals(TransactionStatus.COMMITTED, masterDbTransMgr.getTransactionState(txnId8).getTransactionStatus());
        } finally {
            replaceDatabaseTransactionMgrEditLog(masterDbTransMgr, originalEditLog);
        }
    }

    @Test
    public void testCommitPreparedTransactionCommitTimeIsStrictlyIncreasing() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        Database db = masterGlobalStateMgr.getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDbId1);
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long maxCommitTsBefore = System.currentTimeMillis() + TimeUnit.DAYS.toMillis(1);
        Deencapsulation.setField(masterDbTransMgr, "maxCommitTs", maxCommitTsBefore);
        long secondTableId = 20001L;
        long secondPartitionId = 20002L;
        long secondIndexId = secondTableId;
        long secondTabletId = 20003L;
        createSimpleOlapTable(db, secondTableId, "testTableCommitTime2", secondPartitionId,
                "testPartitionCommitTime2", secondIndexId, "testIndexCommitTime2", secondTabletId,
                GlobalStateMgrTestUtil.testStartVersion, 20004L, 20005L, 20006L);

        long transactionId1 = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                "test_commit_prepared_commit_time_1",
                transactionSource,
                TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        long transactionId2 = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(secondTableId),
                "test_commit_prepared_commit_time_2",
                transactionSource,
                TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

        masterTransMgr.prepareTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId1, -1,
                buildTabletCommitInfoList(), Lists.newArrayList(), null);
        masterTransMgr.prepareTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId2, -1,
                buildTabletCommitInfoList(secondTabletId), Lists.newArrayList(), null);

        CountDownLatch firstPersistEntered = new CountDownLatch(1);
        CountDownLatch releasePersist = new CountDownLatch(1);
        CountDownLatch secondPersistEntered = new CountDownLatch(1);
        AtomicInteger persistCallCount = new AtomicInteger(0);
        try {
            new MockUp<EditLog>() {
                @Mock
                public void logInsertTransactionState(TransactionState transactionState, WALApplier walApplier)
                        throws InterruptedException {
                    if (persistCallCount.incrementAndGet() == 1) {
                        firstPersistEntered.countDown();
                        assertTrue(releasePersist.await(10, TimeUnit.SECONDS));
                    } else {
                        secondPersistEntered.countDown();
                    }
                    if (walApplier != null) {
                        walApplier.apply(transactionState);
                    }
                }
            };

            Throwable[] errors = new Throwable[2];
            Thread thread1 = new Thread(() -> {
                try {
                    masterTransMgr.commitPreparedTransaction(db, transactionId1, 1000L);
                } catch (Throwable t) {
                    errors[0] = t;
                }
            });
            Thread thread2 = new Thread(() -> {
                try {
                    masterTransMgr.commitPreparedTransaction(db, transactionId2, 1000L);
                } catch (Throwable t) {
                    errors[1] = t;
                }
            });

            thread1.start();
            assertTrue(firstPersistEntered.await(10, TimeUnit.SECONDS));
            thread2.start();
            assertTrue(secondPersistEntered.await(10, TimeUnit.SECONDS));

            thread2.join(5000);
            releasePersist.countDown();
            thread1.join(5000);

            assertPublishTimeoutOrNull(errors[0]);
            assertPublishTimeoutOrNull(errors[1]);

            TransactionState transactionState1 = masterDbTransMgr.getTransactionState(transactionId1);
            TransactionState transactionState2 = masterDbTransMgr.getTransactionState(transactionId2);
            assertEquals(TransactionStatus.COMMITTED, transactionState1.getTransactionStatus());
            assertEquals(TransactionStatus.COMMITTED, transactionState2.getTransactionStatus());
            assertEquals(2, Sets.newHashSet(transactionState1.getCommitTime(), transactionState2.getCommitTime()).size());
            assertEquals(1, Math.abs(transactionState1.getCommitTime() - transactionState2.getCommitTime()));
            assertTrue(transactionState1.getCommitTime() > maxCommitTsBefore);
            assertTrue(transactionState2.getCommitTime() > maxCommitTsBefore);
        } finally {
            releasePersist.countDown();
        }
    }

    // Race between commitPreparedTransaction and abortTransaction: abort holds a
    // local reference to the original (PREPARED) TransactionState that it read
    // outside the per-txn writeLock; if a concurrent commit upserts a fresh
    // TransactionState object into idToRunningTransactionState before abort
    // acquires the writeLock, abort must NOT proceed to COW from the stale
    // local reference and overwrite the committed map entry with an ABORTED
    // state carrying version=-1. See lake-mode-commit-abort race report.
    @Test
    public void testAbortRaceWithConcurrentCommitDoesNotOverwriteCommittedState() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        Database db = masterGlobalStateMgr.getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDbId1);
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);

        long raceTxnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                "test_commit_abort_race_" + System.nanoTime(),
                transactionSource,
                TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        masterTransMgr.prepareTransaction(GlobalStateMgrTestUtil.testDbId1, raceTxnId, -1,
                buildTabletCommitInfoList(), Lists.newArrayList(), null);

        TransactionState objectA = masterDbTransMgr.getTransactionState(raceTxnId);
        assertNotNull(objectA);
        assertEquals(TransactionStatus.PREPARED, objectA.getTransactionStatus());

        CountDownLatch abortReachedWriteLock = new CountDownLatch(1);
        CountDownLatch commitCompleted = new CountDownLatch(1);
        AtomicReference<Thread> abortThreadRef = new AtomicReference<>();
        AtomicBoolean abortPastWriteLock = new AtomicBoolean(false);

        // Intercept TransactionState.writeLock() only for the abort thread on
        // the racing txn id, so the test can let the commit thread upsert a
        // brand-new COMMITTED state object into the running map before abort
        // acquires the per-txn writeLock and reads from its stale local ref.
        // The mock signature must match the original (no `throws InterruptedException`)
        // — wrap the latch wait in unchecked Exception. Maven surefire runs each
        // test class in its own JVM (reuseForks=false), so MockUp lifetime is
        // bounded by the JVM and does not leak to other classes.
        new MockUp<TransactionState>() {
            @Mock
            public void writeLock(Invocation inv) {
                TransactionState ts = (TransactionState) inv.getInvokedInstance();
                if (Thread.currentThread() == abortThreadRef.get()
                        && ts.getTransactionId() == raceTxnId
                        && abortPastWriteLock.compareAndSet(false, true)) {
                    abortReachedWriteLock.countDown();
                    try {
                        if (!commitCompleted.await(10, TimeUnit.SECONDS)) {
                            throw new RuntimeException("commit did not complete within 10s");
                        }
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(ie);
                    }
                }
                inv.proceed();
            }
        };

        Throwable[] abortError = new Throwable[1];
        Thread abortThread = new Thread(() -> {
            try {
                masterDbTransMgr.abortTransaction(raceTxnId, true, "race-fake-timeout", null,
                        Lists.newArrayList(), Lists.newArrayList());
            } catch (Throwable t) {
                abortError[0] = t;
            }
        }, "abort-race-thread");
        abortThreadRef.set(abortThread);
        try {
            abortThread.start();

            // Wait until abort thread has captured the local stale ref to object A
            // (after readUnlock at the top of abortTransaction) and is parked just
            // before transactionState.writeLock().
            assertTrue(abortReachedWriteLock.await(10, TimeUnit.SECONDS),
                    "abort thread did not reach writeLock in time");

            // Run commit to completion on the main thread. After this returns,
            // idToRunningTransactionState[raceTxnId] holds a brand-new
            // TransactionState (status=COMMITTED), not the object A captured above.
            // commitPreparedTransaction upserts the COMMITTED state into the running
            // map before it waits for publish; in UT there is no publish daemon, so
            // the publish-wait always times out with a "publish timeout" StarRocksException.
            // That timeout is expected and harmless here — the COMMITTED map entry is
            // already in place — so tolerate it exactly like the sibling commit-race test.
            try {
                masterTransMgr.commitPreparedTransaction(db, raceTxnId, 1000L);
            } catch (Throwable t) {
                assertPublishTimeoutOrNull(t);
            }

            TransactionState mapEntryAfterCommit = masterDbTransMgr.getTransactionState(raceTxnId);
            assertNotNull(mapEntryAfterCommit);
            assertEquals(TransactionStatus.COMMITTED, mapEntryAfterCommit.getTransactionStatus());
            Assertions.assertNotSame(objectA, mapEntryAfterCommit,
                    "commit should have upserted a new TransactionState object into the running map");

            // Release abort: it will now acquire the writeLock and either
            //   (fixed)   re-read idToRunningTransactionState, see COMMITTED, and
            //             refuse to abort (throwing TransactionAlreadyCommitException), or
            //   (buggy)   COW from the stale object A (status=PREPARED), flip to
            //             ABORTED, and overwrite the committed map entry.
            commitCompleted.countDown();
            abortThread.join(10_000);
            Assertions.assertFalse(abortThread.isAlive(), "abort thread should have terminated");

            if (abortError[0] != null) {
                Throwable cause = abortError[0];
                while (cause != null && !(cause instanceof TransactionAlreadyCommitException)) {
                    cause = cause.getCause();
                }
                assertNotNull(cause, "abort error must be (caused by) TransactionAlreadyCommitException, got "
                        + abortError[0]);
            }

            // The committed map entry MUST NOT have been overwritten with ABORTED,
            // and the partition commit version produced by commit MUST survive.
            TransactionState finalState = masterDbTransMgr.getTransactionState(raceTxnId);
            assertNotNull(finalState);
            assertEquals(TransactionStatus.COMMITTED, finalState.getTransactionStatus(),
                    "stale-ref race must not overwrite the committed entry with ABORTED");

            TableCommitInfo tci = finalState.getIdToTableCommitInfos().get(GlobalStateMgrTestUtil.testTableId1);
            assertNotNull(tci, "committed state must keep its table commit info");
            Assertions.assertFalse(tci.getIdToPartitionCommitInfo().isEmpty(),
                    "committed state must keep at least one partition commit info");
            for (PartitionCommitInfo pci : tci.getIdToPartitionCommitInfo().values()) {
                Assertions.assertTrue(pci.getVersion() > 0,
                        "committed partition version must remain positive (not -1 from abort COW), got "
                                + pci.getVersion());
            }
        } finally {
            // Ensure no thread is left waiting on the latch if the test errored.
            commitCompleted.countDown();
            abortThread.join(5_000);
        }
    }

    // The other order of the race above (StarRocksTest#12666): COMMIT and ROLLBACK sent together to a PREPARED
    // transaction, and the rollback takes the transaction lock first, after the commit has looked the transaction
    // up. The commit must fail on the ABORTED state. It used to check and copy the PREPARED object it had looked
    // up and store a COMMITTED state over the abort, while the abort had already told the backends to delete the
    // load's txn logs and segments: publish never finished, or the data became visible without its files.
    @Test
    public void testCommitPreparedLosingRaceToRollbackKeepsTxnAborted() throws Exception {
        Database db = masterGlobalStateMgr.getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDbId1);
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        int runningTxnNumsBefore = dbTxnMgr.getRunningTxnNums();
        long nextVersionBefore = racePartition().getNextVersion();

        long txnId = beginStreamLoadTxn("test_commit_rollback_race_");
        masterTransMgr.prepareTransaction(GlobalStateMgrTestUtil.testDbId1, txnId, -1,
                buildTabletCommitInfoList(), Lists.newArrayList(), null);
        assertEquals(TransactionStatus.PREPARED, dbTxnMgr.getTransactionState(txnId).getTransactionStatus());

        Throwable[] errors = raceWithRollback(dbTxnMgr, txnId, () -> {
            masterTransMgr.commitPreparedTransaction(db, txnId, 1000L);
            return null;
        });

        assertTxnStaysAborted(dbTxnMgr, txnId, runningTxnNumsBefore, nextVersionBefore);
        assertNull(errors[1], "the rollback must succeed");
        assertTrue(errors[0] instanceof TransactionCommitFailedException, "the commit must fail, got " + errors[0]);
    }

    // The same race one step earlier: the rollback lands after prepare has looked the transaction up. Prepare must
    // fail on the ABORTED state; storing PREPARED over the abort would let a later commit publish a load whose files
    // the abort has removed.
    @Test
    public void testPrepareLosingRaceToRollbackKeepsTxnAborted() throws Exception {
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        int runningTxnNumsBefore = dbTxnMgr.getRunningTxnNums();
        long nextVersionBefore = racePartition().getNextVersion();

        long txnId = beginStreamLoadTxn("test_prepare_rollback_race_");

        Throwable[] errors = raceWithRollback(dbTxnMgr, txnId, () -> {
            masterTransMgr.prepareTransaction(GlobalStateMgrTestUtil.testDbId1, txnId, -1,
                    buildTabletCommitInfoList(), Lists.newArrayList(), null);
            return null;
        });

        assertTxnStaysAborted(dbTxnMgr, txnId, runningTxnNumsBefore, nextVersionBefore);
        assertNull(errors[1], "the rollback must succeed");
        assertTrue(errors[0] instanceof TransactionCommitFailedException, "the prepare must fail, got " + errors[0]);
    }

    // A one-step commit (prepare and commit in one call, as a plain load does) racing an abort, such as the one the
    // timeout checker or a cancel sends. Checking the latest state in the commit step alone is not enough: the
    // prepare step would store PREPARED over the abort, and the commit step would then commit that PREPARED state.
    @Test
    public void testOneStepCommitLosingRaceToAbortKeepsTxnAborted() throws Exception {
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        int runningTxnNumsBefore = dbTxnMgr.getRunningTxnNums();
        long nextVersionBefore = racePartition().getNextVersion();

        long txnId = beginStreamLoadTxn("test_one_step_commit_abort_race_");

        Throwable[] errors = raceWithRollback(dbTxnMgr, txnId, () -> masterTransMgr.commitTransaction(
                GlobalStateMgrTestUtil.testDbId1, txnId, buildTabletCommitInfoList(), Lists.newArrayList(), null));

        assertTxnStaysAborted(dbTxnMgr, txnId, runningTxnNumsBefore, nextVersionBefore);
        assertNull(errors[1], "the abort must succeed");
        assertTrue(errors[0] instanceof TransactionCommitFailedException, "the commit must fail, got " + errors[0]);
    }

    // The rollback aborts the transaction and the label cleaner then drops it, both after the commit has looked it
    // up. The commit must report the transaction as not found: falling back to the PREPARED copy it looked up would
    // bring back, as COMMITTED, a load whose files the abort has already removed.
    @Test
    public void testCommitPreparedLosingRaceToAbortAndLabelCleanupReportsNotFound() throws Exception {
        Database db = masterGlobalStateMgr.getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDbId1);
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        int runningTxnNumsBefore = dbTxnMgr.getRunningTxnNums();
        long nextVersionBefore = racePartition().getNextVersion();

        long txnId = beginStreamLoadTxn("test_commit_rollback_cleanup_race_");
        masterTransMgr.prepareTransaction(GlobalStateMgrTestUtil.testDbId1, txnId, -1,
                buildTabletCommitInfoList(), Lists.newArrayList(), null);

        // An hour from now every finished transaction has outlived label_keep_max_second, so the cleaner drops them all.
        Throwable[] errors = raceWithRollback(dbTxnMgr, txnId, () -> {
            masterTransMgr.commitPreparedTransaction(db, txnId, 1000L);
            return null;
        }, () -> dbTxnMgr.removeExpiredTxns(System.currentTimeMillis() + 3_600_000L));

        assertNull(errors[1], "the rollback must succeed");
        assertTrue(errors[0] instanceof TransactionNotFoundException, "the commit must fail, got " + errors[0]);
        assertNull(dbTxnMgr.getTransactionState(txnId), "the dropped transaction must not come back");
        assertEquals(runningTxnNumsBefore, dbTxnMgr.getRunningTxnNums(),
                "the dropped transaction must not be back among the running ones");
        assertEquals(nextVersionBefore, racePartition().getNextVersion(),
                "no partition version may be handed to the dropped transaction");
    }

    private long beginStreamLoadTxn(String labelPrefix) throws Exception {
        return masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), labelPrefix + System.nanoTime(),
                transactionSource, TransactionState.LoadJobSourceType.BACKEND_STREAMING,
                Config.stream_load_default_timeout_second);
    }

    private PhysicalPartition racePartition() {
        OlapTable table = (OlapTable) masterGlobalStateMgr.getLocalMetastore().getTable(
                GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1);
        return table.getPartition(GlobalStateMgrTestUtil.testPartition1).getDefaultPhysicalPartition();
    }

    // Runs stateChange on its own thread and parks it at its first write lock on txnId, that is after it has looked
    // the transaction up and before it holds the transaction lock. A rollback then aborts the transaction from a
    // third thread, and the parked thread goes on once the ABORTED state is stored. The rollback cannot run on the
    // test thread: OlapTable's postAbort takes a table read lock, which a parked prepare or commit holds in write
    // mode until it returns.
    // Returns {error of stateChange, error of the rollback}, null where the call succeeded.
    private Throwable[] raceWithRollback(DatabaseTransactionMgr dbTxnMgr, long txnId, Callable<?> stateChange)
            throws InterruptedException {
        return raceWithRollback(dbTxnMgr, txnId, stateChange, () -> {});
    }

    // Same, and the parked thread runs beforeRelease once the ABORTED state is stored, before it goes on.
    private Throwable[] raceWithRollback(DatabaseTransactionMgr dbTxnMgr, long txnId, Callable<?> stateChange,
                                         Runnable beforeRelease) throws InterruptedException {
        AtomicReference<Thread> racerRef = new AtomicReference<>();
        AtomicBoolean parked = new AtomicBoolean(false);
        CountDownLatch racerLookedUpTxn = new CountDownLatch(1);
        // The mock acts only on the racing thread, which is dead once this method returns, so it does not affect
        // the tests that run after this one.
        new MockUp<TransactionState>() {
            @Mock
            public void writeLock(Invocation inv) {
                TransactionState ts = inv.getInvokedInstance();
                if (Thread.currentThread() == racerRef.get() && ts.getTransactionId() == txnId
                        && parked.compareAndSet(false, true)) {
                    racerLookedUpTxn.countDown();
                    awaitTxnStatus(dbTxnMgr, txnId, TransactionStatus.ABORTED);
                    beforeRelease.run();
                }
                inv.proceed();
            }
        };

        Throwable[] errors = new Throwable[2];
        Thread racer = new Thread(() -> {
            try {
                stateChange.call();
            } catch (Throwable t) {
                errors[0] = t;
            }
        }, "txn-race-state-change");
        Thread rollback = new Thread(() -> {
            try {
                dbTxnMgr.abortTransaction(txnId, true, "User Aborted", null,
                        Lists.newArrayList(), Lists.newArrayList());
            } catch (Throwable t) {
                errors[1] = t;
            }
        }, "txn-race-rollback");
        racerRef.set(racer);
        racer.start();
        assertTrue(racerLookedUpTxn.await(10, TimeUnit.SECONDS), "the racing thread did not reach the txn lock");
        rollback.start();
        racer.join(30_000);
        rollback.join(30_000);
        assertFalse(racer.isAlive(), "the racing thread did not finish");
        assertFalse(rollback.isAlive(), "the rollback did not finish");
        return errors;
    }

    private static void awaitTxnStatus(DatabaseTransactionMgr dbTxnMgr, long txnId, TransactionStatus status) {
        long deadline = System.currentTimeMillis() + 10_000;
        while (dbTxnMgr.getTransactionState(txnId).getTransactionStatus() != status) {
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("transaction " + txnId + " did not reach " + status);
            }
            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }

    private void assertTxnStaysAborted(DatabaseTransactionMgr dbTxnMgr, long txnId, int runningTxnNumsBefore,
                                       long nextVersionBefore) {
        TransactionState state = dbTxnMgr.getTransactionState(txnId);
        assertEquals(TransactionStatus.ABORTED, state.getTransactionStatus(), "the abort must stand");
        assertEquals("User Aborted", state.getReason());
        assertTrue(dbTxnMgr.getCommittedTxnList().stream().noneMatch(txn -> txn.getTransactionId() == txnId),
                "an aborted transaction must not be queued for publish");
        assertEquals(runningTxnNumsBefore, dbTxnMgr.getRunningTxnNums(),
                "the aborted transaction must not be back among the running ones");
        assertEquals(nextVersionBefore, racePartition().getNextVersion(),
                "no partition version may be handed to the aborted transaction");
    }

    // StarRocksTest#12762: the commit of a routine load task reached COMMITTED but its reply was lost, so the backend
    // rolls the transaction back. The refused abort must not keep the job's write lock: the publish of this
    // transaction and the commit of the job's next task wait for that lock while holding the table lock.
    @Test
    public void testRefusedAbortOfCommittedRoutineLoadTxnReleasesJobLock() throws Exception {
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        KafkaRoutineLoadJob job = addRoutineLoadJob(20100);
        UUID taskId = UUID.randomUUID();
        long txnId = beginRoutineLoadTaskTxn(job, taskId);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, txnId, buildTabletCommitInfoList(),
                Lists.newArrayList(), routineLoadAttachment(job, taskId));
        assertEquals(TransactionStatus.COMMITTED, dbTxnMgr.getTransactionState(txnId).getTransactionStatus());
        assertJobLockFree(job);

        assertThrows(TransactionAlreadyCommitException.class,
                () -> dbTxnMgr.abortTransaction(txnId, "commit reply lost", null));

        assertJobLockFree(job);
        assertEquals(TransactionStatus.COMMITTED, dbTxnMgr.getTransactionState(txnId).getTransactionStatus());
        assertEquals(0L, routineLoadTaskCount(job, "abortedTaskNum"), "no task was aborted");
    }

    // A rollback from the backend and the timeout checker abort the same transaction. The one that gets the
    // transaction lock second finds it ABORTED, which is not an error, and must not keep the job's write lock.
    @Test
    public void testSecondOfTwoConcurrentRoutineLoadAbortsReleasesJobLock() throws Exception {
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        KafkaRoutineLoadJob job = addRoutineLoadJob(20101);
        long txnId = beginRoutineLoadTaskTxn(job, UUID.randomUUID());

        Throwable[] errors = raceWithRollback(dbTxnMgr, txnId, () -> {
            dbTxnMgr.abortTransaction(txnId, "transaction timeout", null);
            return null;
        });

        assertNull(errors[0], "the abort that finds the transaction ABORTED must return normally");
        assertNull(errors[1], "the first abort must succeed");
        assertEquals(TransactionStatus.ABORTED, dbTxnMgr.getTransactionState(txnId).getTransactionStatus());
        assertJobLockFree(job);
        assertEquals(1L, routineLoadTaskCount(job, "abortedTaskNum"), "only the abort that took effect counts");
    }

    // An abort with abortPrepared=false leaves a PREPARED transaction alone. Routine load does not take this path
    // today: its only caller, abortTxnWhenCoordinateBeDown, picks transactions coordinated by a BE, and routine load
    // transactions are coordinated by the FE. The declined abort must still not keep the job's write lock.
    @Test
    public void testDeclinedAbortOfPreparedRoutineLoadTxnReleasesJobLock() throws Exception {
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        KafkaRoutineLoadJob job = addRoutineLoadJob(20102);
        UUID taskId = UUID.randomUUID();
        long txnId = beginRoutineLoadTaskTxn(job, taskId);
        masterTransMgr.prepareTransaction(GlobalStateMgrTestUtil.testDbId1, txnId, -1, buildTabletCommitInfoList(),
                Lists.newArrayList(), routineLoadAttachment(job, taskId));

        dbTxnMgr.abortTransaction(txnId, false, "coordinate BE is down", null,
                Lists.newArrayList(), Lists.newArrayList());

        assertJobLockFree(job);
        assertEquals(TransactionStatus.PREPARED, dbTxnMgr.getTransactionState(txnId).getTransactionStatus());
        assertEquals(0L, routineLoadTaskCount(job, "abortedTaskNum"), "no task was aborted");
    }

    // The abort passed beforeAborted and failed to write the edit log, so afterAborted does not run.
    @Test
    public void testRoutineLoadAbortEditLogFailureReleasesJobLock() throws Exception {
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        KafkaRoutineLoadJob job = addRoutineLoadJob(20103);
        long txnId = beginRoutineLoadTaskTxn(job, UUID.randomUUID());

        assertFailsOnTxnEditLogWrite(dbTxnMgr, () -> dbTxnMgr.abortTransaction(txnId, "rollback", null));

        assertJobLockFree(job);
        assertEquals(TransactionStatus.PREPARE, dbTxnMgr.getTransactionState(txnId).getTransactionStatus());
        assertEquals(0L, routineLoadTaskCount(job, "abortedTaskNum"), "the failed abort must not count");

        // A retry takes the lock again and releases it through afterAborted.
        dbTxnMgr.abortTransaction(txnId, "rollback", null);
        assertEquals(TransactionStatus.ABORTED, dbTxnMgr.getTransactionState(txnId).getTransactionStatus());
        assertJobLockFree(job);
        assertEquals(1L, routineLoadTaskCount(job, "abortedTaskNum"));
    }

    // The commit passed beforeCommitted and failed to write the edit log, so afterCommitted does not run.
    @Test
    public void testRoutineLoadCommitEditLogFailureReleasesJobLock() throws Exception {
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        KafkaRoutineLoadJob job = addRoutineLoadJob(20104);
        UUID taskId = UUID.randomUUID();
        long txnId = beginRoutineLoadTaskTxn(job, taskId);

        assertFailsOnTxnEditLogWrite(dbTxnMgr, () -> masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1,
                txnId, buildTabletCommitInfoList(), Lists.newArrayList(), routineLoadAttachment(job, taskId)));

        assertJobLockFree(job);
        assertEquals(TransactionStatus.PREPARED, dbTxnMgr.getTransactionState(txnId).getTransactionStatus());
        assertEquals(0L, routineLoadTaskCount(job, "committedTaskNum"), "the failed commit must not count");

        // A retry takes the lock again and releases it through afterCommitted.
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, txnId, buildTabletCommitInfoList(),
                Lists.newArrayList(), routineLoadAttachment(job, taskId));
        assertEquals(TransactionStatus.COMMITTED, dbTxnMgr.getTransactionState(txnId).getTransactionStatus());
        assertJobLockFree(job);
        assertEquals(1L, routineLoadTaskCount(job, "committedTaskNum"));
    }

    // The commit of a transaction that was never prepared passes beforeCommitted and then leaves the transaction as it
    // was, so afterCommitted does not run.
    @Test
    public void testRoutineLoadCommitThatDoesNotMoveTxnReleasesJobLock() throws Exception {
        Database db = masterGlobalStateMgr.getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDbId1);
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        KafkaRoutineLoadJob job = addRoutineLoadJob(20105);
        long txnId = beginRoutineLoadTaskTxn(job, UUID.randomUUID());

        assertThrows(TransactionCommitFailedException.class,
                () -> masterTransMgr.commitPreparedTransaction(db, txnId, 1000L));

        assertJobLockFree(job);
        assertEquals(TransactionStatus.PREPARE, dbTxnMgr.getTransactionState(txnId).getTransactionStatus());
        assertEquals(0L, routineLoadTaskCount(job, "committedTaskNum"), "the commit did not happen");
    }

    // A callback that fails while it is told about the abandoned change must not replace the error that stopped the
    // change, and the transaction lock must still be released.
    @Test
    public void testFailingCallbackOnAbandonedTransformKeepsErrorAndReleasesTxnLock() throws Exception {
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId = beginStreamLoadTxn("test_abandon_failing_callback_");
        long callbackId = 20106;
        dbTxnMgr.getTransactionState(txnId).addCallbackId(callbackId);
        AtomicInteger abandonedCalls = new AtomicInteger(0);
        masterTransMgr.getCallbackFactory().addCallback(new AbstractTxnStateChangeCallback() {
            @Override
            public long getId() {
                return callbackId;
            }

            @Override
            public void onStateTransformAbandoned(TransactionState txnState, TransactionStatus targetStatus) {
                abandonedCalls.incrementAndGet();
                throw new IllegalStateException("callback failed");
            }
        });

        assertFailsOnTxnEditLogWrite(dbTxnMgr, () -> dbTxnMgr.abortTransaction(txnId, "rollback", null));

        assertEquals(1, abandonedCalls.get());
        ReentrantReadWriteLock txnLock = Deencapsulation.getField(dbTxnMgr.getTransactionState(txnId), "txnLock");
        assertFalse(txnLock.isWriteLocked(), "the transaction lock must not stay held");
    }

    // STOP ROUTINE LOAD unregisters the job while it holds the job's write lock, and a rollback of one of the job's
    // transactions waits in beforeAborted for that lock. The abort then goes through for a job that is no longer
    // registered, and the lock that its beforeAborted took must still be released.
    @Test
    public void testAbortReleasesLockOfRoutineLoadJobUnregisteredMeanwhile() throws Exception {
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        KafkaRoutineLoadJob job = addRoutineLoadJob(20107);
        long txnId = beginRoutineLoadTaskTxn(job, UUID.randomUUID());
        ReentrantReadWriteLock jobLock = Deencapsulation.getField(job, "lock");
        AtomicReference<Throwable> abortError = new AtomicReference<>();
        Thread rollback = new Thread(() -> {
            try {
                dbTxnMgr.abortTransaction(txnId, "rollback", null);
            } catch (Throwable t) {
                abortError.set(t);
            }
        }, "rollback-of-stopping-job");

        jobLock.writeLock().lock();
        try {
            rollback.start();
            long deadline = System.currentTimeMillis() + 10_000L;
            while (!jobLock.hasQueuedThread(rollback)) {
                assertTrue(System.currentTimeMillis() < deadline, "the rollback must wait for the job's lock");
                Thread.sleep(10);
            }
            // what STOP ROUTINE LOAD does under the job's lock when the job reaches a final state
            masterTransMgr.getCallbackFactory().removeCallback(job.getId());
        } finally {
            jobLock.writeLock().unlock();
        }
        rollback.join(10_000L);

        assertFalse(rollback.isAlive(), "the rollback must finish");
        assertNull(abortError.get(), "the abort must go through");
        assertEquals(TransactionStatus.ABORTED, dbTxnMgr.getTransactionState(txnId).getTransactionStatus());
        assertJobLockFree(job);
        assertEquals(0L, routineLoadTaskCount(job, "abortedTaskNum"), "afterAborted does not run for an unregistered job");
    }

    // The job's beforeAborted locks the job, then another callback of the same transaction refuses the abort in its
    // beforeAborted. The abort fails before afterAborted, so the job's lock must already be released, and the
    // transaction, which stays as it was, must not be counted as failed.
    @Test
    public void testRefusingBeforeOfAnotherCallbackReleasesRoutineLoadJobLock() throws Exception {
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        KafkaRoutineLoadJob job = addRoutineLoadJob(20108);
        long txnId = beginRoutineLoadTaskTxn(job, UUID.randomUUID());
        long refusingCallbackId = 20109;
        dbTxnMgr.getTransactionState(txnId).addCallbackId(refusingCallbackId);
        masterTransMgr.getCallbackFactory().addCallback(new AbstractTxnStateChangeCallback() {
            @Override
            public long getId() {
                return refusingCallbackId;
            }

            @Override
            public void beforeAborted(TransactionState txnState) throws TransactionException {
                throw new TransactionException("abort refused");
            }
        });

        long failedTxns = MetricRepo.COUNTER_TXN_FAILED.getValueLeader();

        assertThrows(TransactionException.class, () -> dbTxnMgr.abortTransaction(txnId, "rollback", null));

        assertJobLockFree(job);
        assertEquals(TransactionStatus.PREPARE, dbTxnMgr.getTransactionState(txnId).getTransactionStatus());
        assertEquals(0L, routineLoadTaskCount(job, "abortedTaskNum"), "the abort did not happen");
        assertEquals(failedTxns, MetricRepo.COUNTER_TXN_FAILED.getValueLeader().longValue(),
                "a refused abort does not count a failed transaction");
    }

    // Two other callbacks of the same transaction fail in afterAborted, with the same exception, before the job's turn
    // comes. The job's afterAborted must still run and release the job's lock.
    @Test
    public void testFailingAfterOfOtherCallbacksStillReleasesRoutineLoadJobLock() throws Exception {
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        KafkaRoutineLoadJob job = addRoutineLoadJob(20110);
        IllegalStateException sharedFailure = new IllegalStateException("callback failed");
        long firstFailingCallbackId = 20111;
        long secondFailingCallbackId = 20113;
        addCallbackFailingInAfterAborted(firstFailingCallbackId, sharedFailure);
        addCallbackFailingInAfterAborted(secondFailingCallbackId, sharedFailure);
        // The transaction is begun with the failing callbacks first, so the job's callback comes after them.
        long txnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), "job_lock_label_" + job.getId(), null,
                transactionSource, TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK, firstFailingCallbackId,
                Config.stream_load_default_timeout_second);
        dbTxnMgr.getTransactionState(txnId).addCallbackId(secondFailingCallbackId);
        dbTxnMgr.getTransactionState(txnId).addCallbackId(job.getId());
        KafkaTaskInfo task = new KafkaTaskInfo(UUID.randomUUID(), job, 10000, 0, Map.of(0, 100L), 60000);
        Deencapsulation.setField(task, "txnId", txnId);
        Deencapsulation.setField(job, "routineLoadTaskInfoList", Lists.newArrayList(task));

        dbTxnMgr.abortTransaction(txnId, "rollback", null);

        assertEquals(TransactionStatus.ABORTED, dbTxnMgr.getTransactionState(txnId).getTransactionStatus());
        assertJobLockFree(job);
        assertEquals(1L, routineLoadTaskCount(job, "abortedTaskNum"), "the job's afterAborted ran");
    }

    // A stream load begins its transaction before it registers its task as the transaction's callback, so a rollback
    // by label can look for the callback before it exists. A callback registered while the abort is written to the
    // edit log must still get afterAborted, as it did when the callbacks were looked up by id.
    @Test
    public void testCallbackRegisteredDuringAbortGetsAfterAborted() throws Exception {
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long lateCallbackId = 20112;
        long txnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), "late_callback_label", null,
                transactionSource, TransactionState.LoadJobSourceType.FRONTEND_STREAMING, lateCallbackId,
                Config.stream_load_default_timeout_second);
        AtomicInteger afterAbortedCalls = new AtomicInteger(0);
        TxnStateChangeCallback lateCallback = new AbstractTxnStateChangeCallback() {
            @Override
            public long getId() {
                return lateCallbackId;
            }

            @Override
            public void afterAborted(TransactionState txnState, String txnStatusChangeReason) {
                afterAbortedCalls.incrementAndGet();
            }
        };
        EditLog spyEditLog = spy(masterGlobalStateMgr.getEditLog());
        doAnswer(invocation -> {
            masterTransMgr.getCallbackFactory().addCallback(lateCallback);
            return invocation.callRealMethod();
        }).when(spyEditLog).logInsertTransactionState(any(TransactionState.class), any());
        EditLog originalEditLog = replaceDatabaseTransactionMgrEditLog(dbTxnMgr, spyEditLog);
        try {
            dbTxnMgr.abortTransaction(txnId, "cancelled by label", null);
        } finally {
            replaceDatabaseTransactionMgrEditLog(dbTxnMgr, originalEditLog);
        }

        assertEquals(TransactionStatus.ABORTED, dbTxnMgr.getTransactionState(txnId).getTransactionStatus());
        assertEquals(1, afterAbortedCalls.get(), "the callback registered during the abort gets afterAborted");
    }

    private void addCallbackFailingInAfterAborted(long callbackId, RuntimeException failure) {
        masterTransMgr.getCallbackFactory().addCallback(new AbstractTxnStateChangeCallback() {
            @Override
            public long getId() {
                return callbackId;
            }

            @Override
            public void afterAborted(TransactionState txnState, String txnStatusChangeReason) {
                throw failure;
            }
        });
    }

    private KafkaRoutineLoadJob addRoutineLoadJob(long jobId) {
        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(jobId, "job_lock_" + jobId, GlobalStateMgrTestUtil.testDbId1,
                GlobalStateMgrTestUtil.testTableId1, "broker:9092", "topic");
        masterTransMgr.getCallbackFactory().addCallback(job);
        return job;
    }

    // Begins a transaction for the job and gives the job one task on it, as the task scheduler does.
    private long beginRoutineLoadTaskTxn(KafkaRoutineLoadJob job, UUID taskId) throws Exception {
        long txnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), "job_lock_label_" + job.getId(), null,
                transactionSource, TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK, job.getId(),
                Config.stream_load_default_timeout_second);
        KafkaTaskInfo task = new KafkaTaskInfo(taskId, job, 10000, 0, Map.of(0, 100L), 60000);
        Deencapsulation.setField(task, "txnId", txnId);
        Deencapsulation.setField(job, "routineLoadTaskInfoList", Lists.newArrayList(task));
        return txnId;
    }

    private static RLTaskTxnCommitAttachment routineLoadAttachment(KafkaRoutineLoadJob job, UUID taskId) {
        return new RLTaskTxnCommitAttachment(emptyKafkaRoutineLoadAttachment(job.getId(), taskId, 0));
    }

    private static void assertJobLockFree(KafkaRoutineLoadJob job) {
        ReentrantReadWriteLock lock = Deencapsulation.getField(job, "lock");
        assertFalse(lock.isWriteLocked(), "the routine load job's write lock must not stay held");
    }

    private static long routineLoadTaskCount(KafkaRoutineLoadJob job, String counterField) {
        Long count = Deencapsulation.getField(job, counterField);
        return count;
    }

    // Runs action while writing a transaction state to the edit log fails, and checks that it fails with that error.
    private void assertFailsOnTxnEditLogWrite(DatabaseTransactionMgr dbTxnMgr, Executable action) {
        EditLog spyEditLog = spy(masterGlobalStateMgr.getEditLog());
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logInsertTransactionState(any(TransactionState.class), any());
        EditLog originalEditLog = replaceDatabaseTransactionMgrEditLog(dbTxnMgr, spyEditLog);
        try {
            assertEditLogWriteFailed(assertThrows(RuntimeException.class, action));
        } finally {
            replaceDatabaseTransactionMgrEditLog(dbTxnMgr, originalEditLog);
        }
    }

    @Test
    public void testPublishVersionMissing() throws StarRocksException {

        // begin transaction
        long transactionId1 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable9,
                        transactionSource,
                        TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

        // commit a transaction
        TabletCommitInfo tabletCommitInfo1 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1,
                GlobalStateMgrTestUtil.testBackendId1);
        TabletCommitInfo tabletCommitInfo2 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1,
                GlobalStateMgrTestUtil.testBackendId2);
        // skip replica 3
        List<TabletCommitInfo> transTablets = Lists.newArrayList();
        transTablets.add(tabletCommitInfo1);
        transTablets.add(tabletCommitInfo2);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId1, transTablets,
                Lists.newArrayList(), null);
        masterTransMgr.finishTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId1, null);
    }

    @Test
    public void testFinishTransactionWithLockTimeout() throws Exception {
        String testTxnLabel = StringUtils.generateRandomString(10);

        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        while (true) { // clean up previous committed transactions
            List<TransactionState> txnList = masterDbTransMgr.getCommittedTxnList();
            if (txnList.isEmpty()) {
                break;
            }
            for (TransactionState state : txnList) {
                if (masterTransMgr.canTxnFinished(state, Sets.newHashSet(), null)) {
                    masterTransMgr.finishTransaction(GlobalStateMgrTestUtil.testDbId1, state.getTransactionId(), null);
                }
            }
        }
        long transactionId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                testTxnLabel,
                transactionSource,
                TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

        List<TabletCommitInfo> transTablets = buildTabletCommitInfoList();
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, transTablets,
                Lists.newArrayList(), null);

        TransactionState txnState = masterDbTransMgr.getTransactionState(transactionId);
        assertEquals(TransactionStatus.COMMITTED, txnState.getTransactionStatus());
        Assertions.assertTrue(masterTransMgr.canTxnFinished(txnState, Sets.newHashSet(), null));

        CountDownLatch latchLock = new CountDownLatch(1);
        CountDownLatch latchUnlock = new CountDownLatch(1);
        Thread lockThread = new Thread(() -> {
            Locker locker = new Locker();
            locker.lockTableWithIntensiveDbLock(GlobalStateMgrTestUtil.testDbId1,
                    GlobalStateMgrTestUtil.testTableId1, LockType.WRITE);
            latchLock.countDown();
            try {
                latchUnlock.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                // ignore
            }
            locker.unLockTableWithIntensiveDbLock(GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1,
                    LockType.WRITE);
        });
        lockThread.start();

        latchLock.await();
        // now the locker is held by the lockThread
        StarRocksException exception = Assertions.assertThrows(StarRocksException.class,
                () -> masterTransMgr.finishTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, null, 1000L));
        Assertions.assertEquals(ErrorCode.ERR_LOCK_ERROR, exception.getErrorCode());
        latchUnlock.countDown();

        // unlock the lock in lockThread
        Assertions.assertDoesNotThrow(
                () -> masterTransMgr.finishTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, null, 1000L));
        assertEquals(TransactionStatus.VISIBLE,
                masterDbTransMgr.getTransactionState(transactionId).getTransactionStatus());
        lockThread.join();
    }

    @Test
    public void testCanTxnFinishedWithLockTimeoutNoContention() throws Exception {
        String testTxnLabel = StringUtils.generateRandomString(10);

        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        while (true) { // clean up previous committed transactions
            List<TransactionState> txnList = masterDbTransMgr.getCommittedTxnList();
            if (txnList.isEmpty()) {
                break;
            }
            for (TransactionState state : txnList) {
                if (masterTransMgr.canTxnFinished(state, Sets.newHashSet(), null)) {
                    masterTransMgr.finishTransaction(GlobalStateMgrTestUtil.testDbId1, state.getTransactionId(), null);
                }
            }
        }

        long transactionId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                testTxnLabel,
                transactionSource,
                TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

        List<TabletCommitInfo> transTablets = buildTabletCommitInfoList();
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, transTablets,
                Lists.newArrayList(), null);

        TransactionState txnState = masterDbTransMgr.getTransactionState(transactionId);
        assertEquals(TransactionStatus.COMMITTED, txnState.getTransactionStatus());

        // Should succeed with a generous timeout when there is no lock contention
        Assertions.assertDoesNotThrow(() -> {
            boolean result = masterTransMgr.canTxnFinished(txnState, Sets.newHashSet(), null,
                    Config.finish_transaction_default_lock_timeout_ms);
            Assertions.assertTrue(result);
        });
    }

    @Test
    public void testCanTxnFinishedWithLockTimeout() throws Exception {
        String testTxnLabel = StringUtils.generateRandomString(10);

        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        DatabaseTransactionMgr masterDbTransMgr =
                masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        while (true) { // clean up previous committed transactions
            List<TransactionState> txnList = masterDbTransMgr.getCommittedTxnList();
            if (txnList.isEmpty()) {
                break;
            }
            for (TransactionState state : txnList) {
                if (masterTransMgr.canTxnFinished(state, Sets.newHashSet(), null)) {
                    masterTransMgr.finishTransaction(GlobalStateMgrTestUtil.testDbId1, state.getTransactionId(), null);
                }
            }
        }

        long transactionId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                testTxnLabel,
                transactionSource,
                TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

        List<TabletCommitInfo> transTablets = buildTabletCommitInfoList();
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, transTablets,
                Lists.newArrayList(), null);

        TransactionState txnState = masterDbTransMgr.getTransactionState(transactionId);
        assertEquals(TransactionStatus.COMMITTED, txnState.getTransactionStatus());

        // Hold a conflicting WRITE lock in a background thread to trigger the read-lock timeout
        CountDownLatch latchLock = new CountDownLatch(1);
        CountDownLatch latchUnlock = new CountDownLatch(1);
        Thread lockThread = new Thread(() -> {
            Locker locker = new Locker();
            locker.lockTableWithIntensiveDbLock(GlobalStateMgrTestUtil.testDbId1,
                    GlobalStateMgrTestUtil.testTableId1, LockType.WRITE);
            latchLock.countDown();
            try {
                latchUnlock.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                // ignore
            }
            locker.unLockTableWithIntensiveDbLock(GlobalStateMgrTestUtil.testDbId1,
                    GlobalStateMgrTestUtil.testTableId1, LockType.WRITE);
        });
        lockThread.start();

        latchLock.await();
        // WRITE lock is held — canTxnFinished should time out and throw ERR_LOCK_ERROR
        Assertions.assertThrows(LockTimeoutException.class,
                () -> masterTransMgr.canTxnFinished(txnState, Sets.newHashSet(), null,
                        Config.finish_transaction_default_lock_timeout_ms));

        latchUnlock.countDown();
        lockThread.join();

        // After the WRITE lock is released, canTxnFinished should succeed
        Assertions.assertDoesNotThrow(() -> {
            boolean result = masterTransMgr.canTxnFinished(txnState, Sets.newHashSet(), null,
                    Config.finish_transaction_default_lock_timeout_ms);
            Assertions.assertTrue(result);
        });
    }

    @Test
    public void testFinishTransactionBatchPersistVisibleStateBeforeAfterVisible() throws StarRocksException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        List<TransactionState> states = getDefaultBatchTxnStates(masterDbTransMgr);

        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return true;
            }
        };

        // With COW, the original stateBatch is copied internally, so we verify via callbacks
        // that the transaction is persisted before afterVisible is called.
        AtomicBoolean persistedWhenAfterVisible = new AtomicBoolean(false);
        long checkCallbackId = 99999L;
        states.get(0).addCallbackId(checkCallbackId);
        masterTransMgr.getCallbackFactory().addCallback(new AbstractTxnStateChangeCallback() {
            @Override
            public long getId() {
                return checkCallbackId;
            }

            @Override
            public void afterVisible(TransactionState txnState) {
                persistedWhenAfterVisible.set(
                        fakeEditLog.getTransaction(txnState.getTransactionId()) != null);
            }
        });

        TransactionStateBatch stateBatch = new TransactionStateBatch(states);
        masterTransMgr.finishTransactionBatch(GlobalStateMgrTestUtil.testDbId1, stateBatch, null);
        assertTrue(persistedWhenAfterVisible.get());
    }

    @Test
    public void testFinishTransactionBatchSwallowsBatchAfterVisibleException() throws StarRocksException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        List<TransactionState> states = getDefaultBatchTxnStates(masterDbTransMgr);

        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return true;
            }
        };

        // Register a throwing callback to verify exception is swallowed
        long throwCallbackId = 99998L;
        states.get(0).addCallbackId(throwCallbackId);
        masterTransMgr.getCallbackFactory().addCallback(new AbstractTxnStateChangeCallback() {
            @Override
            public long getId() {
                return throwCallbackId;
            }

            @Override
            public void afterVisible(TransactionState txnState) {
                throw new RuntimeException("mock afterVisible failure");
            }
        });

        TransactionStateBatch stateBatch = new TransactionStateBatch(states);
        TransactionStateBatch result = Assertions.assertDoesNotThrow(
                () -> masterTransMgr.finishTransactionBatch(GlobalStateMgrTestUtil.testDbId1, stateBatch, null));
        for (TransactionState state : result.getTransactionStates()) {
            assertEquals(TransactionStatus.VISIBLE, state.getTransactionStatus());
            assertNotNull(fakeEditLog.getTransaction(state.getTransactionId()));
        }
    }

    @Test
    public void testFinishTransactionBatchAfterVisibleCallbackFailureIsolation() throws StarRocksException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        List<TransactionState> states = getDefaultBatchTxnStates(masterDbTransMgr);
        AtomicInteger callbackInvokeCount = new AtomicInteger(0);

        long failedCallbackId = 90001L;
        long normalCallbackId = 90002L;
        states.get(0).addCallbackId(failedCallbackId);
        states.get(1).addCallbackId(normalCallbackId);
        masterTransMgr.getCallbackFactory().addCallback(
                new TestTxnStateChangeCallback(failedCallbackId, true, callbackInvokeCount));
        masterTransMgr.getCallbackFactory().addCallback(
                new TestTxnStateChangeCallback(normalCallbackId, false, callbackInvokeCount));

        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return true;
            }
        };

        TransactionStateBatch stateBatch = new TransactionStateBatch(states);
        TransactionStateBatch result = Assertions.assertDoesNotThrow(
                () -> masterTransMgr.finishTransactionBatch(GlobalStateMgrTestUtil.testDbId1, stateBatch, null));

        assertEquals(2, callbackInvokeCount.get());
        for (TransactionState state : result.getTransactionStates()) {
            assertEquals(TransactionStatus.VISIBLE, state.getTransactionStatus());
        }
    }

    private List<TransactionState> getDefaultBatchTxnStates(DatabaseTransactionMgr masterDbTransMgr) {
        long txnId6 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable6);
        TransactionState transactionState6 = masterDbTransMgr.getTransactionState(txnId6);
        long txnId7 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable7);
        TransactionState transactionState7 = masterDbTransMgr.getTransactionState(txnId7);
        long txnId8 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable8);
        TransactionState transactionState8 = masterDbTransMgr.getTransactionState(txnId8);
        return Lists.newArrayList(transactionState6, transactionState7, transactionState8);
    }

    private static class TestTxnStateChangeCallback implements TxnStateChangeCallback {
        private final long id;
        private final boolean throwInAfterVisible;
        private final AtomicInteger callbackInvokeCount;

        private TestTxnStateChangeCallback(long id, boolean throwInAfterVisible, AtomicInteger callbackInvokeCount) {
            this.id = id;
            this.throwInAfterVisible = throwInAfterVisible;
            this.callbackInvokeCount = callbackInvokeCount;
        }

        @Override
        public long getId() {
            return id;
        }

        @Override
        public void beforeCommitted(TransactionState txnState) throws TransactionException {
        }

        @Override
        public void beforeAborted(TransactionState txnState) throws TransactionException {
        }

        @Override
        public void afterCommitted(TransactionState txnState) throws StarRocksException {
        }

        @Override
        public void replayOnCommitted(TransactionState txnState) {
        }

        @Override
        public void afterAborted(TransactionState txnState, String txnStatusChangeReason)
                throws StarRocksException {
        }

        @Override
        public void replayOnAborted(TransactionState txnState) {
        }

        @Override
        public void afterVisible(TransactionState txnState) {
            callbackInvokeCount.incrementAndGet();
            if (throwInAfterVisible) {
                throw new RuntimeException("mock callback failure");
            }
        }

        @Override
        public void replayOnVisible(TransactionState txnState) {
        }

        @Override
        public void beforePrepared(TransactionState txnState) throws TransactionException {
        }

        @Override
        public void afterPrepared(TransactionState txnState) throws StarRocksException {
        }

        @Override
        public void replayOnPrepared(TransactionState txnState) {
        }
    }

    private EditLog replaceDatabaseTransactionMgrEditLog(DatabaseTransactionMgr dbTransactionMgr, EditLog editLog) {
        EditLog originalEditLog = Deencapsulation.getField(dbTransactionMgr, "editLog");
        Deencapsulation.setField(dbTransactionMgr, "editLog", editLog);
        return originalEditLog;
    }

    private void assertEditLogWriteFailed(RuntimeException exception) {
        Assertions.assertTrue(exception.getMessage().contains("EditLog write failed")
                || exception.getCause() != null && exception.getCause().getMessage().contains("EditLog write failed"));
    }

    private void assertPublishTimeoutOrNull(Throwable throwable) {
        if (throwable == null) {
            return;
        }
        Assertions.assertTrue(throwable instanceof StarRocksException);
        Assertions.assertTrue(throwable.getMessage().contains("publish timeout"));
    }

    private void createSimpleOlapTable(Database db, long tableId, String tableName, long partitionId, String partitionName,
                                       long indexId, String indexName, long tabletId, long version,
                                       long replicaId1, long replicaId2, long replicaId3) {
        Replica replica1 = new Replica(replicaId1, GlobalStateMgrTestUtil.testBackendId1, version, 0, 0L, 0L,
                Replica.ReplicaState.NORMAL, -1, 0);
        Replica replica2 = new Replica(replicaId2, GlobalStateMgrTestUtil.testBackendId2, version, 0, 0L, 0L,
                Replica.ReplicaState.NORMAL, -1, 0);
        Replica replica3 = new Replica(replicaId3, GlobalStateMgrTestUtil.testBackendId3, version, 0, 0L, 0L,
                Replica.ReplicaState.NORMAL, -1, 0);

        LocalTablet tablet = new LocalTablet(tabletId);
        MaterializedIndex index = new MaterializedIndex(indexId, MaterializedIndex.IndexState.NORMAL);
        TabletMeta tabletMeta = new TabletMeta(db.getId(), tableId, partitionId + 100, indexId, TStorageMedium.HDD);
        index.addTablet(tablet, tabletMeta);
        tablet.addReplica(replica1);
        tablet.addReplica(replica2);
        tablet.addReplica(replica3);

        RandomDistributionInfo distributionInfo = new RandomDistributionInfo(10);
        Partition partition = new Partition(partitionId, partitionId + 100, partitionName, index, distributionInfo);
        partition.getDefaultPhysicalPartition().updateVisibleVersion(version);
        partition.getDefaultPhysicalPartition().setNextVersion(version + 1);

        List<Column> columns = new ArrayList<>();
        Column key1 = new Column("k1", IntegerType.INT);
        key1.setIsKey(true);
        columns.add(key1);
        Column key2 = new Column("k2", IntegerType.INT);
        key2.setIsKey(true);
        columns.add(key2);
        columns.add(new Column("v", FloatType.DOUBLE, false, AggregateType.SUM, "0", ""));

        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(partitionId, DataProperty.DEFAULT_DATA_PROPERTY);
        partitionInfo.setReplicationNum(partitionId, (short) 3);
        OlapTable table = new OlapTable(tableId, tableName, columns, KeysType.AGG_KEYS, partitionInfo, distributionInfo);
        table.addPartition(partition);
        table.setIndexMeta(indexId, indexName, columns, 0, GlobalStateMgrTestUtil.testSchemaHash1 + 1, (short) 1,
                TStorageType.COLUMN, KeysType.AGG_KEYS);
        table.setBaseIndexMetaId(indexId);
        table.setReplicationNum((short) 3);
        db.registerTableUnlocked(table);
    }

    @Test
    public void testIsPreviousTransactionsFinishedExcludeTxnIds() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        // Use a dedicated table id so the setUp fixture's transactions do not interfere.
        long uniqueTableId = 987654L;
        long txnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(uniqueTableId), "exclude_txn_ids_label", transactionSource,
                TransactionState.LoadJobSourceType.LAKE_COMPACTION, Config.stream_load_default_timeout_second);
        long watermark = masterTransMgr.getTransactionIDGenerator().peekNextTransactionId();

        try {
            // A running transaction with id <= watermark blocks by default...
            Assertions.assertFalse(masterTransMgr.isPreviousTransactionsFinished(watermark,
                    GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(uniqueTableId)));
            // ...but is skipped when its id is excluded.
            Assertions.assertTrue(masterTransMgr.isPreviousTransactionsFinished(watermark,
                    GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(uniqueTableId), Sets.newHashSet(txnId)));
        } finally {
            masterTransMgr.abortTransaction(GlobalStateMgrTestUtil.testDbId1, txnId, "cleanup");
        }
    }

    @Test
    public void testReplayFinalTransactionStateTwiceEnqueuesOnce() throws AnalysisException {
        // A follower replays whatever the leader logged. setUp() already replayed txn1 as VISIBLE once;
        // replaying the same final state again, as a fresh object like a deserialized edit log entry, must
        // not add a second deque entry, otherwise the label cleaner pops it after the label mapping is gone.
        FakeGlobalStateMgr.setGlobalStateMgr(slaveGlobalStateMgr);
        // The first replay already advanced the catalog and the lake applier rejects the same version twice;
        // the subject here is only the bookkeeping of the transaction manager, so the applier is a no-op
        // (the batch replay path only exists for lake tables).
        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return true;
            }
        };
        new MockUp<LakeTableTxnLogApplier>() {
            @Mock
            public void applyVisibleLog(TransactionState txnState, TableCommitInfo commitInfo, Database db) {
            }

            @Mock
            public void applyVisibleLogBatch(TransactionStateBatch txnStateBatch, Database db) {
            }
        };
        DatabaseTransactionMgr slaveDbTransMgr =
                slaveTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        long txnId1 = lableToTxnId.get(GlobalStateMgrTestUtil.testTxnLable1);
        assertEquals(1, slaveDbTransMgr.getFinishedTxnNums());

        TransactionState replayedAgain = new TransactionState(fakeEditLog.getTransaction(txnId1));
        assertEquals(TransactionStatus.VISIBLE, replayedAgain.getTransactionStatus());
        slaveTransMgr.replayUpsertTransactionState(replayedAgain);
        assertEquals(1, slaveDbTransMgr.getFinishedTxnNums());
        Assertions.assertSame(replayedAgain, slaveDbTransMgr.getTransactionState(txnId1));

        // the batch path records the final state through the same containers
        TransactionState replayedInBatch = new TransactionState(fakeEditLog.getTransaction(txnId1));
        slaveTransMgr.replayUpsertTransactionStateBatch(
                new TransactionStateBatch(Lists.newArrayList(replayedInBatch)));
        assertEquals(1, slaveDbTransMgr.getFinishedTxnNums());
        Assertions.assertSame(replayedInBatch, slaveDbTransMgr.getTransactionState(txnId1));

        // the label cleaner drops the single entry together with its label mapping
        Config.label_keep_max_second = -1;
        slaveDbTransMgr.removeExpiredTxns(System.currentTimeMillis());
        assertEquals(0, slaveDbTransMgr.getFinishedTxnNums());
        assertNull(slaveDbTransMgr.getTransactionState(txnId1));
        assertNull(slaveDbTransMgr.unprotectedGetTxnIdsByLabel(GlobalStateMgrTestUtil.testTxnLable1));
    }
}
