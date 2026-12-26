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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/transaction/GlobalTransactionMgrTest.java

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
import com.google.gson.stream.JsonReader;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.FakeEditLog;
import com.starrocks.catalog.FakeGlobalStateMgr;
import com.starrocks.catalog.GlobalStateMgrTestUtil;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Replica;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DuplicatedRequestException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.LabelAlreadyUsedException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.common.util.concurrent.lock.LockTimeoutException;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.load.loadv2.ManualLoadTxnCommitAttachment;
import com.starrocks.load.routineload.KafkaProgress;
import com.starrocks.load.routineload.KafkaRoutineLoadJob;
import com.starrocks.load.routineload.KafkaTaskInfo;
import com.starrocks.load.routineload.RLTaskTxnCommitAttachment;
import com.starrocks.load.routineload.RoutineLoadJob;
import com.starrocks.load.routineload.RoutineLoadMgr;
import com.starrocks.load.routineload.RoutineLoadTaskInfo;
import com.starrocks.metric.MetricRepo;
import com.starrocks.metric.TableMetricsEntity;
import com.starrocks.metric.TableMetricsRegistry;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TKafkaRLTaskProgress;
import com.starrocks.thrift.TLoadSourceType;
import com.starrocks.thrift.TManualLoadTxnCommitAttachment;
import com.starrocks.thrift.TRLTaskTxnCommitAttachment;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.TransactionState.LoadJobSourceType;
import com.starrocks.transaction.TransactionState.TxnCoordinator;
import com.starrocks.transaction.TransactionState.TxnSourceType;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Injectable;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.InputStreamReader;
import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

public class GlobalTransactionMgrTest {

    private FakeEditLog fakeEditLog;
    private FakeGlobalStateMgr fakeGlobalStateMgr;
    private FakeTransactionIDGenerator fakeTransactionIDGenerator;
    private GlobalTransactionMgr masterTransMgr;
    private GlobalTransactionMgr slaveTransMgr;
    private GlobalStateMgr masterGlobalStateMgr;
    private GlobalStateMgr slaveGlobalStateMgr;

    private enum Fixture {
        MASTER_ONLY, CURRENT_ONLY, BOTH
    }

    // Opt in only audited methods. New or renamed tests keep the full fixture, including the
    // distinct current state used implicitly by e.g. testBeginTransactionFailed's safe mode check.
    private static Fixture fixtureFor(String method) {
        return switch (method) {
            // These tests use the initially current state (the second one), not masterTransMgr.
            case "testRetryCommitOnRateLimitExceededTimeout",
                    "testInterruptibleRetryCommitCommitsAtTheAllowedCommitTime",
                    "testInterruptibleRetryCommitStopsWaitingOnInterrupt",
                    "testInterruptibleRetryCommitStopsWaitingWhenLeavingTheLeaderRole",
                    "testInterruptibleRetryCommitFailsWhenAllowedOnlyAfterTheTimeout",
                    "testRetryCommitPreparedOnRateLimitExceeded",
                    "testRetryCommitPreparedUsesRemainingLockTimeout",
                    "testRetryCommitPreparedOnRateLimitExceededTimeout",
                    "testPublishVersionTimeout",
                    "testPublishWaitStopsAfterCommitWhenLeaderDemotes",
                    "testRetryCommitOnRateLimitExceededThrowUnexpectedException",
                    "testRetryCommitMissingTransactionDoesNotThrowNpe",
                    "testRetryCommitOnRateLimitExceededThrowLockTimeoutException",
                    "testCommitLockTimeout",
                    "testCheckValidTimeoutSecond",
                    "testTouchedPartitionsRetainsConservativeFallback" -> Fixture.CURRENT_ONLY;
            // These select the master before doing transaction work or only query its manager map.
            case "testBeginTransaction",
                    "testBeginTransactionEditLogException",
                    "testBeginTransactionWithSameLabel",
                    "testAbortTransactionEditLogException",
                    "testCommitRoutineLoadTransaction",
                    "testCommitRoutineLoadTransactionWithErrorMax",
                    "testPrepareTransactionEditLogException",
                    "testCommitPreparedTransactionEditLogException",
                    "testFinishTransactionEditLogException",
                    "testGetLabelStatus",
                    "testMarkNoOpPublishRejectsWhenConfigDisabled",
                    "testMarkNoOpPublishRejectsNonCommittedState",
                    "testMarkNoOpPublishRejectsUnsupportedSourceType",
                    "testMarkNoOpPublishHappyPath",
                    "testMarkNoOpPublishRejectsNonLakeTable",
                    "testExistCommittedTxnsReturnsFalseForAbsentDb",
                    "testExistCommittedTxnsTrueForPopulatedPartitionCommitInfo",
                    "testExistCommittedTxnsFalseWhenTableCommitInfoNull",
                    "testGetConflictingTxnIdsMatchesPhysicalPartitionId",
                    "testGetConflictingTxnIdsIgnoresUnrelatedTargets",
                    "testGetConflictingTxnIdsDetectsCommittedTxn",
                    "testCommittedTxnIgnoresPlannedButUnwrittenPartitions",
                    "testGetConflictingTxnIdsByPartitionReportsEachPartition",
                    "testGetPhysicalPartitionsWithCommittedTxns",
                    "testGetConflictingTxnIdsCoversExplicitTxnBetweenPlanAndWrite",
                    "testCommittedExplicitTxnIgnoresStalePlannedPartitions",
                    "testGetConflictingTxnIdsKeepsExplicitTxnThatNeverWroteUntilCleared",
                    "testPlainInsertOnEmptyPartitionsRejectedOnceAnotherTxnCommitted",
                    "testAbortTxnWhenCoordinateBeRestart" -> Fixture.MASTER_ONLY;
            default -> Fixture.BOTH;
        };
    }

    private TransactionState.TxnCoordinator transactionSource =
            new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "localfe");

    private TransactionState.TxnCoordinator transactionSourceBe =
            new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.BE, "localbe");

    @BeforeEach
    public void setUp(TestInfo testInfo) throws InstantiationException, IllegalAccessException, IllegalArgumentException,
            InvocationTargetException, NoSuchMethodException, SecurityException {
        fakeEditLog = new FakeEditLog();
        fakeGlobalStateMgr = new FakeGlobalStateMgr();
        fakeTransactionIDGenerator = new FakeTransactionIDGenerator();

        // createTestState installs its result as current and rebuilds the shared fake backend list.
        // The first MetricRepo.init captures managers from the second state, so preserve that setup.
        GlobalStateMgr first = GlobalStateMgrTestUtil.createTestState();
        Fixture fixture = MetricRepo.hasInit
                ? testInfo.getTestMethod().map(method -> fixtureFor(method.getName())).orElse(Fixture.BOTH)
                : Fixture.BOTH;
        masterGlobalStateMgr = fixture == Fixture.CURRENT_ONLY ? null : first;
        if (masterGlobalStateMgr != null) {
            masterGlobalStateMgr.setFrontendNodeType(FrontendNodeType.LEADER);
        }
        slaveGlobalStateMgr = switch (fixture) {
            case MASTER_ONLY -> null;
            case CURRENT_ONLY -> first;
            case BOTH -> GlobalStateMgrTestUtil.createTestState();
        };
        masterTransMgr = masterGlobalStateMgr == null ? null : masterGlobalStateMgr.getGlobalTransactionMgr();
        slaveTransMgr = slaveGlobalStateMgr == null ? null : slaveGlobalStateMgr.getGlobalTransactionMgr();
        MetricRepo.init();

        // The journal harness replaces the current edit log and opens leader admission. It must
        // never run on the master, which uses the original log even in the write-failure tests.
        if (slaveGlobalStateMgr != null) {
            UtFrameUtils.setUpForPersistTest();
        }
    }

    @AfterEach
    public void tearDown() {
        UtFrameUtils.tearDownForPersisTest();
    }

    @Test
    public void testBeginTransaction() throws LabelAlreadyUsedException, AnalysisException,
            RunningTxnExceedException, DuplicatedRequestException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long transactionId = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable1,
                        transactionSource,
                        LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        TransactionState transactionState =
                masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId);
        assertNotNull(transactionState);
        assertEquals(transactionId, transactionState.getTransactionId());
        assertEquals(TransactionStatus.PREPARE, transactionState.getTransactionStatus());
        assertEquals(GlobalStateMgrTestUtil.testDbId1, transactionState.getDbId());
        assertEquals(transactionSource.toString(), transactionState.getCoordinator().toString());
    }

    @Test
    public void testBeginTransactionEditLogAndReplay() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        String label = UUIDUtil.genUUID().toString();
        long transactionId = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        label, transactionSource, LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

        TransactionState transactionState = fakeEditLog.getTransaction(transactionId);
        assertNotNull(transactionState);
        assertEquals(TransactionStatus.PREPARE, transactionState.getTransactionStatus());

        FakeGlobalStateMgr.setGlobalStateMgr(slaveGlobalStateMgr);
        slaveTransMgr.replayUpsertTransactionState(transactionState);
        assertTrue(GlobalStateMgrTestUtil.compareState(masterGlobalStateMgr, slaveGlobalStateMgr));
    }

    @Test
    public void testBeginTransactionEditLogException() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        EditLog spyEditLog = spy(masterGlobalStateMgr.getEditLog());
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logInsertTransactionState(any(TransactionState.class), any());
        EditLog originalEditLog = replaceDatabaseTransactionMgrEditLog(spyEditLog);

        String label = UUIDUtil.genUUID().toString();
        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                            Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                            label, transactionSource, LoadJobSourceType.FRONTEND,
                            Config.stream_load_default_timeout_second));
            assertEditLogWriteFailed(exception);
            assertEquals(0, masterTransMgr.getTransactionNum());
            assertEquals(TransactionStatus.UNKNOWN,
                    masterTransMgr.getLabelStatus(GlobalStateMgrTestUtil.testDbId1, label).getStatus());
        } finally {
            replaceDatabaseTransactionMgrEditLog(originalEditLog);
        }
    }

    @Test
    public void testBeginTransactionWithSameLabel() throws LabelAlreadyUsedException, AnalysisException,
            RunningTxnExceedException, DuplicatedRequestException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long transactionId = 0;
        try {
            transactionId = masterTransMgr
                    .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                            Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                            GlobalStateMgrTestUtil.testTxnLable1,
                            transactionSource,
                            LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        } catch (AnalysisException | LabelAlreadyUsedException e) {
            e.printStackTrace();
        }
        TransactionState transactionState =
                masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId);
        assertNotNull(transactionState);
        assertEquals(transactionId, transactionState.getTransactionId());
        assertEquals(TransactionStatus.PREPARE, transactionState.getTransactionStatus());
        assertEquals(GlobalStateMgrTestUtil.testDbId1, transactionState.getDbId());
        assertEquals(transactionSource.toString(), transactionState.getCoordinator().toString());

        try {
            transactionId = masterTransMgr
                    .beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                            Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                            GlobalStateMgrTestUtil.testTxnLable1,
                            transactionSource,
                            LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        } catch (Exception e) {
            // TODO: handle exception
        }
    }

    @Test
    public void testAbortTransactionEditLogAndReplay() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        String label = UUIDUtil.genUUID().toString();
        long transactionId = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        label, transactionSource, LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

        masterTransMgr.abortTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, "artificial failure");

        TransactionState transactionState = fakeEditLog.getTransaction(transactionId);
        assertNotNull(transactionState);
        assertEquals(TransactionStatus.ABORTED, transactionState.getTransactionStatus());
        assertEquals("artificial failure", transactionState.getReason());

        FakeGlobalStateMgr.setGlobalStateMgr(slaveGlobalStateMgr);
        slaveTransMgr.replayUpsertTransactionState(transactionState);
        assertTrue(GlobalStateMgrTestUtil.compareState(masterGlobalStateMgr, slaveGlobalStateMgr));
    }

    @Test
    public void testAbortTransactionEditLogException() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        String label = UUIDUtil.genUUID().toString();
        long transactionId = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        label, transactionSource, LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

        EditLog spyEditLog = spy(masterGlobalStateMgr.getEditLog());
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logInsertTransactionState(any(TransactionState.class), any());
        EditLog originalEditLog = replaceDatabaseTransactionMgrEditLog(spyEditLog);
        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> masterTransMgr.abortTransaction(GlobalStateMgrTestUtil.testDbId1,
                            transactionId, "artificial failure"));
            assertEditLogWriteFailed(exception);
            assertEquals(TransactionStatus.PREPARE, masterTransMgr
                    .getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId).getTransactionStatus());
        } finally {
            replaceDatabaseTransactionMgrEditLog(originalEditLog);
        }
    }

    // all replica committed success
    @Test
    public void testCommitTransaction1() throws StarRocksException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long transactionId = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable1,
                        transactionSource,
                        LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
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
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, transTablets,
                Lists.newArrayList(), null);
        TransactionState transactionState = fakeEditLog.getTransaction(transactionId);
        // check status is committed
        assertEquals(TransactionStatus.COMMITTED, transactionState.getTransactionStatus());
        // check replica version
        Partition testPartition = masterGlobalStateMgr.getLocalMetastore()
                .getTable(GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1)
                .getPartition(GlobalStateMgrTestUtil.testPartition1);
        // check partition version
        assertEquals(GlobalStateMgrTestUtil.testStartVersion, testPartition.getDefaultPhysicalPartition().getVisibleVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 2,
                testPartition.getDefaultPhysicalPartition().getNextVersion());
        // check partition next version
        LocalTablet tablet =
                (LocalTablet) testPartition.getDefaultPhysicalPartition().getIndex(GlobalStateMgrTestUtil.testIndexId1)
                        .getTablet(GlobalStateMgrTestUtil.testTabletId1);
        for (Replica replica : tablet.getImmutableReplicas()) {
            assertEquals(GlobalStateMgrTestUtil.testStartVersion, replica.getVersion());
        }
        // slave replay new state and compare globalStateMgr
        FakeGlobalStateMgr.setGlobalStateMgr(slaveGlobalStateMgr);
        slaveTransMgr.replayUpsertTransactionState(transactionState);
        assertTrue(GlobalStateMgrTestUtil.compareState(masterGlobalStateMgr, slaveGlobalStateMgr));
    }

    // commit with only two replicas
    @Test
    public void testCommitTransactionWithOneFailed() throws StarRocksException {
        TransactionState transactionState = null;
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long transactionId = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable1,
                        transactionSource,
                        LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        // commit a transaction with 1,2 success
        TabletCommitInfo tabletCommitInfo1 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1,
                GlobalStateMgrTestUtil.testBackendId1);
        TabletCommitInfo tabletCommitInfo2 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1,
                GlobalStateMgrTestUtil.testBackendId2);
        List<TabletCommitInfo> transTablets = Lists.newArrayList();
        transTablets.add(tabletCommitInfo1);
        transTablets.add(tabletCommitInfo2);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, transTablets,
                Lists.newArrayList(), null);

        // follower globalStateMgr replay the transaction
        transactionState = fakeEditLog.getTransaction(transactionId);
        FakeGlobalStateMgr.setGlobalStateMgr(slaveGlobalStateMgr);
        slaveTransMgr.replayUpsertTransactionState(transactionState);
        assertTrue(GlobalStateMgrTestUtil.compareState(masterGlobalStateMgr, slaveGlobalStateMgr));

        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        // commit another transaction with 1,3 success
        long transactionId2 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable2,
                        transactionSource,
                        LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        tabletCommitInfo1 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId1);
        TabletCommitInfo tabletCommitInfo3 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1,
                GlobalStateMgrTestUtil.testBackendId3);
        transTablets = Lists.newArrayList();
        transTablets.add(tabletCommitInfo1);
        transTablets.add(tabletCommitInfo3);
        try {
            masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId2, transTablets,
                    Lists.newArrayList(), null);
            Assertions.fail();
        } catch (TabletQuorumFailedException e) {
            transactionState = masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId2);
            // check status is prepare, because the commit failed
            assertEquals(TransactionStatus.PREPARE, transactionState.getTransactionStatus());
        }
        // check replica version
        Partition testPartition =
                masterGlobalStateMgr.getLocalMetastore()
                        .getTable(GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1)
                        .getPartition(GlobalStateMgrTestUtil.testPartition1);
        // check partition version
        assertEquals(GlobalStateMgrTestUtil.testStartVersion, testPartition.getDefaultPhysicalPartition().getVisibleVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 2, testPartition.getDefaultPhysicalPartition().getNextVersion());
        // check partition next version
        LocalTablet tablet = (LocalTablet) testPartition.getDefaultPhysicalPartition()
                .getIndex(GlobalStateMgrTestUtil.testIndexId1)
                .getTablet(GlobalStateMgrTestUtil.testTabletId1);
        for (Replica replica : tablet.getImmutableReplicas()) {
            assertEquals(GlobalStateMgrTestUtil.testStartVersion, replica.getVersion());
        }
        // the transaction not committed, so that globalStateMgr should be equal
        assertTrue(GlobalStateMgrTestUtil.compareState(masterGlobalStateMgr, slaveGlobalStateMgr));

        // commit the second transaction with 1,2,3 success
        tabletCommitInfo1 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId1);
        tabletCommitInfo2 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId2);
        tabletCommitInfo3 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId3);
        transTablets = Lists.newArrayList();
        transTablets.add(tabletCommitInfo1);
        transTablets.add(tabletCommitInfo2);
        transTablets.add(tabletCommitInfo3);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId2, transTablets,
                Lists.newArrayList(), null);
        transactionState = fakeEditLog.getTransaction(transactionId2);
        // check status is commit
        assertEquals(TransactionStatus.COMMITTED, transactionState.getTransactionStatus());
        // check replica version
        testPartition = masterGlobalStateMgr.getLocalMetastore()
                .getTable(GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1)
                .getPartition(GlobalStateMgrTestUtil.testPartition1);
        // check partition version
        assertEquals(GlobalStateMgrTestUtil.testStartVersion, testPartition.getDefaultPhysicalPartition().getVisibleVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 3, testPartition.getDefaultPhysicalPartition().getNextVersion());
        // check partition next version
        tablet = (LocalTablet) testPartition.getDefaultPhysicalPartition().getIndex(GlobalStateMgrTestUtil.testIndexId1)
                .getTablet(GlobalStateMgrTestUtil.testTabletId1);
        for (Replica replica : tablet.getImmutableReplicas()) {
            assertEquals(GlobalStateMgrTestUtil.testStartVersion, replica.getVersion());
        }
        Replica replcia1 = tablet.getReplicaById(GlobalStateMgrTestUtil.testReplicaId1);
        Replica replcia2 = tablet.getReplicaById(GlobalStateMgrTestUtil.testReplicaId2);
        Replica replcia3 = tablet.getReplicaById(GlobalStateMgrTestUtil.testReplicaId3);
        assertEquals(GlobalStateMgrTestUtil.testStartVersion, replcia1.getVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion, replcia2.getVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion, replcia3.getVersion());
        assertEquals(-1, replcia1.getLastFailedVersion());
        assertEquals(-1, replcia2.getLastFailedVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 1, replcia3.getLastFailedVersion());

        // last success version not change, because not published
        assertEquals(GlobalStateMgrTestUtil.testStartVersion, replcia1.getLastSuccessVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion, replcia2.getLastSuccessVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion, replcia3.getLastSuccessVersion());
        // check partition version
        assertEquals(GlobalStateMgrTestUtil.testStartVersion, testPartition.getDefaultPhysicalPartition().getVisibleVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 3, testPartition.getDefaultPhysicalPartition().getNextVersion());

        transactionState = fakeEditLog.getTransaction(transactionId2);
        FakeGlobalStateMgr.setGlobalStateMgr(slaveGlobalStateMgr);
        slaveTransMgr.replayUpsertTransactionState(transactionState);
        assertTrue(GlobalStateMgrTestUtil.compareState(masterGlobalStateMgr, slaveGlobalStateMgr));
    }

    @Test
    public void testCommitRoutineLoadTransaction(@Injectable TabletCommitInfo tabletCommitInfo,
                                                 @Mocked EditLog editLog)
            throws StarRocksException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);

        TabletCommitInfo tabletCommitInfo1 =
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId1);
        TabletCommitInfo tabletCommitInfo2 =
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId2);
        TabletCommitInfo tabletCommitInfo3 =
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId3);
        List<TabletCommitInfo> transTablets = Lists.newArrayList();
        transTablets.add(tabletCommitInfo1);
        transTablets.add(tabletCommitInfo2);
        transTablets.add(tabletCommitInfo3);

        KafkaRoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob(1L, "test", 1L, 1L, "host:port",
                "topic");
        List<RoutineLoadTaskInfo> routineLoadTaskInfoList =
                Deencapsulation.getField(routineLoadJob, "routineLoadTaskInfoList");
        Map<Integer, Long> partitionIdToOffset = Maps.newHashMap();
        partitionIdToOffset.put(1, 0L);
        KafkaTaskInfo routineLoadTaskInfo =
                new KafkaTaskInfo(UUIDUtil.genUUID(), routineLoadJob, 20000, System.currentTimeMillis(),
                        partitionIdToOffset, Config.routine_load_task_timeout_second);
        Deencapsulation.setField(routineLoadTaskInfo, "txnId", 1L);
        routineLoadTaskInfoList.add(routineLoadTaskInfo);
        // The table id must differ from the db id (1L): finishTransactionNew acquires an
        // INTENTION_EXCLUSIVE lock on the db rid and a WRITE lock on each table rid, and LockManager
        // forbids requesting a WRITE lock on a rid that already holds an intention lock. Use a dummy
        // id that is not a real table in the test catalog, so updateCatalogAfterVisible stays a no-op
        // and the metric entity stays isolated from sibling tests (which commit to table 2).
        long loadTableId = 1000L;
        TransactionState transactionState =
                new TransactionState(1L, Lists.newArrayList(loadTableId), 1L, "label", null,
                LoadJobSourceType.ROUTINE_LOAD_TASK, new TxnCoordinator(TxnSourceType.BE, "be1"),
                routineLoadJob.getId(),
                Config.stream_load_default_timeout_second);
        transactionState.setTransactionStatus(TransactionStatus.PREPARE);
        masterTransMgr.getCallbackFactory().addCallback(routineLoadJob);
        // Deencapsulation.setField(transactionState, "txnStateChangeListener", routineLoadJob);
        Map<Long, TransactionState> idToTransactionState = Maps.newHashMap();
        idToTransactionState.put(1L, transactionState);
        Deencapsulation.setField(routineLoadJob, "maxErrorNum", 10);

        Map<Integer, Long> oldKafkaProgressMap = Maps.newHashMap();
        oldKafkaProgressMap.put(1, 0L);
        KafkaProgress oldkafkaProgress = new KafkaProgress(oldKafkaProgressMap);
        Deencapsulation.setField(routineLoadJob, "progress", oldkafkaProgress);

        Map<Integer, Long> kafkaTimestampProgressMap = Maps.newHashMap();
        kafkaTimestampProgressMap.put(1, 1701411701409L);
        KafkaProgress oldKafkaTimestampProgress = new KafkaProgress(kafkaTimestampProgressMap);
        Deencapsulation.setField(routineLoadJob, "timestampProgress", oldKafkaTimestampProgress);

        Deencapsulation.setField(routineLoadJob, "state", RoutineLoadJob.JobState.RUNNING);

        TRLTaskTxnCommitAttachment rlTaskTxnCommitAttachment = new TRLTaskTxnCommitAttachment();
        rlTaskTxnCommitAttachment.setId(new TUniqueId());
        rlTaskTxnCommitAttachment.setLoadedRows(100);
        rlTaskTxnCommitAttachment.setReceivedBytes(10000);
        rlTaskTxnCommitAttachment.setFilteredRows(1);
        rlTaskTxnCommitAttachment.setUnselectedRows(1);
        rlTaskTxnCommitAttachment.setJobId(Deencapsulation.getField(routineLoadJob, "id"));
        rlTaskTxnCommitAttachment.setLoadSourceType(TLoadSourceType.KAFKA);

        TKafkaRLTaskProgress tKafkaRLTaskProgress = new TKafkaRLTaskProgress();

        Map<Integer, Long> kafkaProgress = Maps.newHashMap();
        kafkaProgress.put(1, 100L); // start from 0, so rows number is 101, and consumed offset is 100
        tKafkaRLTaskProgress.setPartitionCmtOffset(kafkaProgress);
        rlTaskTxnCommitAttachment.setKafkaRLTaskProgress(tKafkaRLTaskProgress);

        Map<Integer, Long> kafkaTimestampProgress = Maps.newHashMap();
        kafkaTimestampProgress.put(1, 1701411701509L); // start from 0, so rows number is 101, and consumed offset is 100
        tKafkaRLTaskProgress.setPartitionCmtOffsetTimestamp(kafkaTimestampProgress);

        rlTaskTxnCommitAttachment.setKafkaRLTaskProgress(tKafkaRLTaskProgress);

        TxnCommitAttachment txnCommitAttachment = new RLTaskTxnCommitAttachment(rlTaskTxnCommitAttachment);

        RoutineLoadMgr routineLoadManager = new RoutineLoadMgr();
        Map<Long, Integer> beTasksNum = routineLoadManager.getNodeTasksNum();
        beTasksNum.put(1L, 0);
        routineLoadManager.addRoutineLoadJob(routineLoadJob, "db");

        Deencapsulation.setField(masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1),
                "idToRunningTransactionState", idToTransactionState);
        masterTransMgr.commitTransaction(1L, 1L, transTablets, Lists.newArrayList(),
                txnCommitAttachment);

        Assertions.assertEquals(Long.valueOf(102), Deencapsulation.getField(routineLoadJob, "currentTotalRows"));
        Assertions.assertEquals(Long.valueOf(1), Deencapsulation.getField(routineLoadJob, "currentErrorRows"));
        Assertions.assertEquals(Long.valueOf(101L), ((KafkaProgress) routineLoadJob.getProgress()).getOffsetByPartition(1));
        // todo(ml): change to assert queue
        // Assert.assertEquals(1, routineLoadManager.getNeedScheduleTasksQueue().size());
        // Assert.assertNotEquals("label", routineLoadManager.getNeedScheduleTasksQueue().peek().getId());
        TransactionState originalState = masterTransMgr.getTransactionState(1L, 1L);
        TransactionStatus originalStatus = originalState.getTransactionStatus();
        transactionState = masterTransMgr.finishTransactionNew(originalState, Sets.newHashSet());
        Assertions.assertNotSame(originalState, transactionState);
        assertEquals(TransactionStatus.VISIBLE, transactionState.getTransactionStatus());
        assertEquals(originalStatus, originalState.getTransactionStatus());
        TableMetricsEntity entity = TableMetricsRegistry.getInstance().getMetricsEntity(loadTableId);
        assertEquals(100, entity.counterRoutineLoadRowsTotal.getValue().intValue());
        assertEquals(10000, entity.counterRoutineLoadBytesTotal.getValue().intValue());
        assertEquals(1, entity.counterRoutineLoadFinishedTotal.getValue().intValue());
        assertEquals(1, entity.counterRoutineLoadErrorRowsTotal.getValue().intValue());
        assertEquals(1, entity.counterRoutineLoadUnselectedRowsTotal.getValue().intValue());
    }

    @Test
    public void testCommitRoutineLoadTransactionWithErrorMax(@Injectable TabletCommitInfo tabletCommitInfo)
                                                             throws StarRocksException {

        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);

        TabletCommitInfo tabletCommitInfo1 =
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId1);
        TabletCommitInfo tabletCommitInfo2 =
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId2);
        TabletCommitInfo tabletCommitInfo3 =
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId3);
        List<TabletCommitInfo> transTablets = Lists.newArrayList();
        transTablets.add(tabletCommitInfo1);
        transTablets.add(tabletCommitInfo2);
        transTablets.add(tabletCommitInfo3);

        KafkaRoutineLoadJob routineLoadJob =
                new KafkaRoutineLoadJob(1L, "test", 1L, 1L, "host:port", "topic");
        List<RoutineLoadTaskInfo> routineLoadTaskInfoList =
                Deencapsulation.getField(routineLoadJob, "routineLoadTaskInfoList");
        Map<Integer, Long> partitionIdToOffset = Maps.newHashMap();
        partitionIdToOffset.put(1, 0L);
        KafkaTaskInfo routineLoadTaskInfo =
                new KafkaTaskInfo(UUIDUtil.genUUID(), routineLoadJob, 20000, System.currentTimeMillis(),
                        partitionIdToOffset, Config.routine_load_task_timeout_second);
        Deencapsulation.setField(routineLoadTaskInfo, "txnId", 1L);
        routineLoadTaskInfoList.add(routineLoadTaskInfo);
        TransactionState transactionState = new TransactionState(1L, Lists.newArrayList(1L), 1L, "label", null,
                LoadJobSourceType.ROUTINE_LOAD_TASK, new TxnCoordinator(TxnSourceType.BE, "be1"),
                routineLoadJob.getId(),
                Config.stream_load_default_timeout_second);
        transactionState.setTransactionStatus(TransactionStatus.PREPARE);
        masterTransMgr.getCallbackFactory().addCallback(routineLoadJob);
        Map<Long, TransactionState> idToTransactionState = Maps.newHashMap();
        idToTransactionState.put(1L, transactionState);
        Deencapsulation.setField(routineLoadJob, "maxErrorNum", 10);

        Map<Integer, Long> oldKafkaProgressMap = Maps.newHashMap();
        oldKafkaProgressMap.put(1, 0L);
        KafkaProgress oldkafkaProgress = new KafkaProgress(oldKafkaProgressMap);
        Deencapsulation.setField(routineLoadJob, "progress", oldkafkaProgress);

        Map<Integer, Long> oldKafkaTimestampProgressMap = Maps.newHashMap();
        oldKafkaTimestampProgressMap.put(1, 1701411701409L);
        KafkaProgress oldKafkaTimestampProgress = new KafkaProgress(oldKafkaTimestampProgressMap);
        Deencapsulation.setField(routineLoadJob, "timestampProgress", oldKafkaTimestampProgress);

        Deencapsulation.setField(routineLoadJob, "state", RoutineLoadJob.JobState.RUNNING);

        TRLTaskTxnCommitAttachment rlTaskTxnCommitAttachment = new TRLTaskTxnCommitAttachment();
        rlTaskTxnCommitAttachment.setId(new TUniqueId());
        rlTaskTxnCommitAttachment.setLoadedRows(100);
        rlTaskTxnCommitAttachment.setFilteredRows(11);
        rlTaskTxnCommitAttachment.setJobId(Deencapsulation.getField(routineLoadJob, "id"));
        rlTaskTxnCommitAttachment.setLoadSourceType(TLoadSourceType.KAFKA);

        TKafkaRLTaskProgress tKafkaRLTaskProgress = new TKafkaRLTaskProgress();

        Map<Integer, Long> kafkaProgress = Maps.newHashMap();
        kafkaProgress.put(1, 110L); // start from 0, so rows number is 101, and consumed offset is 100
        tKafkaRLTaskProgress.setPartitionCmtOffset(kafkaProgress);
        rlTaskTxnCommitAttachment.setKafkaRLTaskProgress(tKafkaRLTaskProgress);

        Map<Integer, Long> kafkaTimestampProgress = Maps.newHashMap();
        kafkaTimestampProgress.put(1, 1701411701609L); // start from 0, so rows number is 101, and consumed offset is 100
        tKafkaRLTaskProgress.setPartitionCmtOffsetTimestamp(kafkaTimestampProgress);

        rlTaskTxnCommitAttachment.setKafkaRLTaskProgress(tKafkaRLTaskProgress);

        TxnCommitAttachment txnCommitAttachment = new RLTaskTxnCommitAttachment(rlTaskTxnCommitAttachment);

        RoutineLoadMgr routineLoadManager = new RoutineLoadMgr();
        Map<Long, Integer> beTasksNum = routineLoadManager.getNodeTasksNum();
        beTasksNum.put(1L, 0);
        routineLoadManager.addRoutineLoadJob(routineLoadJob, "db");

        Deencapsulation.setField(masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1),
                "idToRunningTransactionState", idToTransactionState);
        masterTransMgr.commitTransaction(1L, 1L, transTablets, Lists.newArrayList(),
                txnCommitAttachment);

        Assertions.assertEquals(Long.valueOf(0), Deencapsulation.getField(routineLoadJob, "currentTotalRows"));
        Assertions.assertEquals(Long.valueOf(0), Deencapsulation.getField(routineLoadJob, "currentErrorRows"));
        Assertions.assertEquals(Long.valueOf(111L),
                ((KafkaProgress) routineLoadJob.getProgress()).getOffsetByPartition(1));
        // todo(ml): change to assert queue
        // Assert.assertEquals(0, routineLoadManager.getNeedScheduleTasksQueue().size());
        Assertions.assertEquals(RoutineLoadJob.JobState.PAUSED, routineLoadJob.getState());
    }

    @Test
    public void testFinishTransaction() throws StarRocksException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);

        long transactionId = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable1,
                        transactionSource,
                        LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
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
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, transTablets,
                Lists.newArrayList(), null);
        TransactionState transactionState = fakeEditLog.getTransaction(transactionId);
        slaveTransMgr.replayUpsertTransactionState(transactionState);
        assertEquals(TransactionStatus.COMMITTED, transactionState.getTransactionStatus());
        Set<Long> errorReplicaIds = Sets.newHashSet();
        errorReplicaIds.add(GlobalStateMgrTestUtil.testReplicaId1);
        TransactionState originalState = masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId);
        transactionState = masterTransMgr.finishTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, errorReplicaIds);
        Assertions.assertNotSame(originalState, transactionState);
        assertEquals(TransactionStatus.COMMITTED, originalState.getTransactionStatus());
        assertEquals(TransactionStatus.VISIBLE, transactionState.getTransactionStatus());
        // check replica version
        Partition testPartition = masterGlobalStateMgr.getLocalMetastore()
                .getDb(GlobalStateMgrTestUtil.testDbId1).getTable(GlobalStateMgrTestUtil.testTableId1)
                .getPartition(GlobalStateMgrTestUtil.testPartition1);
        // check partition version
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 1,
                testPartition.getDefaultPhysicalPartition().getVisibleVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 2, testPartition.getDefaultPhysicalPartition().getNextVersion());
        // check partition next version
        LocalTablet tablet =
                (LocalTablet) testPartition.getDefaultPhysicalPartition().getIndex(GlobalStateMgrTestUtil.testIndexId1)
                        .getTablet(GlobalStateMgrTestUtil.testTabletId1);
        for (Replica replica : tablet.getImmutableReplicas()) {
            if (replica.getId() == GlobalStateMgrTestUtil.testReplicaId1) {
                assertEquals(GlobalStateMgrTestUtil.testStartVersion, replica.getVersion());
            } else {
                assertEquals(GlobalStateMgrTestUtil.testStartVersion + 1, replica.getVersion());
            }

        }
        // slave replay new state and compare globalStateMgr
        slaveTransMgr.replayUpsertTransactionState(transactionState);
        assertTrue(GlobalStateMgrTestUtil.compareState(masterGlobalStateMgr, slaveGlobalStateMgr));
    }

    @Test
    public void testFinishTransactionWithOneFailed() throws StarRocksException {
        TransactionState transactionState = null;
        Partition testPartition =
                masterGlobalStateMgr.getLocalMetastore()
                        .getTable(GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1)
                        .getPartition(GlobalStateMgrTestUtil.testPartition1);
        LocalTablet tablet =
                (LocalTablet) testPartition.getDefaultPhysicalPartition().getIndex(GlobalStateMgrTestUtil.testIndexId1)
                        .getTablet(GlobalStateMgrTestUtil.testTabletId1);
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long transactionId = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable1,
                        transactionSource,
                        LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        // commit a transaction with 1,2 success
        TabletCommitInfo tabletCommitInfo1 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1,
                GlobalStateMgrTestUtil.testBackendId1);
        TabletCommitInfo tabletCommitInfo2 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1,
                GlobalStateMgrTestUtil.testBackendId2);
        List<TabletCommitInfo> transTablets = Lists.newArrayList();
        transTablets.add(tabletCommitInfo1);
        transTablets.add(tabletCommitInfo2);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, transTablets,
                Lists.newArrayList(), null);

        // follower globalStateMgr replay the transaction
        transactionState = fakeEditLog.getTransaction(transactionId);
        FakeGlobalStateMgr.setGlobalStateMgr(slaveGlobalStateMgr);
        slaveTransMgr.replayUpsertTransactionState(transactionState);
        assertTrue(GlobalStateMgrTestUtil.compareState(masterGlobalStateMgr, slaveGlobalStateMgr));

        // master finish the transaction failed
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        Set<Long> errorReplicaIds = Sets.newHashSet();
        errorReplicaIds.add(GlobalStateMgrTestUtil.testReplicaId2);
        assertEquals(masterTransMgr.canTxnFinished(transactionState, errorReplicaIds, Sets.newHashSet()), false);
        masterTransMgr.finishTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, errorReplicaIds);
        assertEquals(TransactionStatus.COMMITTED, transactionState.getTransactionStatus());
        Replica replcia1 = tablet.getReplicaById(GlobalStateMgrTestUtil.testReplicaId1);
        Replica replcia2 = tablet.getReplicaById(GlobalStateMgrTestUtil.testReplicaId2);
        Replica replcia3 = tablet.getReplicaById(GlobalStateMgrTestUtil.testReplicaId3);
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 1, replcia1.getVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion, replcia2.getVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion, replcia3.getVersion());
        assertEquals(-1, replcia1.getLastFailedVersion());
        assertEquals(-1, replcia2.getLastFailedVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 1, replcia3.getLastFailedVersion());

        errorReplicaIds = Sets.newHashSet();
        Set<Long> unfinishedBackends = Sets.newHashSet(replcia2.getBackendId(), replcia3.getBackendId());
        assertEquals(masterTransMgr.canTxnFinished(transactionState, errorReplicaIds, unfinishedBackends), false);
        errorReplicaIds = Sets.newHashSet();
        assertEquals(masterTransMgr.canTxnFinished(transactionState, errorReplicaIds, Sets.newHashSet()), true);
        masterTransMgr.finishTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, errorReplicaIds);
        assertEquals(TransactionStatus.VISIBLE, masterTransMgr
                .getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId).getTransactionStatus());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 1, replcia1.getVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 1, replcia2.getVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion, replcia3.getVersion());
        assertEquals(-1, replcia1.getLastFailedVersion());
        assertEquals(-1, replcia2.getLastFailedVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 1, replcia3.getLastFailedVersion());

        // follower globalStateMgr replay the transaction
        transactionState = fakeEditLog.getTransaction(transactionId);
        FakeGlobalStateMgr.setGlobalStateMgr(slaveGlobalStateMgr);
        slaveTransMgr.replayUpsertTransactionState(transactionState);
        assertTrue(GlobalStateMgrTestUtil.compareState(masterGlobalStateMgr, slaveGlobalStateMgr));

        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        // commit another transaction with 1,3 success
        long transactionId2 = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable2,
                        transactionSource,
                        LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        tabletCommitInfo1 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId1);
        TabletCommitInfo tabletCommitInfo3 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1,
                GlobalStateMgrTestUtil.testBackendId3);
        transTablets = Lists.newArrayList();
        transTablets.add(tabletCommitInfo1);
        transTablets.add(tabletCommitInfo3);
        try {
            masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId2, transTablets,
                    Lists.newArrayList(), null);
            Assertions.fail();
        } catch (TabletQuorumFailedException e) {
            transactionState = masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId2);
            // check status is prepare, because the commit failed
            assertEquals(TransactionStatus.PREPARE, transactionState.getTransactionStatus());
        }

        // commit the second transaction with 1,2,3 success
        tabletCommitInfo1 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId1);
        tabletCommitInfo2 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId2);
        tabletCommitInfo3 = new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId3);
        transTablets = Lists.newArrayList();
        transTablets.add(tabletCommitInfo1);
        transTablets.add(tabletCommitInfo2);
        transTablets.add(tabletCommitInfo3);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId2, transTablets,
                Lists.newArrayList(), null);
        transactionState = fakeEditLog.getTransaction(transactionId2);
        // check status is commit
        assertEquals(TransactionStatus.COMMITTED, transactionState.getTransactionStatus());
        // check replica version
        testPartition = masterGlobalStateMgr.getLocalMetastore()
                .getTable(GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1)
                .getPartition(GlobalStateMgrTestUtil.testPartition1);
        // check partition version
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 1,
                testPartition.getDefaultPhysicalPartition().getVisibleVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 3, testPartition.getDefaultPhysicalPartition().getNextVersion());

        // follower globalStateMgr replay the transaction
        transactionState = fakeEditLog.getTransaction(transactionId2);
        FakeGlobalStateMgr.setGlobalStateMgr(slaveGlobalStateMgr);
        slaveTransMgr.replayUpsertTransactionState(transactionState);
        assertTrue(GlobalStateMgrTestUtil.compareState(masterGlobalStateMgr, slaveGlobalStateMgr));

        // master finish the transaction2
        errorReplicaIds = Sets.newHashSet();
        assertEquals(masterTransMgr.canTxnFinished(transactionState, errorReplicaIds, unfinishedBackends), false);
        errorReplicaIds = Sets.newHashSet();
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        masterTransMgr.finishTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId2, errorReplicaIds);
        assertEquals(TransactionStatus.VISIBLE, masterTransMgr
                .getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId2).getTransactionStatus());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 2, replcia1.getVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 2, replcia2.getVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion, replcia3.getVersion());
        assertEquals(-1, replcia1.getLastFailedVersion());
        assertEquals(-1, replcia2.getLastFailedVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 1, replcia3.getLastFailedVersion());

        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 2, replcia1.getLastSuccessVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 2, replcia2.getLastSuccessVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 2, replcia3.getLastSuccessVersion());
        // check partition version
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 2,
                testPartition.getDefaultPhysicalPartition().getVisibleVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 3, testPartition.getDefaultPhysicalPartition().getNextVersion());

        transactionState = fakeEditLog.getTransaction(transactionId2);
        FakeGlobalStateMgr.setGlobalStateMgr(slaveGlobalStateMgr);
        slaveTransMgr.replayUpsertTransactionState(transactionState);
        assertTrue(GlobalStateMgrTestUtil.compareState(masterGlobalStateMgr, slaveGlobalStateMgr));
    }

    @Test
    public void replayWithExpiredJob() throws Exception {
        Config.label_keep_max_second = 1;
        long dbId = 1;
        Assertions.assertEquals(0, masterTransMgr.getDatabaseTransactionMgr(dbId).getTransactionNum());

        // 1. replay a normal finished transaction
        TransactionState state =
                new TransactionState(dbId, new ArrayList<>(), 1, "label_a", null, LoadJobSourceType.BACKEND_STREAMING,
                        transactionSource, -1, -1);
        state.setTransactionStatus(TransactionStatus.ABORTED);
        state.setReason("fake reason");
        state.setFinishTime(System.currentTimeMillis() - 2000);
        masterTransMgr.replayUpsertTransactionState(state);
        Assertions.assertEquals(0, masterTransMgr.getDatabaseTransactionMgr(dbId).getTransactionNum());

        // 2. replay a expired transaction
        TransactionState state2 =
                new TransactionState(dbId, new ArrayList<>(), 2, "label_b", null, LoadJobSourceType.BACKEND_STREAMING,
                        transactionSource, -1, -1);
        state2.setTransactionStatus(TransactionStatus.ABORTED);
        state2.setReason("fake reason");
        state2.setFinishTime(System.currentTimeMillis());
        masterTransMgr.replayUpsertTransactionState(state2);
        Assertions.assertEquals(1, masterTransMgr.getDatabaseTransactionMgr(dbId).getTransactionNum());

        Thread.sleep(2000);
        // 3. replay a valid transaction, let state expire
        TransactionState state3 =
                new TransactionState(dbId, new ArrayList<>(), 3, "label_c", null, LoadJobSourceType.BACKEND_STREAMING,
                        transactionSource, -1, -1);
        state3.setTransactionStatus(TransactionStatus.ABORTED);
        state3.setReason("fake reason");
        state3.setFinishTime(System.currentTimeMillis());
        masterTransMgr.replayUpsertTransactionState(state3);
        Assertions.assertEquals(2, masterTransMgr.getDatabaseTransactionMgr(dbId).getTransactionNum());

        // 4. write (state, state2) to image
        File tempFile = File.createTempFile("GlobalTransactionMgrTest", ".image");
        System.err.println("write image " + tempFile.getAbsolutePath());
        DataOutputStream dos = new DataOutputStream(new FileOutputStream(tempFile));
        ImageWriter imageWriter = new ImageWriter("", 0);
        imageWriter.setOutputStream(dos);
        masterTransMgr.saveTransactionStateV2(imageWriter);
        dos.close();

        masterTransMgr.removeDatabaseTransactionMgr(dbId);
        masterTransMgr.addDatabaseTransactionMgr(dbId);

        // 4. read & check if expired
        DataInputStream dis = new DataInputStream(new FileInputStream(tempFile));
        Assertions.assertEquals(0, masterTransMgr.getDatabaseTransactionMgr(dbId).getTransactionNum());
        SRMetaBlockReader srMetaBlockReader = new SRMetaBlockReaderV2(new JsonReader(new InputStreamReader(dis)));
        masterTransMgr.loadTransactionStateV2(srMetaBlockReader);
        dis.close();
        Assertions.assertEquals(1, masterTransMgr.getDatabaseTransactionMgr(dbId).getTransactionNum());
        tempFile.delete();
    }

    @Test
    public void testPrepareTransaction() throws StarRocksException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);

        long transactionId = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable1,
                        transactionSource,
                        LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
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

        TManualLoadTxnCommitAttachment loadTxnCommitAttachment = new TManualLoadTxnCommitAttachment();
        loadTxnCommitAttachment.setLoadedRows(100);
        loadTxnCommitAttachment.setLoadedBytes(10000);
        loadTxnCommitAttachment.setFilteredRows(0);
        TxnCommitAttachment txnCommitAttachment = new ManualLoadTxnCommitAttachment(loadTxnCommitAttachment);
        TableMetricsEntity entity = TableMetricsRegistry.getInstance().getMetricsEntity(GlobalStateMgrTestUtil.testTableId1);
        assertEquals(0, entity.counterStreamLoadRowsTotal.getValue().intValue());
        assertEquals(0, entity.counterStreamLoadBytesTotal.getValue().intValue());
        assertEquals(0, entity.counterStreamLoadFinishedTotal.getValue().intValue());
        masterTransMgr.prepareTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, -1, transTablets,
                Lists.newArrayList(), txnCommitAttachment);
        TransactionState transactionState = fakeEditLog.getTransaction(transactionId);
        assertEquals(TransactionStatus.PREPARED, transactionState.getTransactionStatus());

        try {
            masterTransMgr.commitPreparedTransaction(
                    masterGlobalStateMgr.getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDbId1), transactionId,
                    (long) 1000);
            Assertions.fail("should throw publish timeout exception");
        } catch (StarRocksException e) {
        }
        transactionState = fakeEditLog.getTransaction(transactionId);
        assertEquals(TransactionStatus.COMMITTED, transactionState.getTransactionStatus());
        slaveTransMgr.replayUpsertTransactionState(transactionState);

        Set<Long> errorReplicaIds = Sets.newHashSet();
        errorReplicaIds.add(GlobalStateMgrTestUtil.testReplicaId1);
        masterTransMgr.finishTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, errorReplicaIds);
        assertEquals(100, entity.counterStreamLoadRowsTotal.getValue().intValue());
        assertEquals(10000, entity.counterStreamLoadBytesTotal.getValue().intValue());
        assertEquals(1, entity.counterStreamLoadFinishedTotal.getValue().intValue());
        transactionState = fakeEditLog.getTransaction(transactionId);
        assertEquals(TransactionStatus.VISIBLE, transactionState.getTransactionStatus());
        // check replica version
        Partition testPartition =
                masterGlobalStateMgr.getLocalMetastore()
                        .getTable(GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1)
                        .getPartition(GlobalStateMgrTestUtil.testPartition1);
        // check partition version
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 1,
                testPartition.getDefaultPhysicalPartition().getVisibleVersion());
        assertEquals(GlobalStateMgrTestUtil.testStartVersion + 2, testPartition.getDefaultPhysicalPartition().getNextVersion());
        // check partition next version
        LocalTablet tablet =
                (LocalTablet) testPartition.getDefaultPhysicalPartition().getIndex(GlobalStateMgrTestUtil.testIndexId1)
                        .getTablet(GlobalStateMgrTestUtil.testTabletId1);
        for (Replica replica : tablet.getImmutableReplicas()) {
            if (replica.getId() == GlobalStateMgrTestUtil.testReplicaId1) {
                assertEquals(GlobalStateMgrTestUtil.testStartVersion, replica.getVersion());
            } else {
                assertEquals(GlobalStateMgrTestUtil.testStartVersion + 1, replica.getVersion());
            }

        }
        // slave replay new state and compare globalStateMgr
        slaveTransMgr.replayUpsertTransactionState(transactionState);
        assertTrue(GlobalStateMgrTestUtil.compareState(masterGlobalStateMgr, slaveGlobalStateMgr));
    }

    @Test
    public void testPrepareTransactionEditLogException() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long transactionId = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        UUIDUtil.genUUID().toString(), transactionSource,
                        LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

        EditLog spyEditLog = spy(masterGlobalStateMgr.getEditLog());
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logInsertTransactionState(any(TransactionState.class), any());
        EditLog originalEditLog = replaceDatabaseTransactionMgrEditLog(spyEditLog);
        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> masterTransMgr.prepareTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, -1,
                            buildTabletCommitInfos(), Lists.newArrayList(), null));
            assertEditLogWriteFailed(exception);
            TransactionState transactionState =
                    masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId);
            assertEquals(TransactionStatus.PREPARE, transactionState.getTransactionStatus());
            assertTrue(transactionState.getIdToTableCommitInfos().isEmpty());
        } finally {
            replaceDatabaseTransactionMgrEditLog(originalEditLog);
        }
    }

    @Test
    public void testCommitPreparedTransactionEditLogException() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long transactionId = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        UUIDUtil.genUUID().toString(), transactionSource,
                        LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        masterTransMgr.prepareTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, -1,
                buildTabletCommitInfos(), Lists.newArrayList(), null);
        assertEquals(TransactionStatus.PREPARED,
                masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId).getTransactionStatus());

        EditLog spyEditLog = spy(masterGlobalStateMgr.getEditLog());
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logInsertTransactionState(any(TransactionState.class), any());
        EditLog originalEditLog = replaceDatabaseTransactionMgrEditLog(spyEditLog);
        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> masterTransMgr.commitPreparedTransaction(
                            masterGlobalStateMgr.getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDbId1),
                            transactionId, 1000L));
            assertEditLogWriteFailed(exception);
            assertEquals(TransactionStatus.PREPARED, masterTransMgr
                    .getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId).getTransactionStatus());
        } finally {
            replaceDatabaseTransactionMgrEditLog(originalEditLog);
        }
    }

    @Test
    public void testFinishTransactionEditLogException() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long transactionId = masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        UUIDUtil.genUUID().toString(), transactionSource,
                        LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, buildTabletCommitInfos(),
                Lists.newArrayList(), null);

        Partition testPartition = masterGlobalStateMgr.getLocalMetastore()
                .getTable(GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1)
                .getPartition(GlobalStateMgrTestUtil.testPartition1);
        long visibleVersionBefore = testPartition.getDefaultPhysicalPartition().getVisibleVersion();

        EditLog spyEditLog = spy(masterGlobalStateMgr.getEditLog());
        doThrow(new RuntimeException("EditLog write failed"))
                .when(spyEditLog).logInsertTransactionState(any(TransactionState.class), any());
        EditLog originalEditLog = replaceDatabaseTransactionMgrEditLog(spyEditLog);
        try {
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> masterTransMgr.finishTransaction(GlobalStateMgrTestUtil.testDbId1,
                            transactionId, Sets.newHashSet()));
            assertEditLogWriteFailed(exception);
            assertEquals(TransactionStatus.COMMITTED, masterTransMgr
                    .getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId).getTransactionStatus());
            assertEquals(visibleVersionBefore, testPartition.getDefaultPhysicalPartition().getVisibleVersion());
        } finally {
            replaceDatabaseTransactionMgrEditLog(originalEditLog);
        }
    }

    @Test
    public void testSaveLoadJsonFormatImage() throws Exception {
        masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable1,
                        transactionSource,
                        LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

        UtFrameUtils.PseudoImage pseudoImage = new UtFrameUtils.PseudoImage();
        masterTransMgr.saveTransactionStateV2(pseudoImage.getImageWriter());

        GlobalTransactionMgr followerTransMgr = new GlobalTransactionMgr(masterGlobalStateMgr);
        followerTransMgr.addDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        SRMetaBlockReader reader = new SRMetaBlockReaderV2(pseudoImage.getJsonReader());
        followerTransMgr.loadTransactionStateV2(reader);
        reader.close();

        Assertions.assertEquals(1, followerTransMgr.getTransactionNum());
    }

    @Test
    public void testRetryCommitOnRateLimitExceededTimeout()
            throws StarRocksException {
        Database db = new Database(10, "db0");
        GlobalTransactionMgr globalTransactionMgr = spy(new GlobalTransactionMgr(GlobalStateMgr.getCurrentState()));
        DatabaseTransactionMgr dbTransactionMgr = spy(new DatabaseTransactionMgr(10L, GlobalStateMgr.getCurrentState()));
        TransactionState transactionState = spy(new TransactionState());

        long now = System.currentTimeMillis();
        doReturn(transactionState).when(globalTransactionMgr).getTransactionState(db.getId(), 1001);
        doReturn(dbTransactionMgr).when(globalTransactionMgr).getDatabaseTransactionMgr(db.getId());
        doThrow(new CommitRateExceededException(1001, now + 60 * 1000L))
                .when(dbTransactionMgr)
                .commitTransaction(1001L, Collections.emptyList(), Collections.emptyList(), null);
        Assertions.assertThrows(CommitRateExceededException.class,
                () -> globalTransactionMgr.commitAndPublishTransaction(db, 1001,
                Collections.emptyList(), Collections.emptyList(), 10, null));
    }

    // Like retryCommitOnRateLimitExceeded, the interruptible retry commits once the commit rate limit allows it.
    @Test
    public void testInterruptibleRetryCommitCommitsAtTheAllowedCommitTime() throws Exception {
        Database db = new Database(10, "db0");
        GlobalTransactionMgr globalTransactionMgr = spy(new GlobalTransactionMgr(leaderState(false)));
        DatabaseTransactionMgr dbTransactionMgr = spy(new DatabaseTransactionMgr(10L, GlobalStateMgr.getCurrentState()));
        VisibleStateWaiter waiter = new VisibleStateWaiter(new TransactionState());
        doReturn(new TransactionState()).when(globalTransactionMgr).getTransactionState(db.getId(), 1001L);
        doReturn(dbTransactionMgr).when(globalTransactionMgr).getDatabaseTransactionMgr(db.getId());
        doThrow(new CommitRateExceededException(1001L, System.currentTimeMillis() + 50L))
                .doReturn(waiter)
                .when(dbTransactionMgr)
                .commitTransaction(1001L, Collections.emptyList(), Collections.emptyList(), null);

        Assertions.assertSame(waiter, globalTransactionMgr.retryCommitOnRateLimitExceededInterruptibly(db, 1001L,
                Collections.emptyList(), Collections.emptyList(), null, 10_000L));
        Mockito.verify(dbTransactionMgr, Mockito.times(2))
                .commitTransaction(1001L, Collections.emptyList(), Collections.emptyList(), null);
    }

    // An interrupt, as from the shutdownNow() of a demotion on the pool of a leader daemon, ends the wait for the
    // allowed commit time at once.
    @Test
    public void testInterruptibleRetryCommitStopsWaitingOnInterrupt() throws Exception {
        Database db = new Database(10, "db0");
        GlobalTransactionMgr globalTransactionMgr = spy(new GlobalTransactionMgr(leaderState(false)));
        DatabaseTransactionMgr dbTransactionMgr = spy(new DatabaseTransactionMgr(10L, GlobalStateMgr.getCurrentState()));
        doReturn(new TransactionState()).when(globalTransactionMgr).getTransactionState(db.getId(), 1001L);
        doReturn(dbTransactionMgr).when(globalTransactionMgr).getDatabaseTransactionMgr(db.getId());
        CountDownLatch commitDelayed = new CountDownLatch(1);
        Mockito.doAnswer(invocation -> {
            commitDelayed.countDown();
            throw new CommitRateExceededException(1001L, System.currentTimeMillis() + 60_000L);
        }).when(dbTransactionMgr).commitTransaction(1001L, Collections.emptyList(), Collections.emptyList(), null);

        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread committer = new Thread(() -> {
            try {
                globalTransactionMgr.retryCommitOnRateLimitExceededInterruptibly(db, 1001L, Collections.emptyList(),
                        Collections.emptyList(), null, 120_000L);
            } catch (Throwable e) {
                thrown.set(e);
            }
        }, "interruptible-commit");
        committer.start();
        Assertions.assertTrue(commitDelayed.await(30, TimeUnit.SECONDS));
        committer.interrupt();
        committer.join(10_000L);

        Assertions.assertFalse(committer.isAlive(), "the commit kept waiting for the allowed commit time");
        Assertions.assertTrue(thrown.get() instanceof InterruptedException, String.valueOf(thrown.get()));
    }

    // Once this FE is leaving the leader role, the wait for the allowed commit time ends, also without an interrupt.
    @Test
    public void testInterruptibleRetryCommitStopsWaitingWhenLeavingTheLeaderRole() throws Exception {
        Database db = new Database(10, "db0");
        GlobalTransactionMgr globalTransactionMgr = spy(new GlobalTransactionMgr(leaderState(true)));
        DatabaseTransactionMgr dbTransactionMgr = spy(new DatabaseTransactionMgr(10L, GlobalStateMgr.getCurrentState()));
        doReturn(new TransactionState()).when(globalTransactionMgr).getTransactionState(db.getId(), 1001L);
        doReturn(dbTransactionMgr).when(globalTransactionMgr).getDatabaseTransactionMgr(db.getId());
        doThrow(new CommitRateExceededException(1001L, System.currentTimeMillis() + 60_000L))
                .when(dbTransactionMgr)
                .commitTransaction(1001L, Collections.emptyList(), Collections.emptyList(), null);

        long startMs = System.currentTimeMillis();
        StarRocksException e = Assertions.assertThrows(StarRocksException.class,
                () -> globalTransactionMgr.retryCommitOnRateLimitExceededInterruptibly(db, 1001L,
                        Collections.emptyList(), Collections.emptyList(), null, 120_000L));
        Assertions.assertTrue(e.getMessage().contains("leaving the leader role"), e.getMessage());
        Assertions.assertTrue(System.currentTimeMillis() - startMs < 30_000L);
    }

    // Like retryCommitOnRateLimitExceeded, the interruptible retry fails at once when the commit rate limit allows the
    // commit only after the timeout.
    @Test
    public void testInterruptibleRetryCommitFailsWhenAllowedOnlyAfterTheTimeout() throws Exception {
        Database db = new Database(10, "db0");
        GlobalTransactionMgr globalTransactionMgr = spy(new GlobalTransactionMgr(leaderState(false)));
        DatabaseTransactionMgr dbTransactionMgr = spy(new DatabaseTransactionMgr(10L, GlobalStateMgr.getCurrentState()));
        doReturn(new TransactionState()).when(globalTransactionMgr).getTransactionState(db.getId(), 1001L);
        doReturn(dbTransactionMgr).when(globalTransactionMgr).getDatabaseTransactionMgr(db.getId());
        doThrow(new CommitRateExceededException(1001L, System.currentTimeMillis() + 60_000L))
                .when(dbTransactionMgr)
                .commitTransaction(1001L, Collections.emptyList(), Collections.emptyList(), null);

        Assertions.assertThrows(CommitRateExceededException.class,
                () -> globalTransactionMgr.retryCommitOnRateLimitExceededInterruptibly(db, 1001L,
                        Collections.emptyList(), Collections.emptyList(), null, 10L));
    }

    // the state of an FE that is leaving the leader role or not, which the wait for the allowed commit time checks
    private static GlobalStateMgr leaderState(boolean leaving) {
        GlobalStateMgr state = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(state.shouldStopPublishWaitAfterCommit()).thenReturn(leaving);
        return state;
    }

    @Test
    public void testRetryCommitPreparedOnRateLimitExceeded() throws StarRocksException {
        Database db = new Database(10, "db0");
        GlobalTransactionMgr globalTransactionMgr = spy(new GlobalTransactionMgr(GlobalStateMgr.getCurrentState()));
        DatabaseTransactionMgr dbTransactionMgr = spy(new DatabaseTransactionMgr(10L, GlobalStateMgr.getCurrentState()));
        TransactionState transactionState = new TransactionState();
        VisibleStateWaiter waiter = new VisibleStateWaiter(new TransactionState());

        doReturn(transactionState).when(globalTransactionMgr).getTransactionState(db.getId(), 1001L);
        doReturn(dbTransactionMgr).when(globalTransactionMgr).getDatabaseTransactionMgr(db.getId());
        doThrow(new CommitRateExceededException(1001, System.currentTimeMillis()))
                .doReturn(waiter)
                .when(dbTransactionMgr)
                .commitPreparedTransaction(1001L);

        Assertions.assertSame(waiter,
                globalTransactionMgr.retryCommitPreparedOnRateLimitExceeded(db, 1001L, 1000L));

        Mockito.verify(dbTransactionMgr, Mockito.times(2)).commitPreparedTransaction(1001L);
    }

    @Test
    public void testRetryCommitPreparedUsesRemainingLockTimeout() throws StarRocksException {
        Database db = new Database(10, "db0");
        GlobalTransactionMgr globalTransactionMgr = spy(new GlobalTransactionMgr(GlobalStateMgr.getCurrentState()));
        VisibleStateWaiter waiter = new VisibleStateWaiter(new TransactionState());
        long timeoutMs = 1000L;

        doThrow(new CommitRateExceededException(1001L, System.currentTimeMillis() + 50L))
                .doReturn(waiter)
                .when(globalTransactionMgr)
                .commitPreparedTransactionUnderIntensiveDbLock(
                        Mockito.eq(db), Mockito.eq(1001L), Mockito.anyLong());

        Assertions.assertSame(waiter,
                globalTransactionMgr.retryCommitPreparedOnRateLimitExceeded(db, 1001L, timeoutMs));

        ArgumentCaptor<Long> lockTimeoutCaptor = ArgumentCaptor.forClass(Long.class);
        Mockito.verify(globalTransactionMgr, Mockito.times(2))
                .commitPreparedTransactionUnderIntensiveDbLock(
                        Mockito.eq(db), Mockito.eq(1001L), lockTimeoutCaptor.capture());
        List<Long> lockTimeouts = lockTimeoutCaptor.getAllValues();
        Assertions.assertEquals(timeoutMs, lockTimeouts.get(0));
        Assertions.assertTrue(lockTimeouts.get(1) > 0L);
        Assertions.assertTrue(lockTimeouts.get(1) < timeoutMs);
    }

    @Test
    public void testRetryCommitPreparedOnRateLimitExceededTimeout() throws StarRocksException {
        Database db = new Database(10, "db0");
        GlobalTransactionMgr globalTransactionMgr = spy(new GlobalTransactionMgr(GlobalStateMgr.getCurrentState()));
        DatabaseTransactionMgr dbTransactionMgr = spy(new DatabaseTransactionMgr(10L, GlobalStateMgr.getCurrentState()));
        TransactionState transactionState = new TransactionState();

        doReturn(transactionState).when(globalTransactionMgr).getTransactionState(db.getId(), 1001L);
        doReturn(dbTransactionMgr).when(globalTransactionMgr).getDatabaseTransactionMgr(db.getId());
        doThrow(new CommitRateExceededException(1001, System.currentTimeMillis() + 60_000L))
                .when(dbTransactionMgr)
                .commitPreparedTransaction(1001L);

        Assertions.assertThrows(CommitRateExceededException.class,
                () -> globalTransactionMgr.retryCommitPreparedOnRateLimitExceeded(db, 1001L, 10L));
    }

    @Test
    public void testPublishVersionTimeout()
            throws StarRocksException, LockTimeoutException {
        Database db = new Database(10, "db0");
        GlobalTransactionMgr globalTransactionMgr = spy(new GlobalTransactionMgr(GlobalStateMgr.getCurrentState()));
        DatabaseTransactionMgr dbTransactionMgr = spy(new DatabaseTransactionMgr(10L, GlobalStateMgr.getCurrentState()));
        TransactionState transactionState = spy(new TransactionState());

        doReturn(dbTransactionMgr).when(globalTransactionMgr).getDatabaseTransactionMgr(db.getId());
        doReturn(transactionState).when(globalTransactionMgr).getTransactionState(db.getId(), 1001);
        doReturn(new VisibleStateWaiter(new TransactionState()))
                .when(dbTransactionMgr)
                .commitTransaction(1001L, Collections.emptyList(), Collections.emptyList(), null);
        Assertions.assertFalse(globalTransactionMgr.commitAndPublishTransaction(db, 1001,
                Collections.emptyList(), Collections.emptyList(), 2, null));
    }

    @Test
    public void testPublishWaitStopsAfterCommitWhenLeaderDemotes()
            throws Exception {
        Database db = new Database(10, "db0");
        GlobalStateMgr globalStateMgr = spy(GlobalStateMgrTestUtil.createTestState());
        GlobalTransactionMgr globalTransactionMgr = spy(new GlobalTransactionMgr(globalStateMgr));
        DatabaseTransactionMgr dbTransactionMgr = spy(new DatabaseTransactionMgr(10L, globalStateMgr));
        TransactionState transactionState = spy(new TransactionState());

        doReturn(true).when(globalStateMgr).isLeader();
        doReturn(false).when(globalStateMgr).isLeaderWorkAdmissionOpen();
        doReturn(false).when(globalStateMgr).isLeaderDemoting();
        doReturn(dbTransactionMgr).when(globalTransactionMgr).getDatabaseTransactionMgr(db.getId());
        doReturn(transactionState).when(globalTransactionMgr).getTransactionState(db.getId(), 1001);
        doReturn(new VisibleStateWaiter(new TransactionState()))
                .when(dbTransactionMgr)
                .commitTransaction(1001L, Collections.emptyList(), Collections.emptyList(), null);

        long startMs = System.currentTimeMillis();
        Assertions.assertFalse(globalTransactionMgr.commitAndPublishTransaction(db, 1001,
                Collections.emptyList(), Collections.emptyList(), 1500, null));
        long elapsedMs = System.currentTimeMillis() - startMs;
        Assertions.assertTrue(elapsedMs < 1000, "publish wait should stop quickly after leader demotion");
    }

    @Test
    public void testRetryCommitOnRateLimitExceededThrowUnexpectedException()
            throws StarRocksException {
        Database db = new Database(10, "db0");
        GlobalTransactionMgr globalTransactionMgr = spy(new GlobalTransactionMgr(GlobalStateMgr.getCurrentState()));
        DatabaseTransactionMgr dbTransactionMgr = spy(new DatabaseTransactionMgr(10L, GlobalStateMgr.getCurrentState()));

        doReturn(dbTransactionMgr).when(globalTransactionMgr).getDatabaseTransactionMgr(db.getId());
        doThrow(NullPointerException.class)
                .when(dbTransactionMgr)
                .commitTransaction(1001L, Collections.emptyList(), Collections.emptyList(), null);
        Assertions.assertThrows(StarRocksException.class, () -> globalTransactionMgr.commitAndPublishTransaction(db, 1001,
                Collections.emptyList(), Collections.emptyList(), 10, null));
    }

    @Test
    public void testRetryCommitMissingTransactionDoesNotThrowNpe()
            throws StarRocksException {
        Database db = new Database(10, "db0");
        GlobalTransactionMgr globalTransactionMgr = spy(new GlobalTransactionMgr(GlobalStateMgr.getCurrentState()));

        doReturn(null).when(globalTransactionMgr).getTransactionState(db.getId(), 1001);
        StarRocksException exception = Assertions.assertThrows(StarRocksException.class,
                () -> globalTransactionMgr.commitAndPublishTransaction(db, 1001,
                        Collections.emptyList(), Collections.emptyList(), 10, null));
        Assertions.assertTrue(exception.getMessage().contains("transaction not found: 1001"));
        Assertions.assertFalse(exception.getMessage().contains("Cannot invoke"));
    }

    @Test
    public void testRetryCommitOnRateLimitExceededThrowLockTimeoutException()
            throws StarRocksException, LockTimeoutException {
        Database db = new Database(10L, "db0");
        GlobalTransactionMgr globalTransactionMgr = spy(new GlobalTransactionMgr(GlobalStateMgr.getCurrentState()));
        TransactionState transactionState = new TransactionState();
        doReturn(transactionState)
                .when(globalTransactionMgr)
                .getTransactionState(10L, 1001L);

        doThrow(LockTimeoutException.class)
                .when(globalTransactionMgr)
                .retryCommitOnRateLimitExceeded(db, 1001L, Collections.emptyList(), Collections.emptyList(), null, 10L);
        Assertions.assertThrows(LockTimeoutException.class, () -> globalTransactionMgr.commitAndPublishTransaction(db, 1001L,
                Collections.emptyList(), Collections.emptyList(), 10L, null));
    }

    @Test
    public void testGetTransactionNumByCoordinateBe() throws LabelAlreadyUsedException, AnalysisException,
            RunningTxnExceedException, DuplicatedRequestException {
        masterTransMgr
                .beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        GlobalStateMgrTestUtil.testTxnLable1,
                        transactionSourceBe,
                        LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        long res = masterTransMgr.getTransactionNumByCoordinateBe("localbe");
        assertEquals(1, res);
    }

    @Test
    public void testBeginTransactionFailed() {
        Config.disable_load_job = true;
        boolean exceptionThrown = false;
        try {
            masterTransMgr.beginTransaction(1L, null, "xxx", null, null, LoadJobSourceType.FRONTEND, 1L, 1000L);
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof ErrorReportException);
            Assertions.assertEquals(ErrorCode.ERR_BEGIN_TXN_FAILED, ((ErrorReportException) e).getErrorCode());
            exceptionThrown = true;
        } finally {
            Config.disable_load_job = false;
        }
        Assertions.assertTrue(exceptionThrown);

        Config.metadata_enable_recovery_mode = true;
        exceptionThrown = false;
        try {
            masterTransMgr.beginTransaction(1L, null, "xxx", null, null, LoadJobSourceType.FRONTEND, 1L, 1000L);
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof ErrorReportException);
            Assertions.assertEquals(ErrorCode.ERR_BEGIN_TXN_FAILED, ((ErrorReportException) e).getErrorCode());
            exceptionThrown = true;
        } finally {
            Config.metadata_enable_recovery_mode = false;
        }
        Assertions.assertTrue(exceptionThrown);

        GlobalStateMgr.getCurrentState().setSafeMode(true);
        exceptionThrown = false;
        try {
            masterTransMgr.beginTransaction(1L, null, "xxx", null, null, LoadJobSourceType.FRONTEND, 1L, 1000L);
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof ErrorReportException);
            Assertions.assertEquals(ErrorCode.ERR_BEGIN_TXN_FAILED, ((ErrorReportException) e).getErrorCode());
            exceptionThrown = true;
        } finally {
            GlobalStateMgr.getCurrentState().setSafeMode(false);
        }
        Assertions.assertTrue(exceptionThrown);
    }

    @Test
    public void testCommitLockTimeout() throws StarRocksException, LockTimeoutException {
        Database db = new Database(10L, "db0");
        GlobalTransactionMgr globalTransactionMgr = spy(new GlobalTransactionMgr(GlobalStateMgr.getCurrentState()));
        doThrow(LockTimeoutException.class)
                .when(globalTransactionMgr)
                .commitAndPublishTransaction(db, 1001L, Collections.emptyList(), Collections.emptyList(), 10L, null);
        Assertions.assertThrows(ErrorReportException.class, () -> globalTransactionMgr.commitAndPublishTransaction(db, 1001L,
                Collections.emptyList(), Collections.emptyList(), 10L));
    }

    @Test
    public void testCheckValidTimeoutSecond() {
        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class,
                "Invalid timeout: '1'. Expected values should be between 2 and 3 seconds",
                () -> GlobalTransactionMgr.checkValidTimeoutSecond(1, 3, 2));
    }

    @Test
    public void testGetLabelStatus() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        String label = UUIDUtil.genUUID().toString();
        TransactionStateSnapshot state1 = masterTransMgr.getLabelStatus(GlobalStateMgrTestUtil.testDbId1, label);
        Assertions.assertNotNull(state1);
        Assertions.assertEquals(TransactionStatus.UNKNOWN, state1.getStatus());
        Assertions.assertNull(state1.getReason());

        masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1, Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                        label, transactionSource, LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        TransactionStateSnapshot state2 = masterTransMgr.getLabelStatus(GlobalStateMgrTestUtil.testDbId1, label);
        Assertions.assertNotNull(state2);
        Assertions.assertEquals(TransactionStatus.PREPARE, state2.getStatus());
        Assertions.assertEquals("", state2.getReason());

        masterTransMgr.abortTransaction(GlobalStateMgrTestUtil.testDbId1, label, "artificial failure");
        TransactionStateSnapshot state3 = masterTransMgr.getLabelStatus(GlobalStateMgrTestUtil.testDbId1, label);
        Assertions.assertNotNull(state3);
        Assertions.assertEquals(TransactionStatus.ABORTED, state3.getStatus());
        Assertions.assertEquals("artificial failure", state3.getReason());
    }

    private List<TabletCommitInfo> buildTabletCommitInfos() {
        return Lists.newArrayList(
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId1),
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId2),
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId3));
    }

    private EditLog replaceDatabaseTransactionMgrEditLog(EditLog editLog) throws Exception {
        DatabaseTransactionMgr dbTransactionMgr = masterTransMgr.getDatabaseTransactionMgr(GlobalStateMgrTestUtil.testDbId1);
        EditLog originalEditLog = Deencapsulation.getField(dbTransactionMgr, "editLog");
        Deencapsulation.setField(dbTransactionMgr, "editLog", editLog);
        return originalEditLog;
    }

    private void assertEditLogWriteFailed(RuntimeException exception) {
        Assertions.assertTrue(exception.getMessage().contains("EditLog write failed")
                || exception.getCause() != null && exception.getCause().getMessage().contains("EditLog write failed"));
    }

    // ===========================================================================
    // Tests for ADMIN SKIP COMMITTED TRANSACTION
    // (DatabaseTransactionMgr.markCommittedTransactionAsNoOpPublish &
    //  GlobalTransactionMgr.markCommittedTransactionAsNoOpPublish)
    // ===========================================================================

    @Test
    public void testMarkNoOpPublishRejectsWhenConfigDisabled() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        // Begin and commit a transaction so it sits in COMMITTED state.
        long txnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                UUIDUtil.genUUID().toString(), transactionSource,
                LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, txnId,
                buildTabletCommitInfos(), Lists.newArrayList(), null);
        assertEquals(TransactionStatus.COMMITTED,
                masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, txnId).getTransactionStatus());

        boolean original = Config.enable_admin_skip_committed_txn;
        Config.enable_admin_skip_committed_txn = false;
        try {
            StarRocksException ex = Assertions.assertThrows(StarRocksException.class,
                    () -> masterTransMgr.markCommittedTransactionAsNoOpPublish(txnId, "disabled-test"));
            Assertions.assertTrue(ex.getMessage().contains("disabled"),
                    "error must mention the config gate, got: " + ex.getMessage());
        } finally {
            Config.enable_admin_skip_committed_txn = original;
        }
    }

    @Test
    public void testMarkNoOpPublishRejectsNonCommittedState() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        // Begin only — the txn is in PREPARE, not COMMITTED.
        long txnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                UUIDUtil.genUUID().toString(), transactionSource,
                LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        assertEquals(TransactionStatus.PREPARE,
                masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, txnId).getTransactionStatus());

        boolean original = Config.enable_admin_skip_committed_txn;
        Config.enable_admin_skip_committed_txn = true;
        try {
            StarRocksException ex = Assertions.assertThrows(StarRocksException.class,
                    () -> masterTransMgr.markCommittedTransactionAsNoOpPublish(txnId, "wrong-state"));
            Assertions.assertTrue(ex.getMessage().contains("COMMITTED"),
                    "error must mention COMMITTED requirement, got: " + ex.getMessage());
        } finally {
            Config.enable_admin_skip_committed_txn = original;
        }
    }

    @Test
    public void testMarkNoOpPublishRejectsUnsupportedSourceType() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        // DELETE is not in the supported source-type whitelist.
        long txnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                UUIDUtil.genUUID().toString(), transactionSource,
                LoadJobSourceType.DELETE, Config.stream_load_default_timeout_second);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, txnId,
                buildTabletCommitInfos(), Lists.newArrayList(), null);

        boolean original = Config.enable_admin_skip_committed_txn;
        Config.enable_admin_skip_committed_txn = true;
        try {
            StarRocksException ex = Assertions.assertThrows(StarRocksException.class,
                    () -> masterTransMgr.markCommittedTransactionAsNoOpPublish(txnId, "wrong-source-type"));
            Assertions.assertTrue(ex.getMessage().contains("source type"),
                    "error must mention source type rejection, got: " + ex.getMessage());
        } finally {
            Config.enable_admin_skip_committed_txn = original;
        }
    }

    @Test
    public void testMarkNoOpPublishHappyPath() throws Exception {
        // Make the OlapTable fixture look like a lake table with file_bundling=true
        // so the full success path executes (state validation, idempotency check,
        // mark+persist via edit log, audit log). Without this MockUp the fixture's
        // regular OlapTable is rejected at the lake-table validation.
        new MockUp<OlapTable>() {
            @Mock
            public boolean isCloudNativeTable() {
                return true;
            }
            @Mock
            public Boolean isFileBundling() {
                return Boolean.TRUE;
            }
        };

        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long txnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                UUIDUtil.genUUID().toString(), transactionSource,
                LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, txnId,
                buildTabletCommitInfos(), Lists.newArrayList(), null);
        Assertions.assertEquals(TransactionStatus.COMMITTED,
                masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, txnId).getTransactionStatus());

        boolean original = Config.enable_admin_skip_committed_txn;
        Config.enable_admin_skip_committed_txn = true;
        try {
            masterTransMgr.markCommittedTransactionAsNoOpPublish(txnId, "happy-path-test");

            TransactionState state = masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, txnId);
            Assertions.assertNotNull(state);
            Assertions.assertTrue(state.isNoOpPublish(),
                    "txn must be marked as no-op publish after successful call");
            Assertions.assertEquals("happy-path-test", state.getNoOpPublishReason());
            // Status remains COMMITTED — the daemon will later flip it to VISIBLE
            // after BE handles the no-op publish RPC.
            Assertions.assertEquals(TransactionStatus.COMMITTED, state.getTransactionStatus());

            // Second invocation is idempotent (state is already marked).
            masterTransMgr.markCommittedTransactionAsNoOpPublish(txnId, "second-call-ignored");
            TransactionState stateAfter = masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, txnId);
            // Reason from the FIRST call is preserved, not overwritten.
            Assertions.assertEquals("happy-path-test", stateAfter.getNoOpPublishReason());
        } finally {
            Config.enable_admin_skip_committed_txn = original;
        }
    }

    @Test
    public void testMarkNoOpPublishRejectsNonLakeTable() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        // The test fixture's testTableId1 is a regular OlapTable (not cloud-native),
        // so the lake-table validation must reject this txn.
        long txnId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1),
                UUIDUtil.genUUID().toString(), transactionSource,
                LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, txnId,
                buildTabletCommitInfos(), Lists.newArrayList(), null);

        boolean original = Config.enable_admin_skip_committed_txn;
        Config.enable_admin_skip_committed_txn = true;
        try {
            StarRocksException ex = Assertions.assertThrows(StarRocksException.class,
                    () -> masterTransMgr.markCommittedTransactionAsNoOpPublish(txnId, "non-lake-test"));
            Assertions.assertTrue(ex.getMessage().contains("shared-data") || ex.getMessage().contains("lake"),
                    "error must mention shared-data/lake requirement, got: " + ex.getMessage());
        } finally {
            Config.enable_admin_skip_committed_txn = original;
        }
    }

    @Test
    public void testExistCommittedTxnsReturnsFalseForAbsentDb() {
        // existCommittedTxns is invoked lock-free by the online optimize visibility gate. When the database
        // was dropped concurrently its DatabaseTransactionMgr is absent; the method must short-circuit to
        // "no committed txns" (return false) instead of NPEing on the missing manager.
        long absentDbId = 987654321L;
        Assertions.assertFalse(masterTransMgr.existCommittedTxns(absentDbId, 1L, 1L),
                "existCommittedTxns must return false (not NPE) for an absent DatabaseTransactionMgr");
    }

    @Test
    public void testExistCommittedTxnsTrueForPopulatedPartitionCommitInfo() {
        // A registered db whose committed txn lists the table and has a populated TableCommitInfo with the
        // queried PartitionCommitInfo must report an existing committed txn.
        long dbId = 222333444L;
        long tableId = 555L;
        long partitionId = 666L;

        TableCommitInfo tableCommitInfo = Mockito.mock(TableCommitInfo.class);
        Mockito.when(tableCommitInfo.getPartitionCommitInfo(partitionId))
                .thenReturn(Mockito.mock(PartitionCommitInfo.class));
        TransactionState txnState = Mockito.mock(TransactionState.class);
        Mockito.when(txnState.getTableIdList()).thenReturn(List.of(tableId));
        Mockito.when(txnState.getTableCommitInfo(tableId)).thenReturn(tableCommitInfo);
        DatabaseTransactionMgr dbTransactionMgr = Mockito.mock(DatabaseTransactionMgr.class);
        Mockito.when(dbTransactionMgr.getCommittedTxnList()).thenReturn(List.of(txnState));

        Map<Long, DatabaseTransactionMgr> dbMgrs = masterTransMgr.getAllDatabaseTransactionMgrs();
        dbMgrs.put(dbId, dbTransactionMgr);
        try {
            Assertions.assertTrue(masterTransMgr.existCommittedTxns(dbId, tableId, partitionId),
                    "existCommittedTxns must report the committed txn whose TableCommitInfo is populated");
        } finally {
            dbMgrs.remove(dbId);
        }
    }

    @Test
    public void testExistCommittedTxnsFalseWhenTableCommitInfoNull() {
        // A committed txn can list the table in its tableIdList before its TableCommitInfo is populated.
        // With a non-null partitionId, the `tableCommitInfo != null` guard must short-circuit and the method
        // must fall through to return false rather than NPE (it is called lock-free by the optimize gate).
        long dbId = 222333445L;
        long tableId = 777L;
        long partitionId = 888L;

        TransactionState txnState = Mockito.mock(TransactionState.class);
        Mockito.when(txnState.getTableIdList()).thenReturn(List.of(tableId));
        Mockito.when(txnState.getTableCommitInfo(tableId)).thenReturn(null);
        DatabaseTransactionMgr dbTransactionMgr = Mockito.mock(DatabaseTransactionMgr.class);
        Mockito.when(dbTransactionMgr.getCommittedTxnList()).thenReturn(List.of(txnState));

        Map<Long, DatabaseTransactionMgr> dbMgrs = masterTransMgr.getAllDatabaseTransactionMgrs();
        dbMgrs.put(dbId, dbTransactionMgr);
        try {
            Assertions.assertFalse(masterTransMgr.existCommittedTxns(dbId, tableId, partitionId),
                    "existCommittedTxns must return false (not NPE) when the committed txn's TableCommitInfo "
                            + "is not yet populated");
        } finally {
            dbMgrs.remove(dbId);
        }
    }

    // The test partition has logical id testPartitionId1 and physical id testPartitionId1 + 100, so this
    // pins down that conflicting transactions are matched by physical partition id: a caller that passes a
    // logical partition id used to silently match nothing, which let partition replacement drop the rows of
    // a concurrent load while the load still reported success.
    @Test
    public void testGetConflictingTxnIdsMatchesPhysicalPartitionId() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long logicalPartitionId = GlobalStateMgrTestUtil.testPartitionId1;
        long physicalPartitionId = logicalPartitionId + 100;

        long transactionId = beginTxnTargeting(physicalPartitionId);
        Assertions.assertEquals(TransactionStatus.PREPARE, masterTransMgr
                .getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId).getTransactionStatus());

        Assertions.assertEquals(Lists.newArrayList(transactionId),
                masterTransMgr.getConflictingTxnIds(GlobalStateMgrTestUtil.testDbId1,
                        GlobalStateMgrTestUtil.testTableId1, Sets.newHashSet(physicalPartitionId)));
        Assertions.assertTrue(masterTransMgr.getConflictingTxnIds(GlobalStateMgrTestUtil.testDbId1,
                GlobalStateMgrTestUtil.testTableId1, Sets.newHashSet(logicalPartitionId)).isEmpty());
    }

    @Test
    public void testGetConflictingTxnIdsIgnoresUnrelatedTargets() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long physicalPartitionId = GlobalStateMgrTestUtil.testPartitionId1 + 100;

        beginTxnTargeting(physicalPartitionId);

        // another partition of the same table must not be reported: ingestion into a partition that is not
        // being replaced has to leave the replacement alone
        Assertions.assertTrue(masterTransMgr.getConflictingTxnIds(GlobalStateMgrTestUtil.testDbId1,
                GlobalStateMgrTestUtil.testTableId1, Sets.newHashSet(physicalPartitionId + 1)).isEmpty());
        // another table must not be reported either
        Assertions.assertTrue(masterTransMgr.getConflictingTxnIds(GlobalStateMgrTestUtil.testDbId1,
                GlobalStateMgrTestUtil.testTableId1 + 1, Sets.newHashSet(physicalPartitionId)).isEmpty());
        // and neither must an empty target set
        Assertions.assertTrue(masterTransMgr.getConflictingTxnIds(GlobalStateMgrTestUtil.testDbId1,
                GlobalStateMgrTestUtil.testTableId1, Sets.newHashSet()).isEmpty());
    }

    // A transaction that already committed no longer carries loaded partition indexes only: its commit info
    // is the authoritative source, and it must keep blocking the replacement until it is visible.
    @Test
    public void testGetConflictingTxnIdsDetectsCommittedTxn() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long physicalPartitionId = GlobalStateMgrTestUtil.testPartitionId1 + 100;

        long transactionId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), GlobalStateMgrTestUtil.testTxnLable1,
                transactionSource, LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        List<TabletCommitInfo> transTablets = Lists.newArrayList(
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId1),
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId2),
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId3));
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, transactionId, transTablets,
                Lists.newArrayList(), null);

        TransactionState transactionState =
                masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId);
        Assertions.assertEquals(TransactionStatus.COMMITTED, transactionState.getTransactionStatus());
        Assertions.assertEquals(Lists.newArrayList(transactionId),
                masterTransMgr.getConflictingTxnIds(GlobalStateMgrTestUtil.testDbId1,
                        GlobalStateMgrTestUtil.testTableId1, Sets.newHashSet(physicalPartitionId)));
        // committed transactions are equally invisible to a logical partition id lookup
        Assertions.assertTrue(masterTransMgr.getConflictingTxnIds(GlobalStateMgrTestUtil.testDbId1,
                GlobalStateMgrTestUtil.testTableId1,
                Sets.newHashSet(GlobalStateMgrTestUtil.testPartitionId1)).isEmpty());
        Assertions.assertTrue(masterTransMgr.existCommittedTxns(GlobalStateMgrTestUtil.testDbId1,
                GlobalStateMgrTestUtil.testTableId1, physicalPartitionId));
    }

    @Test
    public void testCommittedTxnIgnoresPlannedButUnwrittenPartitions() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long dbId = GlobalStateMgrTestUtil.testDbId1;
        long tableId = GlobalStateMgrTestUtil.testTableId1;
        long writtenPartitionId = GlobalStateMgrTestUtil.testPartitionId1 + 100;
        long unwrittenPartitionId = writtenPartitionId + 1;
        long transactionId = beginTxnTargeting(writtenPartitionId);
        TransactionState plannedTxn = masterTransMgr.getTransactionState(dbId, transactionId);
        // A load without PARTITIONS can plan both, although every row routes to just one of them.
        plannedTxn.addPartitionLoadedIndexes(tableId, unwrittenPartitionId,
                Lists.newArrayList(GlobalStateMgrTestUtil.testIndexId1));
        List<TabletCommitInfo> transTablets = Lists.newArrayList(
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId1),
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId2),
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId3));
        masterTransMgr.commitTransaction(dbId, transactionId, transTablets, Lists.newArrayList(), null);

        TransactionState committedTxn = masterTransMgr.getTransactionState(dbId, transactionId);
        Assertions.assertEquals(TransactionStatus.COMMITTED, committedTxn.getTransactionStatus());
        Assertions.assertTrue(committedTxn.getLoadedPhysicalPartitionIds(tableId).contains(unwrittenPartitionId));
        Assertions.assertEquals(Map.of(writtenPartitionId, Lists.newArrayList(transactionId)),
                masterTransMgr.getConflictingTxnIdsByPartition(dbId, tableId,
                        Sets.newHashSet(writtenPartitionId, unwrittenPartitionId)));
        Assertions.assertTrue(masterTransMgr.getConflictingTxnIds(dbId, tableId,
                Sets.newHashSet(unwrittenPartitionId)).isEmpty());
        Assertions.assertEquals(Lists.newArrayList(transactionId),
                masterTransMgr.getConflictingTxnIds(dbId, tableId, Sets.newHashSet(writtenPartitionId)));
    }

    @Test
    public void testTouchedPartitionsRetainsConservativeFallback() {
        long tableId = GlobalStateMgrTestUtil.testTableId1;
        long plannedPartitionId = GlobalStateMgrTestUtil.testPartitionId1 + 100;
        long writtenPartitionId = plannedPartitionId + 1;
        Set<Long> queriedPartitions = Sets.newHashSet(plannedPartitionId, writtenPartitionId);
        TransactionState txn = new TransactionState();
        txn.addPartitionLoadedIndexes(tableId, plannedPartitionId,
                Lists.newArrayList(GlobalStateMgrTestUtil.testIndexId1));
        TableCommitInfo commitInfo = new TableCommitInfo(tableId);
        commitInfo.addPartitionCommitInfo(new PartitionCommitInfo(writtenPartitionId, 2, 0));
        txn.putIdToTableCommitInfo(tableId, commitInfo);

        for (TransactionStatus status : List.of(TransactionStatus.PREPARE, TransactionStatus.PREPARED)) {
            txn.setTransactionStatus(status);
            Assertions.assertEquals(queriedPartitions,
                    DatabaseTransactionMgr.getTouchedPartitions(txn, tableId, queriedPartitions));
        }
        txn.setTransactionStatus(TransactionStatus.COMMITTED);
        Assertions.assertEquals(Sets.newHashSet(writtenPartitionId),
                DatabaseTransactionMgr.getTouchedPartitions(txn, tableId, queriedPartitions));
        // An empty actual set is complete metadata, not a reason to resurrect planned targets.
        txn.putIdToTableCommitInfo(tableId, new TableCommitInfo(tableId));
        Assertions.assertTrue(DatabaseTransactionMgr.getTouchedPartitions(txn, tableId, queriedPartitions).isEmpty());

        txn.getIdToTableCommitInfos().clear();
        Assertions.assertEquals(Sets.newHashSet(plannedPartitionId),
                DatabaseTransactionMgr.getTouchedPartitions(txn, tableId, queriedPartitions));
        TableCommitInfo missingPartitionMap = Mockito.mock(TableCommitInfo.class);
        Mockito.when(missingPartitionMap.getIdToPartitionCommitInfo()).thenReturn(null);
        txn.putIdToTableCommitInfo(tableId, missingPartitionMap);
        Assertions.assertEquals(Sets.newHashSet(plannedPartitionId),
                DatabaseTransactionMgr.getTouchedPartitions(txn, tableId, queriedPartitions));
    }

    // The per partition lookup that partition replacement runs over all its source partitions at once: each
    // partition gets the transactions that target it, and a partition without any is left out.
    @Test
    public void testGetConflictingTxnIdsByPartitionReportsEachPartition() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long physicalPartitionId = GlobalStateMgrTestUtil.testPartitionId1 + 100;
        long otherPhysicalPartitionId = physicalPartitionId + 1;

        long transactionId = beginTxnTargeting(physicalPartitionId);

        Assertions.assertEquals(Map.of(physicalPartitionId, Lists.newArrayList(transactionId)),
                masterTransMgr.getConflictingTxnIdsByPartition(GlobalStateMgrTestUtil.testDbId1,
                        GlobalStateMgrTestUtil.testTableId1, Sets.newHashSet(physicalPartitionId, otherPhysicalPartitionId)));
        Assertions.assertTrue(masterTransMgr.getConflictingTxnIdsByPartition(GlobalStateMgrTestUtil.testDbId1,
                GlobalStateMgrTestUtil.testTableId1, Sets.newHashSet()).isEmpty());
        // a database without any transaction
        Assertions.assertTrue(masterTransMgr.getConflictingTxnIdsByPartition(GlobalStateMgrTestUtil.testDbId1 + 1,
                GlobalStateMgrTestUtil.testTableId1, Sets.newHashSet(physicalPartitionId)).isEmpty());
    }

    // The visibility gate of a partition replacement checks all the temp partitions of a job in one lookup. Only a
    // committed, not yet visible transaction counts there, and only for the physical partitions it committed into.
    @Test
    public void testGetPhysicalPartitionsWithCommittedTxns() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long dbId = GlobalStateMgrTestUtil.testDbId1;
        long tableId = GlobalStateMgrTestUtil.testTableId1;
        long physicalPartitionId = GlobalStateMgrTestUtil.testPartitionId1 + 100;
        Set<Long> physicalPartitionIds = Sets.newHashSet(physicalPartitionId, physicalPartitionId + 1);

        // a transaction still in flight does not count, even with the partition registered as a write target
        beginTxnTargeting(physicalPartitionId);
        Assertions.assertTrue(
                masterTransMgr.getPhysicalPartitionsWithCommittedTxns(dbId, tableId, physicalPartitionIds).isEmpty());

        long transactionId = masterTransMgr.beginTransaction(dbId, Lists.newArrayList(tableId),
                GlobalStateMgrTestUtil.testTxnLable2, transactionSource, LoadJobSourceType.FRONTEND,
                Config.stream_load_default_timeout_second);
        List<TabletCommitInfo> transTablets = Lists.newArrayList(
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId1),
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId2),
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId3));
        masterTransMgr.commitTransaction(dbId, transactionId, transTablets, Lists.newArrayList(), null);
        Assertions.assertEquals(TransactionStatus.COMMITTED,
                masterTransMgr.getTransactionState(dbId, transactionId).getTransactionStatus());

        Assertions.assertEquals(Sets.newHashSet(physicalPartitionId),
                masterTransMgr.getPhysicalPartitionsWithCommittedTxns(dbId, tableId, physicalPartitionIds));
        // the same answer as the lookup of one partition at a time
        Assertions.assertTrue(masterTransMgr.existCommittedTxns(dbId, tableId, physicalPartitionId));
        // a logical partition id, another table, no partition at all, a database without any transaction
        Assertions.assertTrue(masterTransMgr.getPhysicalPartitionsWithCommittedTxns(dbId, tableId,
                Sets.newHashSet(GlobalStateMgrTestUtil.testPartitionId1)).isEmpty());
        Assertions.assertTrue(
                masterTransMgr.getPhysicalPartitionsWithCommittedTxns(dbId, tableId + 1, physicalPartitionIds).isEmpty());
        Assertions.assertTrue(
                masterTransMgr.getPhysicalPartitionsWithCommittedTxns(dbId, tableId, Sets.newHashSet()).isEmpty());
        Assertions.assertTrue(
                masterTransMgr.getPhysicalPartitionsWithCommittedTxns(dbId + 1, tableId, physicalPartitionIds).isEmpty());
    }

    // A statement of an explicit transaction registers its write targets while its plan is built, but the
    // transaction joins the database transaction manager only right before the statement starts writing
    // (TransactionStmtExecutor#loadData). A replacement that runs in between must see it all the same.
    @Test
    public void testGetConflictingTxnIdsCoversExplicitTxnBetweenPlanAndWrite() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long dbId = GlobalStateMgrTestUtil.testDbId1;
        long tableId = GlobalStateMgrTestUtil.testTableId1;
        long physicalPartitionId = GlobalStateMgrTestUtil.testPartitionId1 + 100;
        Set<Long> replacedPartitionIds = Sets.newHashSet(physicalPartitionId, physicalPartitionId + 1);

        TransactionState explicitTxn = beginExplicitTxnPlannedOn(physicalPartitionId, System.currentTimeMillis());
        long transactionId = explicitTxn.getTransactionId();
        Assertions.assertNull(masterTransMgr.getTransactionState(dbId, transactionId));

        Assertions.assertEquals(Map.of(physicalPartitionId, Lists.newArrayList(transactionId)),
                masterTransMgr.getConflictingTxnIdsByPartition(dbId, tableId, replacedPartitionIds));
        Assertions.assertEquals(Lists.newArrayList(transactionId),
                masterTransMgr.getConflictingTxnIds(dbId, tableId, replacedPartitionIds));
        // the reservation covers that table of that database only
        Assertions.assertTrue(
                masterTransMgr.getConflictingTxnIdsByPartition(dbId, tableId + 1, replacedPartitionIds).isEmpty());
        Assertions.assertTrue(
                masterTransMgr.getConflictingTxnIdsByPartition(dbId + 1, tableId, replacedPartitionIds).isEmpty());

        // the statement starts writing: once the transaction joined the manager it is reported once, not twice
        masterTransMgr.registerExplicitTransactionState(transactionId, dbId);
        masterTransMgr.activateExplicitTransactionTable(transactionId, dbId, tableId);
        Assertions.assertSame(explicitTxn, masterTransMgr.getTransactionState(dbId, transactionId));
        Assertions.assertEquals(Map.of(physicalPartitionId, Lists.newArrayList(transactionId)),
                masterTransMgr.getConflictingTxnIdsByPartition(dbId, tableId, replacedPartitionIds));

        // a transaction that ended no longer blocks, even while its explicit state, which the abort does not
        // touch, is still around
        masterTransMgr.abortTransaction(dbId, transactionId, "test");
        Assertions.assertTrue(explicitTxn.isRunning());
        Assertions.assertTrue(
                masterTransMgr.getConflictingTxnIdsByPartition(dbId, tableId, replacedPartitionIds).isEmpty());
        masterTransMgr.clearExplicitTxnState(transactionId);
    }

    @Test
    public void testCommittedExplicitTxnIgnoresStalePlannedPartitions() throws Exception {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long dbId = GlobalStateMgrTestUtil.testDbId1;
        long tableId = GlobalStateMgrTestUtil.testTableId1;
        long writtenPartitionId = GlobalStateMgrTestUtil.testPartitionId1 + 100;
        long unwrittenPartitionId = writtenPartitionId + 1;
        TransactionState plannedTxn = beginExplicitTxnPlannedOn(writtenPartitionId, System.currentTimeMillis());
        long transactionId = plannedTxn.getTransactionId();
        plannedTxn.addPartitionLoadedIndexes(tableId, unwrittenPartitionId,
                Lists.newArrayList(GlobalStateMgrTestUtil.testIndexId1));
        masterTransMgr.registerExplicitTransactionState(transactionId, dbId);
        masterTransMgr.activateExplicitTransactionTable(transactionId, dbId, tableId);
        List<TabletCommitInfo> transTablets = Lists.newArrayList(
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId1),
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId2),
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId3));
        try {
            masterTransMgr.commitTransaction(dbId, transactionId, transTablets, Lists.newArrayList(), null);
            // Commit is copy-on-write: the explicit layout reservation still holds the PREPARE object.
            Assertions.assertEquals(TransactionStatus.PREPARE, plannedTxn.getTransactionStatus());
            Assertions.assertEquals(TransactionStatus.COMMITTED,
                    masterTransMgr.getTransactionState(dbId, transactionId).getTransactionStatus());
            Assertions.assertEquals(Map.of(writtenPartitionId, Lists.newArrayList(transactionId)),
                    masterTransMgr.getConflictingTxnIdsByPartition(dbId, tableId,
                            Sets.newHashSet(writtenPartitionId, unwrittenPartitionId)));
            Assertions.assertTrue(masterTransMgr.getConflictingTxnIds(dbId, tableId,
                    Sets.newHashSet(unwrittenPartitionId)).isEmpty());
        } finally {
            masterTransMgr.clearExplicitTxnState(transactionId);
        }
    }

    // Before an explicit transaction joins the database transaction manager only its session ends it, by clearing it.
    // Its deadline does not: a statement planned before it can still join and write after it, so the transaction
    // keeps blocking a replacement until the session clears it.
    @Test
    public void testGetConflictingTxnIdsKeepsExplicitTxnThatNeverWroteUntilCleared() {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long physicalPartitionId = GlobalStateMgrTestUtil.testPartitionId1 + 100;
        Set<Long> replacedPartitionIds = Sets.newHashSet(physicalPartitionId);

        TransactionState explicitTxn = beginExplicitTxnPlannedOn(physicalPartitionId,
                System.currentTimeMillis() - Config.stream_load_default_timeout_second * 1000L - 1000L);
        Assertions.assertTrue(explicitTxn.isTimeout(System.currentTimeMillis()));

        Assertions.assertEquals(Map.of(physicalPartitionId, Lists.newArrayList(explicitTxn.getTransactionId())),
                masterTransMgr.getConflictingTxnIdsByPartition(GlobalStateMgrTestUtil.testDbId1,
                        GlobalStateMgrTestUtil.testTableId1, replacedPartitionIds));

        masterTransMgr.clearExplicitTxnState(explicitTxn.getTransactionId());
        Assertions.assertTrue(masterTransMgr.getConflictingTxnIdsByPartition(GlobalStateMgrTestUtil.testDbId1,
                GlobalStateMgrTestUtil.testTableId1, replacedPartitionIds).isEmpty());
    }

    /**
     * Begin an explicit transaction the way TransactionStmtExecutor#beginStmt does, with no db id and no table list
     * yet, and let the tablet sink of one of its statements plan the given physical partition as a write target.
     * The transaction has not joined the database transaction manager: that happens only right before the statement
     * starts writing.
     */
    private TransactionState beginExplicitTxnPlannedOn(long physicalPartitionId, long prepareTime) {
        long transactionId = masterTransMgr.getTransactionIDGenerator().getNextTransactionId();
        TransactionState explicitTxn = new TransactionState(transactionId, GlobalStateMgrTestUtil.testTxnLable1, null,
                LoadJobSourceType.INSERT_STREAMING, transactionSource, Config.stream_load_default_timeout_second * 1000L);
        explicitTxn.setPrepareTime(prepareTime);
        ExplicitTxnState explicitTxnState = new ExplicitTxnState();
        explicitTxnState.setTransactionState(explicitTxn);
        masterTransMgr.addTransactionState(transactionId, explicitTxnState);

        Assertions.assertSame(explicitTxn, masterTransMgr.reserveExplicitTransactionLayout(transactionId,
                GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1));
        explicitTxn.addPartitionLoadedIndexes(GlobalStateMgrTestUtil.testTableId1, physicalPartitionId,
                Lists.newArrayList(GlobalStateMgrTestUtil.testIndexId1));
        return explicitTxn;
    }

    /**
     * Begin a transaction and register the given physical partition as a write target, which is what the
     * tablet sink does when a load plan is built, before any row reaches a backend.
     */
    private long beginTxnTargeting(long physicalPartitionId) throws Exception {
        long transactionId = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), GlobalStateMgrTestUtil.testTxnLable1,
                transactionSource, LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, transactionId)
                .addPartitionLoadedIndexes(GlobalStateMgrTestUtil.testTableId1, physicalPartitionId,
                        Lists.newArrayList(GlobalStateMgrTestUtil.testIndexId1));
        return transactionId;
    }

    // A column-subset INSERT planned as a plain insert on never-committed partitions filled its
    // missing columns with defaults; once another transaction has committed to a partition, letting
    // it commit would overwrite that transaction's columns, so the commit must reject it.
    @Test
    public void testPlainInsertOnEmptyPartitionsRejectedOnceAnotherTxnCommitted() throws StarRocksException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        Partition testPartition = masterGlobalStateMgr.getLocalMetastore()
                .getTable(GlobalStateMgrTestUtil.testDbId1, GlobalStateMgrTestUtil.testTableId1)
                .getPartition(GlobalStateMgrTestUtil.testPartition1);
        PhysicalPartition physicalPartition = testPartition.getDefaultPhysicalPartition();
        // Rewind the fixture partition to a never-committed state (updateVisibleVersion leaves
        // nextVersion alone, so set it explicitly: that is the value the check reads).
        physicalPartition.updateVisibleVersion(PhysicalPartition.PARTITION_INIT_VERSION);
        physicalPartition.setNextVersion(PhysicalPartition.PARTITION_INIT_VERSION + 1);
        assertEquals(PhysicalPartition.PARTITION_INIT_VERSION + 1, physicalPartition.getNextVersion());

        List<TabletCommitInfo> transTablets = Lists.newArrayList(
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId1),
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId2),
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId3));

        // The first plain insert finds the partition untouched: it commits and takes the initial version.
        long txn1 = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), "plain_insert_on_empty_1",
                transactionSource, LoadJobSourceType.INSERT_STREAMING, Config.stream_load_default_timeout_second);
        InsertTxnCommitAttachment plainInsert1 = new InsertTxnCommitAttachment(1);
        plainInsert1.setRequireEmptyPartitions(true);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, txn1, transTablets,
                Lists.newArrayList(), plainInsert1);
        assertEquals(TransactionStatus.COMMITTED, fakeEditLog.getTransaction(txn1).getTransactionStatus());
        assertEquals(PhysicalPartition.PARTITION_INIT_VERSION + 2, physicalPartition.getNextVersion());

        // The second one was planned on the same assumption, which no longer holds.
        long txn2 = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), "plain_insert_on_empty_2",
                transactionSource, LoadJobSourceType.INSERT_STREAMING, Config.stream_load_default_timeout_second);
        InsertTxnCommitAttachment plainInsert2 = new InsertTxnCommitAttachment(1);
        plainInsert2.setRequireEmptyPartitions(true);
        PlainInsertOnEmptyPartitionsConflictException e = Assertions.assertThrows(
                PlainInsertOnEmptyPartitionsConflictException.class,
                () -> masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, txn2, transTablets,
                        Lists.newArrayList(), plainInsert2));
        assertTrue(e.getMessage().contains("retry the statement"), e.getMessage());
        assertEquals(PhysicalPartition.PARTITION_INIT_VERSION + 2, physicalPartition.getNextVersion());

        // An INSERT that made no such assumption (a partial update, or a full-row insert) is unaffected.
        long txn3 = masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), "regular_insert_3",
                transactionSource, LoadJobSourceType.INSERT_STREAMING, Config.stream_load_default_timeout_second);
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, txn3, transTablets,
                Lists.newArrayList(), new InsertTxnCommitAttachment(1));
        assertEquals(TransactionStatus.COMMITTED, fakeEditLog.getTransaction(txn3).getTransactionStatus());
        assertEquals(PhysicalPartition.PARTITION_INIT_VERSION + 3, physicalPartition.getNextVersion());
    }

    // A coordinator BE that restarts within the heartbeat retry window is never found dead. Its restart aborts the
    // PREPARE transactions that its old process began, told by the process uid, and only those.
    @Test
    public void testAbortTxnWhenCoordinateBeRestart() throws StarRocksException {
        FakeGlobalStateMgr.setGlobalStateMgr(masterGlobalStateMgr);
        long backendId = 10001L;
        String host = "192.168.0.1";
        TUniqueId oldProcess = new TUniqueId(1L, 1L);
        TUniqueId newProcess = new TUniqueId(2L, 2L);

        long orphan = beginTxn("orphan", TransactionState.TxnCoordinator.fromBackend(host, backendId, oldProcess));
        long ofNewProcess = beginTxn("new_process",
                TransactionState.TxnCoordinator.fromBackend(host, backendId, newProcess));
        // A backend that sends no process uid, or a transaction replayed from the edit log
        long withoutProcess = beginTxn("without_process", TransactionState.TxnCoordinator.fromBackend(host, backendId));
        long ofOtherBackend = beginTxn("other_backend",
                TransactionState.TxnCoordinator.fromBackend(host, backendId + 1, new TUniqueId(3L, 3L)));
        long feCoordinated = beginTxn("fe_coordinated",
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, host));
        long committed = beginTxn("committed", TransactionState.TxnCoordinator.fromBackend(host, backendId, oldProcess));
        masterTransMgr.commitTransaction(GlobalStateMgrTestUtil.testDbId1, committed, buildTransTablets(),
                Lists.newArrayList(), null);
        long prepared = beginTxn("prepared", TransactionState.TxnCoordinator.fromBackend(host, backendId, oldProcess));
        masterTransMgr.prepareTransaction(GlobalStateMgrTestUtil.testDbId1, prepared, -1, buildTransTablets(),
                Lists.newArrayList(), null);

        masterTransMgr.abortTxnWhenCoordinateBeRestart(backendId, host, oldProcess);

        TransactionState orphanState = masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, orphan);
        assertEquals(TransactionStatus.ABORTED, orphanState.getTransactionStatus());
        assertEquals("coordinate BE restarted", orphanState.getReason());
        for (long txnId : List.of(ofNewProcess, withoutProcess, ofOtherBackend, feCoordinated)) {
            TransactionState state = masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, txnId);
            assertEquals(TransactionStatus.PREPARE, state.getTransactionStatus(), state.getLabel());
        }
        assertEquals(TransactionStatus.COMMITTED,
                masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, committed).getTransactionStatus());
        assertEquals(TransactionStatus.PREPARED,
                masterTransMgr.getTransactionState(GlobalStateMgrTestUtil.testDbId1, prepared).getTransactionStatus());
    }

    private long beginTxn(String label, TransactionState.TxnCoordinator coordinator) throws StarRocksException {
        return masterTransMgr.beginTransaction(GlobalStateMgrTestUtil.testDbId1,
                Lists.newArrayList(GlobalStateMgrTestUtil.testTableId1), label, coordinator,
                LoadJobSourceType.BACKEND_STREAMING, Config.stream_load_default_timeout_second);
    }

    private static List<TabletCommitInfo> buildTransTablets() {
        return Lists.newArrayList(
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId1),
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId2),
                new TabletCommitInfo(GlobalStateMgrTestUtil.testTabletId1, GlobalStateMgrTestUtil.testBackendId3));
    }

    // The cleanup of one database fails. Every other database is still cleaned in the same round and the
    // failure is counted. Each database fails in turn, so that the result does not depend on the order in
    // which the databases are visited.
    @Test
    public void testRemoveExpiredTxnsGoesOnWhenOneDatabaseFails() {
        List<Long> addedDbIds = List.of(987654321L, 987654322L);
        addedDbIds.forEach(masterTransMgr::addDatabaseTransactionMgr);
        try {
            Set<Long> allDbIds = new HashSet<>(masterTransMgr.getAllDatabaseTransactionMgrs().keySet());
            assertTrue(allDbIds.size() >= 2, "databases: " + allDbIds);

            Set<Long> cleanedDbIds = new HashSet<>();
            AtomicLong failingDbId = new AtomicLong();
            new MockUp<DatabaseTransactionMgr>() {
                @Mock
                public void removeExpiredTxns(Invocation invocation, long currentMillis) {
                    DatabaseTransactionMgr dbTransactionMgr = invocation.getInvokedInstance();
                    if (dbTransactionMgr.getDbId() == failingDbId.get()) {
                        throw new IllegalStateException("injected cleanup failure");
                    }
                    cleanedDbIds.add(dbTransactionMgr.getDbId());
                    invocation.proceed(currentMillis);
                }
            };

            for (long dbId : allDbIds) {
                cleanedDbIds.clear();
                failingDbId.set(dbId);
                long failedBefore = MetricRepo.COUNTER_TXN_CLEANUP_FAILED.getValue();

                masterTransMgr.removeExpiredTxns();

                Set<Long> expectedDbIds = new HashSet<>(allDbIds);
                expectedDbIds.remove(dbId);
                assertEquals(expectedDbIds, cleanedDbIds);
                assertEquals(failedBefore + 1, MetricRepo.COUNTER_TXN_CLEANUP_FAILED.getValue().longValue());
            }
        } finally {
            addedDbIds.forEach(masterTransMgr::removeDatabaseTransactionMgr);
        }
    }
}
