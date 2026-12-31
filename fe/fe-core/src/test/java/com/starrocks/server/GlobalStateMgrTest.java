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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/catalog/CatalogTest.java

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

package com.starrocks.server;

import com.sleepycat.je.EnvironmentFailureException;
import com.sleepycat.je.rep.MasterStateException;
import com.sleepycat.je.rep.MemberNotFoundException;
import com.sleepycat.je.rep.ReplicaStateException;
import com.sleepycat.je.rep.UnknownMasterException;
import com.sleepycat.je.rep.util.ReplicationGroupAdmin;
<<<<<<< HEAD
import com.starrocks.analysis.TableName;
=======
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.ResourceGroupMgr;
>>>>>>> b1380a1 ([BugFix] Regenerate backend tablet metrics after FE leader transfer (#87415))
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
<<<<<<< HEAD
=======
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.common.util.FrontendDaemon;
import com.starrocks.encryption.KeyMgr;
>>>>>>> b1380a1 ([BugFix] Regenerate backend tablet metrics after FE leader transfer (#87415))
import com.starrocks.ha.BDBHA;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.ha.HAProtocol;
import com.starrocks.journal.Journal;
import com.starrocks.journal.JournalException;
import com.starrocks.journal.JournalInconsistentException;
import com.starrocks.journal.bdbje.BDBEnvironment;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.load.InsertOverwriteJobMgr;
import com.starrocks.metric.Metric;
import com.starrocks.metric.MetricLabel;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.DropBackendInfo;
import com.starrocks.persist.DropComputeNodeLog;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.OperationType;
<<<<<<< HEAD
import com.starrocks.qe.ConnectContext;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.sql.ast.ModifyFrontendAddressClause;
import com.starrocks.sql.ast.UserIdentity;
=======
import com.starrocks.qe.GlobalVariable;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.sql.ast.ModifyFrontendAddressClause;
import com.starrocks.sql.optimizer.CachingMvPlanContextBuilder;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
>>>>>>> b1380a1 ([BugFix] Regenerate backend tablet metrics after FE leader transfer (#87415))
import com.starrocks.system.Frontend;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.FrontendService;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TRefreshTableRequest;
import com.starrocks.thrift.TRefreshTableResponse;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.File;
import java.lang.reflect.Field;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
<<<<<<< HEAD
=======
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Collectors;
>>>>>>> b1380a1 ([BugFix] Regenerate backend tablet metrics after FE leader transfer (#87415))

import static org.junit.jupiter.api.Assertions.assertThrows;

public class GlobalStateMgrTest {
    private String testMetaDir;
    private String testPluginDir;

    @BeforeEach
    public void setUp() {
        testMetaDir = UUID.randomUUID().toString();
        testPluginDir = UUID.randomUUID().toString();
        Config.meta_dir = testMetaDir;
        Config.plugin_dir = testPluginDir;
    }

    @AfterEach
    public void tearDown() throws Exception {
        FileUtils.deleteQuietly(new File(testMetaDir));
        FileUtils.deleteQuietly(new File(testPluginDir));
    }

    @Test
    public void testSaveLoadHeader() throws Exception {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();

        ImageWriter imageWriter = new ImageWriter("", 0);
        // test json-format header
        UtFrameUtils.PseudoImage image2 = new UtFrameUtils.PseudoImage();
        imageWriter.setOutputStream(image2.getDataOutputStream());
        globalStateMgr.saveHeader(imageWriter.getDataOutputStream());
        globalStateMgr.loadHeader(image2.getDataInputStream());
    }

    private GlobalStateMgr mockGlobalStateMgr() throws Exception {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();

        NodeMgr nodeMgr = new NodeMgr();

        Field field1 = nodeMgr.getClass().getDeclaredField("frontends");
        field1.setAccessible(true);
        ConcurrentHashMap<String, Frontend> frontends = new ConcurrentHashMap<>();
        Frontend fe1 = new Frontend(FrontendNodeType.LEADER, "testName", "127.0.0.1", 1000);
        frontends.put("testName", fe1);
        field1.set(nodeMgr, frontends);

        Pair<String, Integer> selfNode = new Pair<>("test-address", 1000);
        Field field2 = nodeMgr.getClass().getDeclaredField("selfNode");
        field2.setAccessible(true);
        field2.set(nodeMgr, selfNode);

        Field field3 = nodeMgr.getClass().getDeclaredField("role");
        field3.setAccessible(true);
        field3.set(nodeMgr, FrontendNodeType.LEADER);

        Field field4 = globalStateMgr.getClass().getDeclaredField("nodeMgr");
        field4.setAccessible(true);
        field4.set(globalStateMgr, nodeMgr);

        return globalStateMgr;
    }

    @Test
    public void testReplayUpdateFrontend() throws Exception {
        GlobalStateMgr globalStateMgr = mockGlobalStateMgr();
        List<Frontend> frontends = globalStateMgr.getNodeMgr().getFrontends(null);
        Frontend fe = frontends.get(0);
        fe.updateHostAndEditLogPort("testHost", 1000);
        globalStateMgr.getNodeMgr().replayUpdateFrontend(fe);
        List<Frontend> updatedFrontends = globalStateMgr.getNodeMgr().getFrontends(null);
        Frontend updatedfFe = updatedFrontends.get(0);
        Assertions.assertEquals("testHost", updatedfFe.getHost());
        Assertions.assertTrue(updatedfFe.getEditLogPort() == 1000);
    }

    @Mocked
    BDBEnvironment env;

    @Mocked
    ReplicationGroupAdmin replicationGroupAdmin;

    @Mocked
    EditLog editLog;

    @Test
    public void testUpdateFrontend() throws Exception {

        new Expectations() {
            {
                env.getReplicationGroupAdmin();
                result = replicationGroupAdmin;
            }
        };

        new MockUp<ReplicationGroupAdmin>() {
            @Mock
            public void updateAddress(String nodeName, String newHostName, int newPort)
                    throws EnvironmentFailureException,
                    MasterStateException,
                    MemberNotFoundException,
                    ReplicaStateException,
                    UnknownMasterException {
            }
        };

        new MockUp<EditLog>() {
            @Mock
            public void logUpdateFrontend(Frontend fe) {
            }
        };

        GlobalStateMgr globalStateMgr = mockGlobalStateMgr();
        BDBHA ha = new BDBHA(env, "testNode");
        globalStateMgr.setHaProtocol(ha);
        globalStateMgr.setEditLog(editLog);
        List<Frontend> frontends = globalStateMgr.getNodeMgr().getFrontends(null);
        Frontend fe = frontends.get(0);
        ModifyFrontendAddressClause clause = new ModifyFrontendAddressClause(fe.getHost(), "sandbox-fqdn");
        globalStateMgr.getNodeMgr().modifyFrontendHost(clause);
    }

    @Test
    public void testUpdateFeNotFoundException() {
        assertThrows(DdlException.class, () -> {
            GlobalStateMgr globalStateMgr = mockGlobalStateMgr();
            ModifyFrontendAddressClause clause = new ModifyFrontendAddressClause("test", "sandbox-fqdn");
            // this case will occur [frontend does not exist] exception
            globalStateMgr.getNodeMgr().modifyFrontendHost(clause);
        });
    }

    @Test
    public void testUpdateModifyCurrentMasterException() {
        assertThrows(DdlException.class, () -> {
            GlobalStateMgr globalStateMgr = mockGlobalStateMgr();
            ModifyFrontendAddressClause clause = new ModifyFrontendAddressClause("test-address", "sandbox-fqdn");
            // this case will occur [can not modify current master node] exception
            globalStateMgr.getNodeMgr().modifyFrontendHost(clause);
        });
    }

    @Test
    public void testAddRepeatedFe() {
        assertThrows(DdlException.class, () -> {
            GlobalStateMgr globalStateMgr = mockGlobalStateMgr();
            globalStateMgr.getNodeMgr().addFrontend(FrontendNodeType.FOLLOWER, "127.0.0.1", 1000);
        });
    }

    @Test
    public void testCanSkipBadReplayedJournal() {
        boolean originVal = Config.metadata_journal_ignore_replay_failure;
        Config.metadata_journal_ignore_replay_failure = false;

        // when recover_on_load_journal_failed is false, the failure of every operation type can not be skipped.
        Assertions.assertFalse(GlobalStateMgr.getServingState().canSkipBadReplayedJournal(
                new JournalException(OperationType.OP_ADD_ANALYZE_STATUS, "failed")));
        Assertions.assertFalse(GlobalStateMgr.getServingState().canSkipBadReplayedJournal(
                new JournalException(OperationType.OP_CREATE_DB_V2, "failed")));
        Assertions.assertFalse(GlobalStateMgr.getServingState().canSkipBadReplayedJournal(
                new JournalInconsistentException(OperationType.OP_ADD_ANALYZE_STATUS, "failed")));
        Assertions.assertFalse(GlobalStateMgr.getServingState().canSkipBadReplayedJournal(
                new JournalInconsistentException(OperationType.OP_CREATE_DB_V2, "failed")));

        Config.metadata_journal_ignore_replay_failure = true;
        // when recover_on_load_journal_failed is false, the failure of recoverable operation type can be skipped.
        Assertions.assertTrue(GlobalStateMgr.getServingState().canSkipBadReplayedJournal(
                new JournalException(OperationType.OP_ADD_ANALYZE_STATUS, "failed")));
        Assertions.assertFalse(GlobalStateMgr.getServingState().canSkipBadReplayedJournal(
                new JournalException(OperationType.OP_CREATE_DB_V2, "failed")));
        Assertions.assertTrue(GlobalStateMgr.getServingState().canSkipBadReplayedJournal(
                new JournalInconsistentException(OperationType.OP_ADD_ANALYZE_STATUS, "failed")));
        Assertions.assertFalse(GlobalStateMgr.getServingState().canSkipBadReplayedJournal(
                new JournalInconsistentException(OperationType.OP_CREATE_DB_V2, "failed")));

        Config.metadata_journal_ignore_replay_failure = originVal;

        // when metadata_enable_recovery_mode is true, all types of failure can be skipped.
        originVal = Config.metadata_enable_recovery_mode;
        Config.metadata_enable_recovery_mode = true;
        Assertions.assertTrue(GlobalStateMgr.getServingState().canSkipBadReplayedJournal(
                new JournalException(OperationType.OP_ADD_ANALYZE_STATUS, "failed")));
        Assertions.assertTrue(GlobalStateMgr.getServingState().canSkipBadReplayedJournal(
                new JournalException(OperationType.OP_CREATE_DB_V2, "failed")));
        Assertions.assertTrue(GlobalStateMgr.getServingState().canSkipBadReplayedJournal(
                new JournalInconsistentException(OperationType.OP_ADD_ANALYZE_STATUS, "failed")));
        Assertions.assertTrue(GlobalStateMgr.getServingState().canSkipBadReplayedJournal(
                new JournalInconsistentException(OperationType.OP_CREATE_DB_V2, "failed")));
        Config.metadata_enable_recovery_mode = originVal;
    }

<<<<<<< HEAD
=======
    @Test
    public void testLeaderLeaseActivation() {
        GlobalStateMgr globalStateMgr = new GlobalStateMgr(new NodeMgr());
        globalStateMgr.beginLeaderActivation();
        Assertions.assertEquals(GlobalStateMgr.LeaderRoleState.ACTIVATING, globalStateMgr.getLeaderRoleState());
        Assertions.assertFalse(globalStateMgr.isLeaderWorkAdmissionOpen());
        Assertions.assertEquals(LeaderLease.INVALID, globalStateMgr.captureLeaderLease());

        globalStateMgr.setFrontendNodeType(FrontendNodeType.LEADER);
        globalStateMgr.publishLeaderLease(101L);

        LeaderLease lease = globalStateMgr.captureLeaderLeaseOrThrow();
        Assertions.assertEquals(101L, lease.getHaEpoch());
        Assertions.assertEquals(1L, lease.getGeneration());
        Assertions.assertTrue(globalStateMgr.isLeaderLeaseValid(lease));
        Assertions.assertTrue(globalStateMgr.isLeaderWorkAdmissionOpen());
        Assertions.assertEquals(GlobalStateMgr.LeaderRoleState.ACTIVE, globalStateMgr.getLeaderRoleState());
        Assertions.assertNull(globalStateMgr.getPendingDemotionTargetType());
    }

    @Test
    public void testLeaderLeaseActivationAllowsEpochZero() {
        GlobalStateMgr globalStateMgr = new GlobalStateMgr(new NodeMgr());
        globalStateMgr.beginLeaderActivation();
        globalStateMgr.setFrontendNodeType(FrontendNodeType.LEADER);
        globalStateMgr.publishLeaderLease(0L);

        LeaderLease lease = globalStateMgr.captureLeaderLeaseOrThrow();
        Assertions.assertEquals(0L, lease.getHaEpoch());
        Assertions.assertTrue(lease.isValid());
        Assertions.assertTrue(globalStateMgr.isLeaderLeaseValid(lease));
    }

    @Test
    public void testLeaderLeaseInvalidatedByDemotionSkeleton() {
        GlobalStateMgr globalStateMgr = new GlobalStateMgr(new NodeMgr());
        globalStateMgr.beginLeaderActivation();
        globalStateMgr.setFrontendNodeType(FrontendNodeType.LEADER);
        globalStateMgr.publishLeaderLease(102L);
        LeaderLease lease = globalStateMgr.captureLeaderLeaseOrThrow();

        globalStateMgr.beginLeaderDemotion(FrontendNodeType.FOLLOWER);

        Assertions.assertFalse(globalStateMgr.isLeaderWorkAdmissionOpen());
        Assertions.assertTrue(globalStateMgr.isLeaderDemoting());
        Assertions.assertFalse(globalStateMgr.isLeaderLeaseValid(lease));
        Assertions.assertEquals(LeaderLease.INVALID, globalStateMgr.captureLeaderLease());
        Assertions.assertEquals(GlobalStateMgr.LeaderRoleState.DEMOTING, globalStateMgr.getLeaderRoleState());
        Assertions.assertEquals(FrontendNodeType.FOLLOWER, globalStateMgr.getPendingDemotionTargetType());
        Assertions.assertThrows(IllegalStateException.class, globalStateMgr::captureLeaderLeaseOrThrow);
    }

    @Test
    public void testLeaderGenerationBumpsAcrossDemotionAndReelection() {
        GlobalStateMgr globalStateMgr = new GlobalStateMgr(new NodeMgr());
        globalStateMgr.beginLeaderActivation();
        globalStateMgr.setFrontendNodeType(FrontendNodeType.LEADER);
        globalStateMgr.publishLeaderLease(103L);
        LeaderLease firstLease = globalStateMgr.captureLeaderLeaseOrThrow();

        globalStateMgr.beginLeaderDemotion(FrontendNodeType.FOLLOWER);
        globalStateMgr.setFrontendNodeType(FrontendNodeType.FOLLOWER);

        globalStateMgr.beginLeaderActivation();
        globalStateMgr.setFrontendNodeType(FrontendNodeType.LEADER);
        globalStateMgr.publishLeaderLease(104L);
        LeaderLease secondLease = globalStateMgr.captureLeaderLeaseOrThrow();

        Assertions.assertTrue(secondLease.getGeneration() > firstLease.getGeneration());
        Assertions.assertEquals(104L, secondLease.getHaEpoch());
        Assertions.assertFalse(globalStateMgr.isLeaderLeaseValid(firstLease));
    }

    @Test
    public void testSealJournalWriterAdvancesReplayIdToWatermark() {
        GlobalStateMgr globalStateMgr = createActiveLeaderForDemotionTest();
        globalStateMgr.setReplayedJournalIdForTest(10L);
        globalStateMgr.setJournalWriterForTest(new StubJournalWriter(12L));
        globalStateMgr.beginLeaderDemotion(FrontendNodeType.FOLLOWER);

        globalStateMgr.sealJournalWriter();

        Assertions.assertEquals(12L, globalStateMgr.getReplayedJournalId());
    }

    @Test
    public void testSealJournalWriterDoesNotRegressReplayId() {
        GlobalStateMgr globalStateMgr = createActiveLeaderForDemotionTest();
        globalStateMgr.setReplayedJournalIdForTest(10L);
        globalStateMgr.setJournalWriterForTest(new StubJournalWriter(8L));
        globalStateMgr.beginLeaderDemotion(FrontendNodeType.FOLLOWER);

        globalStateMgr.sealJournalWriter();

        Assertions.assertEquals(10L, globalStateMgr.getReplayedJournalId());
    }

    @Test
    public void testSealJournalWriterFailsFastOnCloseFailureWithoutAdvancingReplayId() {
        GlobalStateMgr globalStateMgr = createActiveLeaderForDemotionTest();
        globalStateMgr.setReplayedJournalIdForTest(10L);
        globalStateMgr.setJournalWriterForTest(new StubJournalWriter(12L, true));
        globalStateMgr.beginLeaderDemotion(FrontendNodeType.FOLLOWER);

        Assertions.assertThrows(IllegalStateException.class, globalStateMgr::sealJournalWriter);
        Assertions.assertEquals(10L, globalStateMgr.getReplayedJournalId());
    }

    @Test
    public void testSealJournalWriterDrainsInFlightBeforeAdvancingReplayId() throws Exception {
        GlobalStateMgr globalStateMgr = createActiveLeaderForDemotionTest();
        globalStateMgr.setReplayedJournalIdForTest(10L);
        StubJournalWriter writer = new StubJournalWriter(12L);
        globalStateMgr.setJournalWriterForTest(writer);

        BlockingQueue<JournalTask> queue = new ArrayBlockingQueue<>(8);
        EditLog editLog = new EditLog(queue, true);
        globalStateMgr.setEditLog(editLog);

        // an admitted but not-yet-committed leader write keeps the WAL fence in-flight
        Thread writerThread = new Thread(() -> editLog.logJsonObject((short) 1, "payload"));
        writerThread.setDaemon(true);
        writerThread.start();
        JournalTask inFlight = queue.poll(5, TimeUnit.SECONDS);
        Assertions.assertNotNull(inFlight);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> sealFuture = executor.submit(globalStateMgr::sealJournalWriter);
            Assertions.assertTrue(writer.awaitSealCalled());
            Thread.sleep(150L);

            Assertions.assertFalse(sealFuture.isDone(), "seal must block on the WAL drain");
            Assertions.assertEquals(10L, globalStateMgr.getReplayedJournalId());

            inFlight.markSucceed();
            sealFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(12L, globalStateMgr.getReplayedJournalId());
            writerThread.join(5000);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testExecuteLeaderDemotionStagesEndToEndEffects() {
        GlobalStateMgr globalStateMgr = new GlobalStateMgr(new NodeMgr());
        EditLog editLog = new EditLog(new ArrayBlockingQueue<>(4), false);
        globalStateMgr.setEditLog(editLog);
        globalStateMgr.beginLeaderActivation();
        globalStateMgr.setFrontendNodeType(FrontendNodeType.LEADER);
        globalStateMgr.publishLeaderLease(107L); // opens the WAL gate
        globalStateMgr.setReplayedJournalIdForTest(10L);
        globalStateMgr.setJournalWriterForTest(new StubJournalWriter(12L));

        globalStateMgr.executeLeaderDemotionStages(FrontendNodeType.FOLLOWER);

        // Combined effect of the six stages, in their load-bearing order: admission + lease dropped
        // and the WAL gate closed (stage 1), watermark advanced onto replayedJournalId (stage 3),
        // feType flipped (stage 5), role INACTIVE with no pending target (stage 6).
        Assertions.assertFalse(globalStateMgr.isLeaderWorkAdmissionOpen());
        Assertions.assertEquals(FrontendNodeType.FOLLOWER, globalStateMgr.getFeType());
        Assertions.assertEquals(GlobalStateMgr.LeaderRoleState.INACTIVE, globalStateMgr.getLeaderRoleState());
        Assertions.assertEquals(12L, globalStateMgr.getReplayedJournalId());
        Assertions.assertNull(globalStateMgr.getPendingDemotionTargetType());
        Assertions.assertThrows(EditLogException.class, () -> editLog.logJsonObject((short) 1, "x"),
                "the WAL gate must be closed after demotion");
    }

    private static GlobalStateMgr createActiveLeaderForDemotionTest() {
        GlobalStateMgr globalStateMgr = new GlobalStateMgr(new NodeMgr());
        globalStateMgr.beginLeaderActivation();
        globalStateMgr.setFrontendNodeType(FrontendNodeType.LEADER);
        globalStateMgr.publishLeaderLease(106L);
        return globalStateMgr;
    }

    private static class StubJournalWriter extends JournalWriter {
        private final long watermark;
        private final boolean failOnClose;
        private final CountDownLatch sealCalled = new CountDownLatch(1);

        private StubJournalWriter(long watermark) {
            this(watermark, false);
        }

        private StubJournalWriter(long watermark, boolean failOnClose) {
            super(null, new ArrayBlockingQueue<>(1));
            this.watermark = watermark;
            this.failOnClose = failOnClose;
        }

        @Override
        public void beginSeal() {
            sealCalled.countDown();
        }

        @Override
        public long close(long timeoutMs) {
            if (failOnClose) {
                throw new IllegalStateException("stub journal writer close failure");
            }
            return watermark;
        }

        private boolean awaitSealCalled() throws InterruptedException {
            return sealCalled.await(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testLeaderBootstrapActionsRunOnlyOncePerProcess() throws Exception {
        boolean oldResetElectionGroup = Config.bdbje_reset_election_group;
        try {
            Config.bdbje_reset_election_group = false;
            BootstrapNodeMgr firstStartupNodeMgr = new BootstrapNodeMgr(true);
            BootstrapGlobalStateMgr firstStartupMgr = new BootstrapGlobalStateMgr(firstStartupNodeMgr);

            firstStartupMgr.runLeaderBootstrapActions();
            firstStartupMgr.runLeaderBootstrapActions();

            Assertions.assertEquals(1, firstStartupNodeMgr.resetFrontendsCount);
            Assertions.assertEquals(1, firstStartupMgr.initCaseInsensitiveCount);

            Config.bdbje_reset_election_group = true;
            BootstrapNodeMgr resetElectionNodeMgr = new BootstrapNodeMgr(false);
            BootstrapGlobalStateMgr resetElectionMgr = new BootstrapGlobalStateMgr(resetElectionNodeMgr);

            resetElectionMgr.runLeaderBootstrapActions();
            resetElectionMgr.runLeaderBootstrapActions();

            Assertions.assertEquals(1, resetElectionNodeMgr.resetFrontendsCount);
            Assertions.assertEquals(0, resetElectionMgr.initCaseInsensitiveCount);

            Config.bdbje_reset_election_group = false;
            BootstrapNodeMgr normalNodeMgr = new BootstrapNodeMgr(false);
            BootstrapGlobalStateMgr normalMgr = new BootstrapGlobalStateMgr(normalNodeMgr);

            normalMgr.runLeaderBootstrapActions();

            Assertions.assertEquals(0, normalNodeMgr.resetFrontendsCount);
            Assertions.assertEquals(0, normalMgr.initCaseInsensitiveCount);
        } finally {
            Config.bdbje_reset_election_group = oldResetElectionGroup;
        }
    }

    @Test
    public void testTransferToLeaderRegeneratesBackendsTabletMetricsWhenAlreadyInitialized() throws Exception {
        GlobalStateMgr realState = GlobalStateMgr.getCurrentState();
        RunMode realRunMode = RunMode.getCurrentRunMode();
        boolean oldEnableMetricCalculator = Config.enable_metric_calculator;
        boolean oldResetElectionGroup = Config.bdbje_reset_election_group;
        boolean oldCaseInsensitive = Config.enable_table_name_case_insensitive;
        String oldInitialRootPasswordMode = Config.initial_root_password_mode;
        AtomicReference<GlobalStateMgr> currentStateRef = new AtomicReference<>(realState);
        AtomicReference<RunMode> runModeRef = new AtomicReference<>(RunMode.SHARED_NOTHING);
        GlobalStateMgr globalStateMgr = null;
        try {
            globalStateMgr = createFollowerGlobalStateMgrForLeaderTransfer();
            currentStateRef.set(globalStateMgr);
            SystemInfoService clusterInfo = globalStateMgr.getNodeMgr().getClusterInfo();
            Backend initialBe = new Backend(10001L, "10.0.0.1", 9050);
            clusterInfo.replayAddBackend(initialBe);

            Config.enable_metric_calculator = false;
            MetricRepo.init();
            Config.bdbje_reset_election_group = false;
            Config.enable_table_name_case_insensitive = GlobalVariable.enableTableNameCaseInsensitive;
            Config.initial_root_password_mode = "empty";

            new MockUp<RunMode>() {
                @Mock
                public RunMode getCurrentRunMode() {
                    return runModeRef.get();
                }
            };
            mockTransferToLeaderDependencies(currentStateRef);

            MetricRepo.generateBackendsTabletMetrics();
            Assertions.assertTrue(MetricRepo.hasInit);
            List<Metric> initialTabletNumMetrics = MetricRepo.getMetricsByName(MetricRepo.TABLET_NUM);
            List<Metric> initialCompactionScoreMetrics =
                    MetricRepo.getMetricsByName(MetricRepo.TABLET_MAX_COMPACTION_SCORE);
            Assertions.assertEquals(1, initialTabletNumMetrics.size());
            Assertions.assertEquals(Set.of("10.0.0.1:9050"), getLabelValues(initialTabletNumMetrics, "backend"));
            Assertions.assertEquals(Set.of("false"),
                    getLabelValues(initialTabletNumMetrics, FeConstants.METRIC_LABEL_IS_LEADER));
            Assertions.assertEquals(1, initialCompactionScoreMetrics.size());
            Assertions.assertEquals(Set.of("10.0.0.1:9050"), getLabelValues(initialCompactionScoreMetrics, "backend"));
            Assertions.assertEquals(Set.of("false"),
                    getLabelValues(initialCompactionScoreMetrics, FeConstants.METRIC_LABEL_IS_LEADER));

            Backend addedBe = new Backend(10002L, "10.0.0.2", 9050);
            addedBe.setTabletMaxCompactionScore(42L);
            clusterInfo.replayAddBackend(addedBe);
            clusterInfo.replayDropBackend(new DropBackendInfo(initialBe.getId()));
            globalStateMgr.getTabletInvertedIndex().addReplica(
                    30001L, new Replica(40001L, addedBe.getId(), 0, Replica.ReplicaState.NORMAL));
            globalStateMgr.getTabletInvertedIndex().addReplica(
                    30002L, new Replica(40002L, addedBe.getId(), 0, Replica.ReplicaState.NORMAL));

            List<Metric> staleTabletNumMetrics = MetricRepo.getMetricsByName(MetricRepo.TABLET_NUM);
            Assertions.assertEquals(1, staleTabletNumMetrics.size());
            Assertions.assertEquals(Set.of("10.0.0.1:9050"), getLabelValues(staleTabletNumMetrics, "backend"));

            invokeTransferToLeader(globalStateMgr);

            Assertions.assertEquals(FrontendNodeType.LEADER, globalStateMgr.getFeType());
            Assertions.assertTrue(globalStateMgr.isReady());
            List<Metric> leaderTabletNumMetrics = MetricRepo.getMetricsByName(MetricRepo.TABLET_NUM);
            List<Metric> leaderCompactionScoreMetrics =
                    MetricRepo.getMetricsByName(MetricRepo.TABLET_MAX_COMPACTION_SCORE);
            Assertions.assertEquals(1, leaderTabletNumMetrics.size());
            Assertions.assertEquals(Set.of("10.0.0.2:9050"), getLabelValues(leaderTabletNumMetrics, "backend"));
            Assertions.assertEquals(Set.of("true"),
                    getLabelValues(leaderTabletNumMetrics, FeConstants.METRIC_LABEL_IS_LEADER));
            Assertions.assertEquals(2L, ((Long) leaderTabletNumMetrics.get(0).getValue()).longValue());
            Assertions.assertEquals(1, leaderCompactionScoreMetrics.size());
            Assertions.assertEquals(Set.of("10.0.0.2:9050"), getLabelValues(leaderCompactionScoreMetrics, "backend"));
            Assertions.assertEquals(Set.of("true"),
                    getLabelValues(leaderCompactionScoreMetrics, FeConstants.METRIC_LABEL_IS_LEADER));
            Assertions.assertEquals(42L, ((Long) leaderCompactionScoreMetrics.get(0).getValue()).longValue());
            Assertions.assertEquals(42L, MetricRepo.GAUGE_MAX_TABLET_COMPACTION_SCORE.getValue().longValue());
        } finally {
            Config.enable_metric_calculator = oldEnableMetricCalculator;
            Config.bdbje_reset_election_group = oldResetElectionGroup;
            Config.enable_table_name_case_insensitive = oldCaseInsensitive;
            Config.initial_root_password_mode = oldInitialRootPasswordMode;
            runModeRef.set(realRunMode);
            currentStateRef.set(realState);
            try {
                MetricRepo.generateBackendsTabletMetrics();
            } finally {
                if (globalStateMgr != null) {
                    shutdownLeaderTransferTestExecutors(globalStateMgr);
                }
            }
        }
    }

    @Test
    public void testTransferToLeaderRegeneratesComputeNodeTabletMetricsInSharedDataMode() throws Exception {
        GlobalStateMgr realState = GlobalStateMgr.getCurrentState();
        RunMode realRunMode = RunMode.getCurrentRunMode();
        boolean oldEnableMetricCalculator = Config.enable_metric_calculator;
        boolean oldResetElectionGroup = Config.bdbje_reset_election_group;
        boolean oldCaseInsensitive = Config.enable_table_name_case_insensitive;
        String oldInitialRootPasswordMode = Config.initial_root_password_mode;

        StarOSAgent starOSAgent = Mockito.mock(StarOSAgent.class);
        Mockito.when(starOSAgent.getWorkerTabletNum("10.0.1.2:9070")).thenReturn(7L);
        AtomicReference<GlobalStateMgr> currentStateRef = new AtomicReference<>(realState);
        AtomicReference<RunMode> runModeRef = new AtomicReference<>(RunMode.SHARED_DATA);
        GlobalStateMgr globalStateMgr = null;
        try {
            globalStateMgr = createFollowerGlobalStateMgrForLeaderTransfer();
            globalStateMgr.setStarOSAgent(starOSAgent);
            currentStateRef.set(globalStateMgr);
            SystemInfoService clusterInfo = globalStateMgr.getNodeMgr().getClusterInfo();
            ComputeNode initialCn = new ComputeNode(20001L, "10.0.1.1", 9050);
            initialCn.setStarletPort(9070);
            clusterInfo.replayAddComputeNode(initialCn);

            Config.enable_metric_calculator = false;
            MetricRepo.init();
            Config.bdbje_reset_election_group = false;
            Config.enable_table_name_case_insensitive = GlobalVariable.enableTableNameCaseInsensitive;
            Config.initial_root_password_mode = "empty";

            new MockUp<RunMode>() {
                @Mock
                public RunMode getCurrentRunMode() {
                    return runModeRef.get();
                }
            };
            mockTransferToLeaderDependencies(currentStateRef);

            MetricRepo.generateBackendsTabletMetrics();
            Assertions.assertTrue(MetricRepo.hasInit);
            List<Metric> initialTabletNumMetrics = MetricRepo.getMetricsByName(MetricRepo.TABLET_NUM);
            Assertions.assertEquals(1, initialTabletNumMetrics.size());
            Assertions.assertEquals(Set.of("10.0.1.1:9050"), getLabelValues(initialTabletNumMetrics, "backend"));
            Assertions.assertEquals(Set.of("false"),
                    getLabelValues(initialTabletNumMetrics, FeConstants.METRIC_LABEL_IS_LEADER));
            Assertions.assertTrue(MetricRepo.getMetricsByName(MetricRepo.TABLET_MAX_COMPACTION_SCORE).isEmpty());

            ComputeNode addedCn = new ComputeNode(20002L, "10.0.1.2", 9050);
            addedCn.setStarletPort(9070);
            clusterInfo.replayAddComputeNode(addedCn);
            clusterInfo.replayDropComputeNode(new DropComputeNodeLog(initialCn.getId()));

            List<Metric> staleTabletNumMetrics = MetricRepo.getMetricsByName(MetricRepo.TABLET_NUM);
            Assertions.assertEquals(1, staleTabletNumMetrics.size());
            Assertions.assertEquals(Set.of("10.0.1.1:9050"), getLabelValues(staleTabletNumMetrics, "backend"));

            invokeTransferToLeader(globalStateMgr);

            Assertions.assertEquals(FrontendNodeType.LEADER, globalStateMgr.getFeType());
            Assertions.assertTrue(globalStateMgr.isReady());
            List<Metric> leaderTabletNumMetrics = MetricRepo.getMetricsByName(MetricRepo.TABLET_NUM);
            Assertions.assertEquals(1, leaderTabletNumMetrics.size());
            Assertions.assertEquals(Set.of("10.0.1.2:9050"), getLabelValues(leaderTabletNumMetrics, "backend"));
            Assertions.assertEquals(Set.of("true"),
                    getLabelValues(leaderTabletNumMetrics, FeConstants.METRIC_LABEL_IS_LEADER));
            Assertions.assertEquals(7L, ((Long) leaderTabletNumMetrics.get(0).getValue()).longValue());
            Assertions.assertTrue(MetricRepo.getMetricsByName(MetricRepo.TABLET_MAX_COMPACTION_SCORE).isEmpty());
        } finally {
            Config.enable_metric_calculator = oldEnableMetricCalculator;
            Config.bdbje_reset_election_group = oldResetElectionGroup;
            Config.enable_table_name_case_insensitive = oldCaseInsensitive;
            Config.initial_root_password_mode = oldInitialRootPasswordMode;
            runModeRef.set(realRunMode);
            currentStateRef.set(realState);
            try {
                MetricRepo.generateBackendsTabletMetrics();
            } finally {
                if (globalStateMgr != null) {
                    shutdownLeaderTransferTestExecutors(globalStateMgr);
                }
            }
        }
    }

    @Test
    public void testGenerateBackendsTabletMetricsConcurrentAndNonBlockingOnMetricRepoLock() throws Exception {
        GlobalStateMgr realState = GlobalStateMgr.getCurrentState();
        RunMode realRunMode = RunMode.getCurrentRunMode();
        boolean oldEnableMetricCalculator = Config.enable_metric_calculator;
        AtomicReference<GlobalStateMgr> currentStateRef = new AtomicReference<>(realState);
        AtomicReference<RunMode> runModeRef = new AtomicReference<>(RunMode.SHARED_NOTHING);
        GlobalStateMgr globalStateMgr = null;
        ExecutorService executor = Executors.newFixedThreadPool(4);
        AtomicBoolean done = new AtomicBoolean(false);
        try {
            globalStateMgr = createFollowerGlobalStateMgrForLeaderTransfer();
            currentStateRef.set(globalStateMgr);
            SystemInfoService clusterInfo = globalStateMgr.getNodeMgr().getClusterInfo();
            Backend steadyBe = new Backend(10101L, "10.0.2.1", 9050);
            Backend toggledBe = new Backend(10102L, "10.0.2.2", 9050);
            clusterInfo.replayAddBackend(steadyBe);

            Config.enable_metric_calculator = false;
            MetricRepo.init();

            new MockUp<RunMode>() {
                @Mock
                public RunMode getCurrentRunMode() {
                    return runModeRef.get();
                }
            };
            new MockUp<GlobalStateMgr>() {
                @Mock
                public GlobalStateMgr getCurrentState() {
                    return currentStateRef.get();
                }
            };

            // Verify generateBackendsTabletMetrics() does not block when MetricRepo.class is held (e.g. slow scrape).
            synchronized (MetricRepo.class) {
                Future<?> rebuildWhileMetricRepoLocked = executor.submit(MetricRepo::generateBackendsTabletMetrics);
                rebuildWhileMetricRepoLocked.get(5, TimeUnit.SECONDS);
            }
            Assertions.assertEquals(Set.of("10.0.2.1:9050"),
                    getLabelValues(MetricRepo.getMetricsByName(MetricRepo.TABLET_NUM), "backend"));

            // Verify concurrent rebuilds and scrapes never see empty or duplicate backend series.
            CountDownLatch startLatch = new CountDownLatch(1);
            Future<?> toggler = executor.submit(() -> {
                awaitLatch(startLatch);
                for (int i = 0; i < 50; i++) {
                    clusterInfo.replayAddBackend(toggledBe);
                    MetricRepo.generateBackendsTabletMetrics();
                    clusterInfo.replayDropBackend(new DropBackendInfo(toggledBe.getId()));
                    MetricRepo.generateBackendsTabletMetrics();
                }
            });
            Future<?> concurrentRebuilder = executor.submit(() -> {
                awaitLatch(startLatch);
                while (!done.get()) {
                    MetricRepo.generateBackendsTabletMetrics();
                    LockSupport.parkNanos(100_000L);
                }
            });
            Future<?> scraper = executor.submit(() -> {
                awaitLatch(startLatch);
                while (!done.get()) {
                    List<Metric> tabletNums = MetricRepo.getMetricsByName(MetricRepo.TABLET_NUM);
                    List<Metric> compactionScores = MetricRepo.getMetricsByName(MetricRepo.TABLET_MAX_COMPACTION_SCORE);
                    Assertions.assertFalse(tabletNums.isEmpty());
                    Assertions.assertFalse(compactionScores.isEmpty());
                    Set<String> tabletBackends = getLabelValues(tabletNums, "backend");
                    Set<String> scoreBackends = getLabelValues(compactionScores, "backend");
                    Assertions.assertEquals(tabletNums.size(), tabletBackends.size());
                    Assertions.assertEquals(compactionScores.size(), scoreBackends.size());
                    Assertions.assertTrue(tabletBackends.contains("10.0.2.1:9050"));
                    Assertions.assertTrue(scoreBackends.contains("10.0.2.1:9050"));
                    LockSupport.parkNanos(100_000L);
                }
            });

            startLatch.countDown();
            toggler.get(30, TimeUnit.SECONDS);
            done.set(true);
            concurrentRebuilder.get(10, TimeUnit.SECONDS);
            scraper.get(10, TimeUnit.SECONDS);

            // Final rebuild after all mutations must reflect the exact remaining backend set, including empty set.
            MetricRepo.generateBackendsTabletMetrics();
            Assertions.assertEquals(Set.of("10.0.2.1:9050"),
                    getLabelValues(MetricRepo.getMetricsByName(MetricRepo.TABLET_NUM), "backend"));

            clusterInfo.replayDropBackend(new DropBackendInfo(steadyBe.getId()));
            MetricRepo.generateBackendsTabletMetrics();
            Assertions.assertTrue(MetricRepo.getMetricsByName(MetricRepo.TABLET_NUM).isEmpty());
            Assertions.assertTrue(MetricRepo.getMetricsByName(MetricRepo.TABLET_MAX_COMPACTION_SCORE).isEmpty());
        } finally {
            done.set(true);
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
            Config.enable_metric_calculator = oldEnableMetricCalculator;
            runModeRef.set(realRunMode);
            currentStateRef.set(realState);
            try {
                MetricRepo.generateBackendsTabletMetrics();
            } finally {
                if (globalStateMgr != null) {
                    shutdownLeaderTransferTestExecutors(globalStateMgr);
                }
            }
        }
    }

    private GlobalStateMgr createFollowerGlobalStateMgrForLeaderTransfer() throws Exception {
        NodeMgr nodeMgr = new NodeMgr() {
            @Override
            public void setLeaderInfo() {
            }
        };
        Frontend self = createFrontend(FrontendNodeType.FOLLOWER, "fe1", "127.0.0.1", 9010, 9020);
        setFrontends(nodeMgr, List.of(self));
        setSelfNode(nodeMgr, new Pair<>("127.0.0.1", 9010));
        setRole(nodeMgr, FrontendNodeType.FOLLOWER);

        GlobalStateMgr globalStateMgr = new GlobalStateMgr(nodeMgr) {
            @Override
            public void initDefaultWarehouse() {
            }

            @Override
            List<String> findLeaderSessionStragglers() {
                return Collections.emptyList();
            }

            @Override
            void startLeaderOnlyDaemonThreads() {
            }

            @Override
            void startAllNodeTypeDaemonThreads() {
            }

            @Override
            public void createBuiltinStorageVolume() {
            }
        };
        globalStateMgr.setFrontendNodeType(FrontendNodeType.FOLLOWER);
        Journal journal = Mockito.mock(Journal.class);
        Mockito.when(journal.getJournalIdRange()).thenReturn(Pair.create(0L, 0L));
        HAProtocol haProtocol = Mockito.mock(HAProtocol.class);
        Mockito.when(haProtocol.fencing()).thenReturn(true);
        Mockito.when(haProtocol.getLatestEpoch()).thenReturn(1L);
        globalStateMgr.setJournal(journal);
        globalStateMgr.setHaProtocol(haProtocol);
        globalStateMgr.setJournalWriterForTest(Mockito.mock(JournalWriter.class));
        globalStateMgr.setEditLog(Mockito.mock(EditLog.class));
        return globalStateMgr;
    }

    private void mockTransferToLeaderDependencies(AtomicReference<GlobalStateMgr> currentStateRef) {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public GlobalStateMgr getCurrentState() {
                return currentStateRef.get();
            }
        };
        new MockUp<InsertOverwriteJobMgr>() {
            @Mock
            public void cancelRunningJobs() {
            }
        };
        new MockUp<ResourceGroupMgr>() {
            @Mock
            public void createBuiltinResourceGroupsIfNotExist() {
            }
        };
        new MockUp<ThreadPoolManager>() {
            @Mock
            public void registerAllThreadPoolMetric() {
            }
        };
        new MockUp<KeyMgr>() {
            @Mock
            public void initDefaultMasterKey() {
            }
        };
        new MockUp<CachingMvPlanContextBuilder>() {
            @Mock
            public void triggerPendingMVPlanCacheLoads() {
            }
        };
    }

    private void invokeTransferToLeader(GlobalStateMgr globalStateMgr) throws Exception {
        Method transferToLeader = GlobalStateMgr.class.getDeclaredMethod("transferToLeader");
        transferToLeader.setAccessible(true);
        transferToLeader.invoke(globalStateMgr);
    }

    private void shutdownLeaderTransferTestExecutors(GlobalStateMgr globalStateMgr) throws Exception {
        shutdownRefreshOtherFeExecutors(globalStateMgr);
        shutdownExecutor(globalStateMgr, "queryDeployExecutor");
        shutdownExecutor(globalStateMgr, "lakeAlterPublishExecutor");
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private Set<String> getLabelValues(List<Metric> metrics, String labelKey) {
        return metrics.stream()
                .flatMap(metric -> ((List<MetricLabel>) metric.getLabels()).stream())
                .filter(label -> labelKey.equals(label.getKey()))
                .map(MetricLabel::getValue)
                .collect(Collectors.toSet());
    }

    private static class BootstrapNodeMgr extends NodeMgr {
        private final boolean firstTimeStartUp;
        private int resetFrontendsCount;

        private BootstrapNodeMgr(boolean firstTimeStartUp) {
            this.firstTimeStartUp = firstTimeStartUp;
        }

        @Override
        public boolean isFirstTimeStartUp() {
            return firstTimeStartUp;
        }

        @Override
        public void resetFrontends() {
            resetFrontendsCount++;
        }
    }

    private static class BootstrapGlobalStateMgr extends GlobalStateMgr {
        private int initCaseInsensitiveCount;

        private BootstrapGlobalStateMgr(NodeMgr nodeMgr) {
            super(nodeMgr);
        }

        @Override
        void initCaseInsensitive() {
            initCaseInsensitiveCount++;
        }
    }

>>>>>>> b1380a1 ([BugFix] Regenerate backend tablet metrics after FE leader transfer (#87415))
    private static class MyGlobalStateMgr extends GlobalStateMgr {
        public static final String ERROR_MESSAGE = "Create Exception here.";
        private final boolean throwException;

        public MyGlobalStateMgr(boolean throwException) {
            super();
            this.throwException = throwException;
        }

        public MyGlobalStateMgr(boolean throwException, NodeMgr nodeMgr) {
            super(nodeMgr);
            this.throwException = throwException;
        }

        @Override
        public void initJournal() throws JournalException, InterruptedException {
            if (throwException) {
                throw new UnsupportedOperationException(ERROR_MESSAGE);
            }
            super.initJournal();
        }
    }

    @Test
    public void testRemoveRoleAndVersionFileAtFirstTimeStarting() {
        GlobalStateMgr globalStateMgr = new MyGlobalStateMgr(true);
        NodeMgr nodeMgr = globalStateMgr.getNodeMgr();
        Assertions.assertTrue(nodeMgr.isVersionAndRoleFilesNotExist());
        try {
            globalStateMgr.initialize(null);
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof UnsupportedOperationException);
            Assertions.assertEquals(MyGlobalStateMgr.ERROR_MESSAGE, e.getMessage());
        }
        Assertions.assertTrue(nodeMgr.isVersionAndRoleFilesNotExist());
    }

    @Test
    public void testSuccessfullyInitializeGlobalStateMgr() {
        GlobalStateMgr globalStateMgr = new MyGlobalStateMgr(false);
        NodeMgr nodeMgr = globalStateMgr.getNodeMgr();
        Assertions.assertTrue(nodeMgr.isVersionAndRoleFilesNotExist());
        try {
            globalStateMgr.initialize(null);
        } catch (Exception e) {
            Assertions.fail("No exception is expected here.");
        }
        Assertions.assertFalse(nodeMgr.isVersionAndRoleFilesNotExist());
    }

    @Test
    public void testErrorOccursWhileRemovingClusterIdAndRoleWhenStartAtFirstTime() {
        final String removeFileErrorMessage = "Failed to delete role and version files.";

        NodeMgr nodeMgr = Mockito.spy(new NodeMgr());
        Mockito.doThrow(new RuntimeException(removeFileErrorMessage)).when(nodeMgr).removeClusterIdAndRole();

        GlobalStateMgr globalStateMgr = new MyGlobalStateMgr(true, nodeMgr);
        Assertions.assertTrue(nodeMgr.isVersionAndRoleFilesNotExist());
        try {
            globalStateMgr.initialize(null);
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof UnsupportedOperationException);
            Assertions.assertEquals(MyGlobalStateMgr.ERROR_MESSAGE, e.getMessage());

            Throwable[] suppressedExceptions = e.getSuppressed();
            Assertions.assertEquals(1, suppressedExceptions.length);
            Assertions.assertTrue(suppressedExceptions[0] instanceof RuntimeException);
            Assertions.assertEquals(removeFileErrorMessage, suppressedExceptions[0].getMessage());
        }
    }

    @Test
    public void testReloadTables() throws Exception {
        ConnectContext ctx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        UtFrameUtils.createMinStarRocksCluster();
        UtFrameUtils.setUpForPersistTest();
        GlobalStateMgr currentState = GlobalStateMgr.getCurrentState();
        StarRocksAssert starRocksAssert = new StarRocksAssert();

        currentState.getLocalMetastore().createDb("db1");
        currentState.getLocalMetastore().createDb("db2");
        {
            String sql = "create table db1.t1(c1 int not null, c2 int) " +
                    "properties('replication_num'='1', 'unique_constraints'='c1') ";
            starRocksAssert.withTable(sql);
        }
        {
            String sql = "create table db2.t1(c1 int, c2 int) properties('replication_num'='1'," +
                    "'foreign_key_constraints'='(c1) REFERENCES db1.t1(c1)')";
            starRocksAssert.withTable(sql);
        }

        // move image file
        String imagePath = currentState.dumpImage();
        Path targetPath = Path.of(Config.meta_dir, GlobalStateMgr.IMAGE_DIR, "/v2",
                Path.of(imagePath).getFileName().toString());
        Files.move(Path.of(imagePath), targetPath);
        // Move all checksum files instead of a single file
        Path checksumDir = Path.of(Config.meta_dir);
        Path checksumTargetDir = Path.of(Config.meta_dir, GlobalStateMgr.IMAGE_DIR, "/v2");
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(checksumDir, "checksum.*")) {
            for (Path file : stream) {
                Path target = checksumTargetDir.resolve(file.getFileName());
                Files.move(file, target);
            }
        }

        GlobalStateMgr newState = new MyGlobalStateMgr(false);
        newState.loadImage();
        Table table = newState.getLocalMetastore().getTable("db1", "t1");
        Assertions.assertNotNull(table);
        table = newState.getLocalMetastore().getTable("db2", "t1");
        Assertions.assertEquals(1, table.getForeignKeyConstraints().size());
    }

    @Test
    public void testRefreshOthersFeTableSendsRefreshToAlivePeersOnly() throws Exception {
        GlobalStateMgr state = createRefreshTestGlobalStateMgr();
        NodeMgr nodeMgr = state.getNodeMgr();
        nodeMgr.getFrontends().get("fe3").setAlive(false);
        Frontend aliveObserver = createFrontend(FrontendNodeType.OBSERVER, "fe4", "127.0.0.4", 9013, 9023);
        aliveObserver.setAlive(true);
        Frontend deadObserver = createFrontend(FrontendNodeType.OBSERVER, "fe5", "127.0.0.5", 9014, 9024);
        deadObserver.setAlive(false);
        nodeMgr.getFrontends().put("fe4", aliveObserver);
        nodeMgr.getFrontends().put("fe5", deadObserver);
        RefreshRpcRecorder recorder = new RefreshRpcRecorder(false);
        try (MockedStatic<GlobalStateMgr> stateMock =
                Mockito.mockStatic(GlobalStateMgr.class, Mockito.CALLS_REAL_METHODS)) {
            stateMock.when(GlobalStateMgr::getCurrentState).thenReturn(state);
            state.refreshOthersFeTable(new TableName("c", "d", "t"), List.of("p1", "p2"), true);
            Assertions.assertEquals(2, recorder.addresses.size());
            Assertions.assertTrue(recorder.addresses.contains(new TNetworkAddress("127.0.0.2", 9021)));
            Assertions.assertTrue(recorder.addresses.contains(new TNetworkAddress("127.0.0.4", 9023)));
            Assertions.assertEquals(2, recorder.requests.size());
            for (TRefreshTableRequest request : recorder.requests) {
                Assertions.assertEquals("c", request.getCatalog_name());
                Assertions.assertEquals("d", request.getDb_name());
                Assertions.assertEquals("t", request.getTable_name());
                Assertions.assertEquals(List.of("p1", "p2"), request.getPartitions());
            }
        }
    }

    @Test
    public void testRefreshOthersFeTableSkipsUnavailablePeersUntilRecovery() throws Exception {
        GlobalStateMgr state = createRefreshTestGlobalStateMgr();
        state.getNodeMgr().getFrontends().get("fe2").setAlive(false);
        state.getNodeMgr().getFrontends().get("fe3").setAlive(false);
        RefreshRpcRecorder recorder = new RefreshRpcRecorder(false);
        try (MockedStatic<GlobalStateMgr> stateMock =
                Mockito.mockStatic(GlobalStateMgr.class, Mockito.CALLS_REAL_METHODS)) {
            stateMock.when(GlobalStateMgr::getCurrentState).thenReturn(state);
            state.refreshOthersFeTable(new TableName("c", "d", "t"), List.of("p1"), true);
            Assertions.assertTrue(recorder.addresses.isEmpty());
            Assertions.assertTrue(recorder.requests.isEmpty());

            state.getNodeMgr().getFrontends().get("fe2").setAlive(true);
            state.refreshOthersFeTable(new TableName("c", "d", "t"), List.of("p2"), true);
            Assertions.assertEquals(List.of(new TNetworkAddress("127.0.0.2", 9021)), recorder.addresses);
            Assertions.assertEquals(1, recorder.requests.size());
            Assertions.assertEquals(List.of("p2"), recorder.requests.get(0).getPartitions());
        }
    }

    @Test
    public void testRefreshOthersFeTableSyncThrowsOnRpcFailure() throws Exception {
        GlobalStateMgr state = createRefreshTestGlobalStateMgr();
        state.getNodeMgr().getFrontends().get("fe3").setAlive(false);
        RefreshRpcRecorder recorder = new RefreshRpcRecorder(true);
        try (MockedStatic<GlobalStateMgr> stateMock =
                Mockito.mockStatic(GlobalStateMgr.class, Mockito.CALLS_REAL_METHODS)) {
            stateMock.when(GlobalStateMgr::getCurrentState).thenReturn(state);
            DdlException exception = assertThrows(DdlException.class,
                    () -> state.refreshOthersFeTable(new TableName("c", "d", "t"), List.of("p1"), true));
            Assertions.assertTrue(exception.getMessage().contains("rpc connection failed"));
            Assertions.assertEquals(1, recorder.addresses.size());
            Assertions.assertTrue(recorder.addresses.contains(new TNetworkAddress("127.0.0.2", 9021)));
        }
    }

    @Test
    public void testRefreshOthersFeTableAsyncSkipsUnavailablePeers() throws Exception {
        GlobalStateMgr state = createRefreshTestGlobalStateMgr();
        state.getNodeMgr().getFrontends().get("fe3").setAlive(false);
        RefreshRpcRecorder recorder = new RefreshRpcRecorder(false);
        try (MockedStatic<GlobalStateMgr> stateMock =
                Mockito.mockStatic(GlobalStateMgr.class, Mockito.CALLS_REAL_METHODS)) {
            stateMock.when(GlobalStateMgr::getCurrentState).thenReturn(state);
            state.refreshOthersFeTable(new TableName("c", "d", "t"), List.of("p1"), false);
            Assertions.assertEquals(1, recorder.addresses.size());
            Assertions.assertTrue(recorder.addresses.contains(new TNetworkAddress("127.0.0.2", 9021)));
            Assertions.assertEquals(1, recorder.requests.size());
            Assertions.assertEquals(List.of("p1"), recorder.requests.get(0).getPartitions());
        }
    }

    @Test
    public void testRefreshOthersFeTableAsyncHandlesRpcFailure() throws Exception {
        GlobalStateMgr state = createRefreshTestGlobalStateMgr();
        state.getNodeMgr().getFrontends().get("fe3").setAlive(false);
        RefreshRpcRecorder recorder = new RefreshRpcRecorder(true);
        try (MockedStatic<GlobalStateMgr> stateMock =
                Mockito.mockStatic(GlobalStateMgr.class, Mockito.CALLS_REAL_METHODS)) {
            stateMock.when(GlobalStateMgr::getCurrentState).thenReturn(state);
            state.refreshOthersFeTable(new TableName("c", "d", "t"), List.of("p1"), false);
            Assertions.assertEquals(1, recorder.addresses.size());
            Assertions.assertTrue(recorder.addresses.contains(new TNetworkAddress("127.0.0.2", 9021)));
        }
    }

    private static class RefreshRpcRecorder extends MockUp<ThriftRPCRequestExecutor> {
        final List<TNetworkAddress> addresses = Collections.synchronizedList(new ArrayList<>());
        final List<TRefreshTableRequest> requests = Collections.synchronizedList(new ArrayList<>());
        final boolean fail;

        RefreshRpcRecorder(boolean fail) {
            this.fail = fail;
        }

        @Mock
        @SuppressWarnings("unchecked")
        public <RESULT, SERVER_CLIENT extends org.apache.thrift.TServiceClient> RESULT call(
                com.starrocks.rpc.ThriftConnectionPool<SERVER_CLIENT> genericPool,
                TNetworkAddress address,
                int timeoutMs,
                ThriftRPCRequestExecutor.MethodCallable<SERVER_CLIENT, RESULT> callable) throws Exception {
            addresses.add(address);
            FrontendService.Client client = Mockito.mock(FrontendService.Client.class);
            Mockito.when(client.refreshTable(Mockito.any())).thenAnswer(invocation -> {
                requests.add(invocation.getArgument(0));
                if (fail) {
                    throw new RuntimeException("rpc connection failed");
                }
                return new TRefreshTableResponse(new TStatus(TStatusCode.OK));
            });
            return callable.apply((SERVER_CLIENT) client);
        }
    }

    private GlobalStateMgr createRefreshTestGlobalStateMgr() {
        NodeMgr nodeMgr = new NodeMgr(FrontendNodeType.LEADER, "fe1", new Pair<>("127.0.0.1", 9010));
        List<Frontend> frontends = List.of(
                createFrontend(FrontendNodeType.LEADER, "fe1", "127.0.0.1", 9010, 9020),
                createFrontend(FrontendNodeType.FOLLOWER, "fe2", "127.0.0.2", 9011, 9021),
                createFrontend(FrontendNodeType.FOLLOWER, "fe3", "127.0.0.3", 9012, 9022));
        for (Frontend fe : frontends) {
            fe.setAlive(true);
            nodeMgr.getFrontends().put(fe.getNodeName(), fe);
        }
        return new GlobalStateMgr(nodeMgr);
    }

<<<<<<< HEAD
    private Frontend createFrontend(FrontendNodeType role, String name, String host, int editLogPort, int rpcPort) {
        Frontend fe = new Frontend(role, name, host, editLogPort);
        fe.setRpcPort(rpcPort);
        return fe;
=======
    private GlobalStateMgr createRefreshTestGlobalStateMgr(int refreshThreadNum, int refreshAsyncThreadNum)
            throws Exception {
        int originalThreadNum = Config.refresh_other_fe_rpc_executor_thread_num;
        int originalAsyncThreadNum = Config.refresh_other_fe_dispatch_executor_thread_num;
        Config.refresh_other_fe_rpc_executor_thread_num = refreshThreadNum;
        Config.refresh_other_fe_dispatch_executor_thread_num = refreshAsyncThreadNum;
        try {
            NodeMgr nodeMgr = new NodeMgr();
            List<Frontend> frontends = List.of(
                    createFrontend(FrontendNodeType.LEADER, "fe1", "127.0.0.1", 9010, 9020),
                    createFrontend(FrontendNodeType.FOLLOWER, "fe2", "127.0.0.2", 9011, 9021),
                    createFrontend(FrontendNodeType.FOLLOWER, "fe3", "127.0.0.3", 9012, 9022));
            frontends.forEach(fe -> fe.setAlive(true));
            setFrontends(nodeMgr, frontends);
            setSelfNode(nodeMgr, new Pair<>("127.0.0.1", 9010));
            setRole(nodeMgr, FrontendNodeType.LEADER);
            return new GlobalStateMgr(nodeMgr);
        } finally {
            Config.refresh_other_fe_rpc_executor_thread_num = originalThreadNum;
            Config.refresh_other_fe_dispatch_executor_thread_num = originalAsyncThreadNum;
        }
    }

    private Frontend createFrontend(FrontendNodeType type, String name, String host, int editLogPort, int rpcPort) {
        Frontend frontend = new Frontend(type, name, host, editLogPort);
        frontend.setRpcPort(rpcPort);
        return frontend;
    }

    private void setFrontends(NodeMgr nodeMgr, List<Frontend> frontendList) throws Exception {
        Field field = NodeMgr.class.getDeclaredField("frontends");
        field.setAccessible(true);
        ConcurrentHashMap<String, Frontend> frontends = new ConcurrentHashMap<>();
        for (Frontend frontend : frontendList) {
            frontends.put(frontend.getNodeName(), frontend);
        }
        field.set(nodeMgr, frontends);
    }

    private void setSelfNode(NodeMgr nodeMgr, Pair<String, Integer> selfNode) throws Exception {
        Field field = NodeMgr.class.getDeclaredField("selfNode");
        field.setAccessible(true);
        field.set(nodeMgr, selfNode);
    }

    private void setRole(NodeMgr nodeMgr, FrontendNodeType role) throws Exception {
        Field field = NodeMgr.class.getDeclaredField("role");
        field.setAccessible(true);
        field.set(nodeMgr, role);
    }

    private ThreadPoolExecutor getRefreshOtherFeExecutor(GlobalStateMgr globalStateMgr) throws Exception {
        Field field = GlobalStateMgr.class.getDeclaredField("refreshOtherFeRpcExecutor");
        field.setAccessible(true);
        return (ThreadPoolExecutor) field.get(globalStateMgr);
    }

    private ThreadPoolExecutor getRefreshOtherFeAsyncExecutor(GlobalStateMgr globalStateMgr) throws Exception {
        Field field = GlobalStateMgr.class.getDeclaredField("refreshOtherFeDispatchExecutor");
        field.setAccessible(true);
        return (ThreadPoolExecutor) field.get(globalStateMgr);
    }

    private void shutdownRefreshOtherFeExecutors(GlobalStateMgr globalStateMgr) throws Exception {
        shutdownExecutor(globalStateMgr, "refreshOtherFeRpcExecutor");
        shutdownExecutor(globalStateMgr, "refreshOtherFeDispatchExecutor");
        shutdownExecutor(globalStateMgr, "invalidateOtherFeRpcExecutor");
    }

    private void shutdownExecutor(GlobalStateMgr globalStateMgr, String fieldName) throws Exception {
        Field field = GlobalStateMgr.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        ExecutorService executor = (ExecutorService) field.get(globalStateMgr);
        executor.shutdownNow();
    }

    private void triggerConfigRefresh(ConfigRefreshDaemon configRefreshDaemon) throws Exception {
        Method method = ConfigRefreshDaemon.class.getDeclaredMethod("runAfterCatalogReady");
        method.setAccessible(true);
        method.invoke(configRefreshDaemon);
    }

    private void awaitLatch(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @SuppressWarnings("unchecked")
    private Future<TStatus> submitRefreshOtherFeRpc(GlobalStateMgr globalStateMgr, Frontend fe,
                                                    TableName tableName, List<String> partitions) throws Exception {
        Method method = GlobalStateMgr.class.getDeclaredMethod(
                "submitRefreshOtherFeRpc", Frontend.class, TableName.class, List.class);
        method.setAccessible(true);
        return (Future<TStatus>) method.invoke(globalStateMgr, fe, tableName, partitions);
    }

    private TStatus refreshOtherFeTableRpc(GlobalStateMgr globalStateMgr, TNetworkAddress thriftAddress,
                                           TableName tableName, List<String> partitions) throws Exception {
        Method method = GlobalStateMgr.class.getDeclaredMethod(
                "refreshOtherFeTableRpc", TNetworkAddress.class, TableName.class, List.class);
        method.setAccessible(true);
        return (TStatus) method.invoke(globalStateMgr, thriftAddress, tableName, partitions);
>>>>>>> b1380a1 ([BugFix] Regenerate backend tablet metrics after FE leader transfer (#87415))
    }
}
