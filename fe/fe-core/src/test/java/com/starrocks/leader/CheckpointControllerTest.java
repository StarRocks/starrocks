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

package com.starrocks.leader;

import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.journal.CheckpointWorker;
import com.starrocks.journal.GlobalStateCheckpointWorker;
import com.starrocks.journal.Journal;
import com.starrocks.journal.JournalType;
import com.starrocks.journal.StarMgrCheckpointWorker;
import com.starrocks.metric.MetricRepo;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.staros.StarMgrServer;
import com.starrocks.system.Frontend;
import com.starrocks.thrift.FrontendService;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TStartCheckpointRequest;
import com.starrocks.thrift.TStartCheckpointResponse;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.utframe.MockJournal;
import org.apache.thrift.protocol.TProtocol;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.HttpURLConnection;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class CheckpointControllerTest {
    private MockedStatic<GlobalStateMgr> globalStateMgrStatic;
    private CheckpointController controller;
    private Frontend leader;
    private Frontend follower1;
    private Frontend follower2;

    // For the tests of the rounds of the two kinds of checkpoint, see prepareRounds().
    private GlobalStateMgr globalStateMgr;
    private MockedStatic<ThriftRPCRequestExecutor> rpcStatic;
    private CheckpointController starMgrController;
    private Journal workerJournal;
    private CheckpointWorker leaderWorker;
    // What a follower answers to a startCheckpoint request. A follower that is not here answers OK.
    private final Map<String, TStatusCode> answers = new HashMap<>();
    // The followers that have got a startCheckpoint request in the last round, in order, each followed by
    // " ignoreNodeBusy" if the request has ignore_node_busy.
    private final List<String> requests = new ArrayList<>();
    private boolean oldCheckpointOnlyOnLeader;
    private long oldCheckpointTimeoutSeconds;
    private long oldCheckpointBusyWaitTimeoutSeconds;
    private int oldEditLogRollNum;
    private long oldEditLogRollBytes;

    @BeforeEach
    public void setUp() throws Exception {
        oldCheckpointOnlyOnLeader = Config.checkpoint_only_on_leader;
        oldCheckpointTimeoutSeconds = Config.checkpoint_timeout_seconds;
        oldCheckpointBusyWaitTimeoutSeconds = Config.checkpoint_busy_wait_timeout_seconds;
        oldEditLogRollNum = Config.edit_log_roll_num;
        oldEditLogRollBytes = Config.edit_log_roll_bytes;
        resetStaticState();

        // Mock GlobalStateMgr and NodeMgr
        globalStateMgrStatic = Mockito.mockStatic(GlobalStateMgr.class, Mockito.CALLS_REAL_METHODS);
        globalStateMgr = Mockito.mock(GlobalStateMgr.class, Mockito.RETURNS_DEEP_STUBS);
        NodeMgr nodeMgr = new NodeMgr();
        globalStateMgrStatic.when(GlobalStateMgr::getServingState).thenReturn(globalStateMgr);
        Mockito.when(globalStateMgr.getNodeMgr()).thenReturn(nodeMgr);

        controller = new CheckpointController("test", new MockJournal(), "");
        // leader and followers
        leader = new Frontend(FrontendNodeType.LEADER, "leader", "127.0.0.1", 9010);
        leader.setAlive(true);
        leader.setFid(1);
        leader.setRpcPort(9020);
        leader.setHeapUsedPercent(10.0f);
        follower1 = new Frontend(FrontendNodeType.FOLLOWER, "follower1", "127.0.0.2", 9011);
        follower1.setAlive(true);
        follower1.setFid(2);
        follower1.setRpcPort(9021);
        follower1.setHeapUsedPercent(20.0f);
        follower2 = new Frontend(FrontendNodeType.FOLLOWER, "follower2", "127.0.0.3", 9012);
        follower2.setAlive(true);
        follower2.setFid(3);
        follower2.setRpcPort(9022);
        follower2.setHeapUsedPercent(30.0f);
        nodeMgr.setMySelf(leader);
        nodeMgr.replayAddFrontend(leader);
        nodeMgr.replayAddFrontend(follower1);
        nodeMgr.replayAddFrontend(follower2);
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (rpcStatic != null) {
            rpcStatic.close();
        }
        globalStateMgrStatic.close();
        resetStaticState();
        Config.checkpoint_only_on_leader = oldCheckpointOnlyOnLeader;
        Config.checkpoint_timeout_seconds = oldCheckpointTimeoutSeconds;
        Config.checkpoint_busy_wait_timeout_seconds = oldCheckpointBusyWaitTimeoutSeconds;
        Config.edit_log_roll_num = oldEditLogRollNum;
        Config.edit_log_roll_bytes = oldEditLogRollBytes;
    }

    // The kind of checkpoint that waits for a node and the workers that hold this node are static, and outlive a
    // test.
    private static void resetStaticState() throws Exception {
        waiting().set(null);
        Field busyWorkers = CheckpointWorker.class.getDeclaredField("BUSY_WORKERS");
        busyWorkers.setAccessible(true);
        ((Set<?>) busyWorkers.get(null)).clear();
    }

    @SuppressWarnings("unchecked")
    private static AtomicReference<Pair<JournalType, Long>> waiting() throws Exception {
        Field waiting = CheckpointController.class.getDeclaredField("WAITING");
        waiting.setAccessible(true);
        return (AtomicReference<Pair<JournalType, Long>>) waiting.get(null);
    }

    private static JournalType waitingKind() throws Exception {
        Pair<JournalType, Long> waiting = waiting().get();
        return waiting == null ? null : waiting.first;
    }

    // Records that this kind of checkpoint has been waiting for a busy node for waitedMs.
    private static void setWaiting(JournalType kind, long waitedMs) throws Exception {
        waiting().set(Pair.create(kind, System.currentTimeMillis() - waitedMs));
    }

    // The FrontendService client of a follower.
    private class FollowerClient extends FrontendService.Client {
        private final String nodeName;

        FollowerClient(String host) {
            super((TProtocol) null);
            this.nodeName = host.equals(follower1.getHost()) ? follower1.getNodeName() : follower2.getNodeName();
        }

        @Override
        public TStartCheckpointResponse startCheckpoint(TStartCheckpointRequest request) {
            requests.add(nodeName + (request.isIgnore_node_busy() ? " ignoreNodeBusy" : ""));
            TStatusCode code = answers.getOrDefault(nodeName, TStatusCode.OK);
            // A busy node takes a checkpoint that is sent with ignore_node_busy.
            if (code == TStatusCode.RESOURCE_BUSY && request.isIgnore_node_busy()) {
                code = TStatusCode.OK;
            }
            TStartCheckpointResponse response = new TStartCheckpointResponse();
            response.setStatus(new TStatus(code));
            return response;
        }
    }

    // Lets a test run rounds of the two controllers. The followers answer a startCheckpoint request as "answers"
    // says, and the leader has a real worker of the GlobalStateMgr checkpoint. A round does not wait for the result
    // of the checkpoint: it ends once a node has taken it.
    private void prepareRounds() throws Exception {
        globalStateMgrStatic.when(GlobalStateMgr::getCurrentState).thenReturn(globalStateMgr);
        Config.checkpoint_only_on_leader = false;
        Config.checkpoint_timeout_seconds = 0;
        Config.checkpoint_busy_wait_timeout_seconds = 3600;
        Config.edit_log_roll_num = 50000;
        Config.edit_log_roll_bytes = 0;

        starMgrController = new CheckpointController("star-mgr", new MockJournal(), StarMgrServer.IMAGE_SUBDIR);
        workerJournal = Mockito.mock(Journal.class);
        Mockito.when(workerJournal.getMaxJournalId()).thenReturn(Long.MAX_VALUE);
        leaderWorker = newWorker(new GlobalStateCheckpointWorker(workerJournal));
        Mockito.doReturn(leaderWorker).when(globalStateMgr).getCheckpointWorker();

        rpcStatic = Mockito.mockStatic(ThriftRPCRequestExecutor.class);
        rpcStatic.when(() -> ThriftRPCRequestExecutor.call(
                        Mockito.any(), Mockito.any(), Mockito.anyInt(), Mockito.any()))
                .thenAnswer(invocation -> {
                    TNetworkAddress address = invocation.getArgument(1);
                    ThriftRPCRequestExecutor.MethodCallable<FrontendService.Client, TStartCheckpointResponse> callable =
                            invocation.getArgument(3);
                    return callable.apply(new FollowerClient(address.getHostname()));
                });
    }

    // Makes the worker serve the mocked GlobalStateMgr, as its first round does.
    private static CheckpointWorker newWorker(CheckpointWorker worker) throws Exception {
        Method init = CheckpointWorker.class.getDeclaredMethod("init");
        init.setAccessible(true);
        init.invoke(worker);
        return worker;
    }

    private static Object pendingCheckpoint(CheckpointWorker worker) throws Exception {
        Field nextPoint = CheckpointWorker.class.getDeclaredField("nextPoint");
        nextPoint.setAccessible(true);
        return ((AtomicReference<?>) nextPoint.get(worker)).get();
    }

    // Runs one round of the controller with journalCount journals that no image covers yet, and returns the node
    // that takes the checkpoint, or null if no node does.
    private String runRound(CheckpointController roundController, long journalCount) {
        requests.clear();
        // No round ends with an image here, which would put the node that took the checkpoint last in the next
        // round.
        roundController.lastFailedTime.clear();
        return roundController.runCheckpointControllerWithIds(0, journalCount, false).second;
    }

    private void allFollowersAnswer(TStatusCode code) {
        answers.put(follower1.getNodeName(), code);
        answers.put(follower2.getNodeName(), code);
    }

    @Test
    public void testGetWorkers_checkpointOnlyOnLeader_true() {
        boolean oldValue = Config.checkpoint_only_on_leader;
        Config.checkpoint_only_on_leader = true;
        List<Frontend> workers = controller.getWorkers(false);
        assertEquals(1, workers.size());
        assertEquals("leader", workers.get(0).getNodeName());
        Config.checkpoint_only_on_leader = oldValue;
    }

    @Test
    public void testGetWorkers_needClusterSnapshotInfo_true() {
        boolean oldValue = Config.checkpoint_only_on_leader;
        Config.checkpoint_only_on_leader = false;
        List<Frontend> workers = controller.getWorkers(true);
        assertEquals(1, workers.size());
        assertEquals("leader", workers.get(0).getNodeName());
        Config.checkpoint_only_on_leader = oldValue;
    }

    @Test
    public void testGetWorkers_sortByLastFailedTime() {
        boolean oldValue = Config.checkpoint_only_on_leader;
        Config.checkpoint_only_on_leader = false;
        controller.setLastFailedTime("follower2", System.currentTimeMillis());
        controller.setLastFailedTime("follower1", System.currentTimeMillis() - 10000);
        List<Frontend> workers = controller.getWorkers(false);
        int idx1 = workers.indexOf(follower1);
        int idx2 = workers.indexOf(follower2);
        assertTrue(idx1 < idx2);
        Config.checkpoint_only_on_leader = oldValue;
    }

    @Test
    public void testOnStoppedClearsLeaderSessionBookkeeping() {
        // onStopped must drop the previous leader's pending-push set and last-failed-worker
        // map so a re-elected leader does not (a) try to push to nodes that already have
        // the new image and (b) inherit stale worker-selection bias. Per-round volatile
        // fields (workerNodeName / journalId / result / clusterSnapshotInfo) are naturally
        // overwritten by the next createImage() call, so onStopped does not touch them.
        controller.nodesToPushImage.add("follower1");
        controller.nodesToPushImage.add("follower2");
        controller.setLastFailedTime("follower1", System.currentTimeMillis());

        controller.onStopped();

        Assertions.assertTrue(controller.nodesToPushImage.isEmpty(),
                "nodesToPushImage must be cleared on demotion");
        Assertions.assertTrue(controller.lastFailedTime.isEmpty(),
                "lastFailedTime must be cleared on demotion");
    }

    @Test
    public void testOnStopRequestedWakesCheckpointWait() throws Exception {
        BlockingQueue<CheckpointController.CheckpointCompletionStatus> result = new ArrayBlockingQueue<>(1);
        java.lang.reflect.Field resultField = CheckpointController.class.getDeclaredField("result");
        resultField.setAccessible(true);
        resultField.set(controller, result);

        controller.onStopRequested();

        Assertions.assertNotNull(result.poll(1, TimeUnit.SECONDS),
                "stop request must wake createImage result wait");
    }

    @Test
    public void testOnStopRequestedDisconnectsOwnInFlightConnection() {
        // The controller holds its own in-flight HTTP connection; onStopRequested() must disconnect
        // exactly that connection (never a global registry) to break out of an uninterruptible read.
        HttpURLConnection conn = Mockito.mock(HttpURLConnection.class);
        controller.inFlightConnection = conn;

        controller.onStopRequested();

        Mockito.verify(conn).disconnect();
    }

    @Test
    public void testOnStopRequestedNoConnectionIsNoop() {
        // With no in-flight connection, onStopRequested() must not fail (nothing to disconnect).
        controller.inFlightConnection = null;
        controller.onStopRequested();
    }

    @Test
    public void testInterruptOnStopOptedOut() {
        // The controller's worker calls BDBJE directly (getFinalizedJournalId / deleteJournals),
        // where an interrupt can invalidate the environment - it must opt out of the default
        // interrupt-based stop and rely on cooperative isStopRequested()/onStopRequested().
        Assertions.assertFalse(controller.interruptOnStop());
    }

    @Test
    public void testPartialCleanupUpdatesRetainedMetrics() {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getServingState();
        Mockito.when(globalStateMgr.getNodeMgr()).thenReturn(new NodeMgr());

        Journal journal = Mockito.mock(Journal.class);
        Mockito.when(journal.deleteJournalsAndGetMinJournalId(36L)).thenReturn(21L);
        CheckpointController cleanupController = new CheckpointController("cleanup", journal, "");

        MetricRepo.initializeEditLogRetained(JournalType.FE_META, 1L, 35L);
        MetricRepo.recordEditLogBatch(JournalType.FE_META, 35L, 1L, 100L);
        Deencapsulation.invoke(cleanupController, "deleteOldJournals", 35L);

        Assertions.assertEquals(15L, MetricRepo.getEditLogRetainedCount(JournalType.FE_META));
        Assertions.assertEquals(1500L, MetricRepo.getEditLogRetainedBytesEstimate(JournalType.FE_META));
    }

    @Test
    public void testGetWorkers_sortByHeapUsedPercent() {
        boolean oldValue = Config.checkpoint_only_on_leader;
        Config.checkpoint_only_on_leader = false;
        List<Frontend> workers = controller.getWorkers(false);
        // follower1 heapUsedPercent=20, follower2=30, leader=10(MAX)
        int idx1 = workers.indexOf(follower1);
        int idx2 = workers.indexOf(follower2);
        int idxLeader = workers.indexOf(leader);
        assertTrue(idx1 < idx2);
        assertEquals(2, idxLeader);
        Config.checkpoint_only_on_leader = oldValue;
    }

    @Test
    public void testBusyNodeIsSkipped() throws Exception {
        prepareRounds();
        answers.put("follower1", TStatusCode.RESOURCE_BUSY);

        assertEquals("follower2", runRound(controller, 100));

        assertEquals(List.of("follower1", "follower2"), requests);
        Assertions.assertNull(waitingKind());
    }

    @Test
    public void testLeaderDoesNotTakeCheckpointWhileANodeIsBusy() throws Exception {
        prepareRounds();
        // follower2 cannot take the checkpoint for another reason, such as journals that it has not replayed yet.
        answers.put("follower1", TStatusCode.RESOURCE_BUSY);
        answers.put("follower2", TStatusCode.CANCELLED);

        Assertions.assertNull(runRound(controller, 100));

        assertEquals(List.of("follower1", "follower2"), requests);
        Assertions.assertNull(pendingCheckpoint(leaderWorker));
        assertEquals(JournalType.FE_META, waitingKind());

        // Without a busy node the leader takes the checkpoint itself, as it always did.
        allFollowersAnswer(TStatusCode.CANCELLED);
        assertEquals("leader", runRound(controller, 100));
        Assertions.assertNotNull(pendingCheckpoint(leaderWorker));
        Assertions.assertNull(waitingKind());
    }

    @Test
    public void testLeaderNodeIsBusy() throws Exception {
        prepareRounds();
        Config.checkpoint_only_on_leader = true;
        newWorker(new StarMgrCheckpointWorker(workerJournal)).setNextCheckpoint(0, 100, false, false);

        Assertions.assertNull(runRound(controller, 100));
        Assertions.assertNull(pendingCheckpoint(leaderWorker));
        assertEquals(JournalType.FE_META, waitingKind());

        // After the timeout the worker of the leader takes the checkpoint although the node is busy.
        setWaiting(JournalType.FE_META, 3600_000L);
        assertEquals("leader", runRound(controller, 100));
        Assertions.assertNotNull(pendingCheckpoint(leaderWorker));
        Assertions.assertNull(waitingKind());
    }

    @Test
    public void testOtherKindGivesWay() throws Exception {
        prepareRounds();
        allFollowersAnswer(TStatusCode.RESOURCE_BUSY);
        Assertions.assertNull(runRound(controller, 100));
        assertEquals(JournalType.FE_META, waitingKind());

        // While the GlobalStateMgr checkpoint waits, the leader sends no StarMgr checkpoint, even to a free node.
        answers.clear();
        Assertions.assertNull(runRound(starMgrController, 100));
        assertTrue(requests.isEmpty());
        assertEquals(JournalType.FE_META, waitingKind());

        assertEquals("follower1", runRound(controller, 100));
        Assertions.assertNull(waitingKind());
        assertEquals("follower1", runRound(starMgrController, 100));
        assertEquals(List.of("follower1"), requests);
    }

    @Test
    public void testWaitEndsWhenNoNodeIsBusy() throws Exception {
        prepareRounds();
        setWaiting(JournalType.FE_META, 10_000L);
        // No node takes the checkpoint, but none of them is busy with the other kind.
        allFollowersAnswer(TStatusCode.CANCELLED);
        leader.setAlive(false);

        Assertions.assertNull(runRound(controller, 100));
        Assertions.assertNull(waitingKind());
    }

    @Test
    public void testWaitEndsWhenThereIsNothingToCheckpoint() throws Exception {
        prepareRounds();
        setWaiting(JournalType.FE_META, 10_000L);

        // The record of the other kind is not this controller's to clear.
        starMgrController.runCheckpointControllerWithIds(100, 100, false);
        assertEquals(JournalType.FE_META, waitingKind());

        controller.runCheckpointControllerWithIds(100, 100, false);
        Assertions.assertNull(waitingKind());
    }

    @Test
    public void testWaitTimeout() throws Exception {
        prepareRounds();
        allFollowersAnswer(TStatusCode.RESOURCE_BUSY);
        setWaiting(JournalType.FE_META, 3590_000L);
        Assertions.assertNull(runRound(controller, 100));
        assertEquals(List.of("follower1", "follower2"), requests);
        Assertions.assertNull(runRound(starMgrController, 100));
        assertTrue(requests.isEmpty());

        // After the timeout the other kind gives way no longer. Only one kind is recorded as waiting.
        setWaiting(JournalType.FE_META, 3600_000L);
        Assertions.assertNull(runRound(starMgrController, 100));
        assertEquals(List.of("follower1", "follower2"), requests);
        assertEquals(JournalType.FE_META, waitingKind());
        // And the leader sends this kind to the first node, busy or not.
        assertEquals("follower1", runRound(controller, 100));
        assertEquals(List.of("follower1 ignoreNodeBusy"), requests);
        Assertions.assertNull(waitingKind());
    }

    @Test
    public void testWaitStaysOverUntilANodeTakesTheCheckpoint() throws Exception {
        prepareRounds();
        setWaiting(JournalType.FE_META, 3600_000L);
        allFollowersAnswer(TStatusCode.CANCELLED);
        leader.setAlive(false);

        // A round that ignores busy nodes cannot tell whether one is busy, and keeps the record.
        Assertions.assertNull(runRound(controller, 100));
        assertEquals(List.of("follower1 ignoreNodeBusy", "follower2 ignoreNodeBusy"), requests);
        assertEquals(JournalType.FE_META, waitingKind());
    }

    @Test
    public void testClockSetBack() throws Exception {
        prepareRounds();
        // The record is from the future, so the wait cannot be measured. Neither kind is held up by it.
        setWaiting(JournalType.FE_META, -3600_000L);

        assertEquals("follower1", runRound(starMgrController, 100));
        assertEquals(List.of("follower1"), requests);
        assertEquals("follower1", runRound(controller, 100));
        assertEquals(List.of("follower1 ignoreNodeBusy"), requests);
        Assertions.assertNull(waitingKind());
    }

    @Test
    public void testLimitTurnedOff() throws Exception {
        prepareRounds();
        Config.checkpoint_busy_wait_timeout_seconds = 0;
        setWaiting(JournalType.STAR_MGR, 10_000L);
        answers.put("follower1", TStatusCode.RESOURCE_BUSY);

        // Neither kind gives way or waits: the first node takes the checkpoint even if it is busy.
        assertEquals("follower1", runRound(controller, 100));
        assertEquals(List.of("follower1 ignoreNodeBusy"), requests);
        assertEquals("follower1", runRound(starMgrController, 100));
        assertEquals(List.of("follower1 ignoreNodeBusy"), requests);
        Assertions.assertNull(waitingKind());
    }

    @Test
    public void testOverdueByJournalCount() throws Exception {
        prepareRounds();
        allFollowersAnswer(TStatusCode.RESOURCE_BUSY);

        // The first round without a worker has 60000 journals that no image covers. The checkpoint is overdue
        // once there are twice as many.
        Assertions.assertNull(runRound(controller, 60000));
        Assertions.assertNull(runRound(controller, 119999));
        assertEquals(List.of("follower1", "follower2"), requests);
        assertEquals("follower1", runRound(controller, 120000));
        assertEquals(List.of("follower1 ignoreNodeBusy"), requests);
        Assertions.assertNull(waitingKind());

        // A round that found a worker ends the count.
        Assertions.assertNull(runRound(controller, 130000));
        assertEquals(List.of("follower1", "follower2"), requests);
    }

    @Test
    public void testNotOverdueBelowTwiceTheRollNum() throws Exception {
        prepareRounds();
        allFollowersAnswer(TStatusCode.RESOURCE_BUSY);

        // Few journals in the first round, as when the leader has just started. Many times more are not enough
        // as long as they are fewer than twice edit_log_roll_num.
        Assertions.assertNull(runRound(controller, 10));
        Assertions.assertNull(runRound(controller, 99999));
        assertEquals(List.of("follower1", "follower2"), requests);
        assertEquals("follower1", runRound(controller, 100000));
        assertEquals(List.of("follower1 ignoreNodeBusy"), requests);
    }

    @Test
    public void testOverdueByJournalBytes() throws Exception {
        prepareRounds();
        // The edit log keeps 100 journals of 100 bytes each.
        MetricRepo.initializeEditLogRetained(JournalType.FE_META, 1L, 100L);
        MetricRepo.recordEditLogBatch(JournalType.FE_META, 100L, 1L, 100L);
        allFollowersAnswer(TStatusCode.RESOURCE_BUSY);
        Assertions.assertNull(runRound(controller, 10));

        // 40 journals are about 4000 bytes, which is not twice edit_log_roll_bytes yet.
        Config.edit_log_roll_bytes = 2001;
        Assertions.assertNull(runRound(controller, 40));
        assertEquals(List.of("follower1", "follower2"), requests);

        Config.edit_log_roll_bytes = 2000;
        assertEquals("follower1", runRound(controller, 40));
        assertEquals(List.of("follower1 ignoreNodeBusy"), requests);
    }

    @Test
    public void testOverdueCheckpointDoesNotGiveWay() throws Exception {
        prepareRounds();
        setWaiting(JournalType.STAR_MGR, 10_000L);

        Assertions.assertNull(runRound(controller, 60000));
        assertTrue(requests.isEmpty());

        // The rounds in which it gave way count as rounds without a worker.
        assertEquals("follower1", runRound(controller, 120000));
        assertEquals(List.of("follower1 ignoreNodeBusy"), requests);
        assertEquals(JournalType.STAR_MGR, waitingKind());
    }

    @Test
    public void testOnStoppedForgetsTheWait() throws Exception {
        prepareRounds();
        allFollowersAnswer(TStatusCode.RESOURCE_BUSY);
        Assertions.assertNull(runRound(controller, 60000));
        assertEquals(JournalType.FE_META, waitingKind());

        // The record of the other kind is not this controller's to clear.
        starMgrController.onStopped();
        assertEquals(JournalType.FE_META, waitingKind());
        controller.onStopped();
        Assertions.assertNull(waitingKind());

        // The next leader term starts its own count of journals.
        Assertions.assertNull(runRound(controller, 120000));
        assertEquals(List.of("follower1", "follower2"), requests);
    }

    // Runs a checkpoint as the job of the cluster snapshot does, from a thread that holds the exclusive lock, and
    // returns the node that takes it, or null if no node does. The automated job sends both of its checkpoints
    // without needClusterSnapshotInfo; the other jobs send the GlobalStateMgr one with it.
    private String runClusterSnapshotJobCheckpoint(CheckpointController jobController, long journalCount,
                                                   boolean needClusterSnapshotInfo) {
        requests.clear();
        jobController.lastFailedTime.clear();
        CheckpointController.exclusiveLock();
        try {
            return jobController.runCheckpointControllerWithIds(0, journalCount, needClusterSnapshotInfo).second;
        } finally {
            CheckpointController.exclusiveUnlock();
        }
    }

    @Test
    public void testClusterSnapshotCheckpointDoesNotGiveWay() throws Exception {
        prepareRounds();
        setWaiting(JournalType.STAR_MGR, 10_000L);

        // A round of the daemon gives way to the StarMgr checkpoint that waits.
        Assertions.assertNull(runRound(controller, 100));
        assertTrue(requests.isEmpty());

        // A checkpoint of the job does not, or the job would fail.
        assertEquals("follower1", runClusterSnapshotJobCheckpoint(controller, 100, false));
        assertEquals(List.of("follower1"), requests);
        assertEquals(JournalType.STAR_MGR, waitingKind());

        assertEquals("leader", runClusterSnapshotJobCheckpoint(controller, 100, true));
        Assertions.assertNotNull(pendingCheckpoint(leaderWorker));
        assertEquals(JournalType.STAR_MGR, waitingKind());
    }

    @Test
    public void testClusterSnapshotStarMgrCheckpointDoesNotGiveWay() throws Exception {
        prepareRounds();
        setWaiting(JournalType.FE_META, 10_000L);

        Assertions.assertNull(runRound(starMgrController, 100));
        assertTrue(requests.isEmpty());

        assertEquals("follower1", runClusterSnapshotJobCheckpoint(starMgrController, 100, false));
        assertEquals(List.of("follower1"), requests);
        assertEquals(JournalType.FE_META, waitingKind());
    }

    @Test
    public void testRefusedClusterSnapshotCheckpointDoesNotWait() throws Exception {
        prepareRounds();
        allFollowersAnswer(TStatusCode.RESOURCE_BUSY);
        newWorker(new StarMgrCheckpointWorker(workerJournal)).setNextCheckpoint(0, 100, false, false);

        // The job of the cluster snapshot fails and does not retry, so its checkpoint is not recorded as waiting,
        // and is not the first round of a count of journals, whether the leader or another node refuses it.
        Assertions.assertNull(runClusterSnapshotJobCheckpoint(controller, 60000, true));
        assertTrue(requests.isEmpty());
        Assertions.assertNull(runClusterSnapshotJobCheckpoint(controller, 60000, false));
        assertEquals(List.of("follower1", "follower2"), requests);

        Assertions.assertNull(pendingCheckpoint(leaderWorker));
        Assertions.assertNull(waitingKind());
        long journalCountAtFirstTry = Deencapsulation.getField(controller, "journalCountAtFirstTry");
        assertEquals(-1L, journalCountAtFirstTry);

        // A round of the daemon that is refused in the same way waits.
        Assertions.assertNull(runRound(controller, 60000));
        assertEquals(JournalType.FE_META, waitingKind());
    }
}
