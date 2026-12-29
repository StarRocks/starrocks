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
package com.starrocks.journal;

import com.starrocks.common.Config;
import com.starrocks.ha.BDBHA;
import com.starrocks.leader.CheckpointController;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.service.FrontendServiceImpl;
import com.starrocks.staros.StarMgrServer;
import com.starrocks.thrift.TStartCheckpointRequest;
import com.starrocks.thrift.TStatusCode;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.File;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class CheckpointWorkerTest {
    private static final long EPOCH = 10L;

    private final List<File> tmpDirs = new ArrayList<>();

    // What a TestWorker does as its checkpoint.
    private interface Checkpoint {
        void run() throws Exception;
    }

    // A worker of one kind of checkpoint, whose checkpoint is what the test puts in "checkpoint". The node is the
    // leader, so the worker reports the result to "controller" and sends no RPC.
    private static class TestWorker extends CheckpointWorker {
        private final boolean belongToGlobalStateMgr;
        private final GlobalStateMgr globalStateMgr = mock(GlobalStateMgr.class, Mockito.RETURNS_DEEP_STUBS);
        private final CheckpointController controller = mock(CheckpointController.class);
        private Checkpoint checkpoint = () -> { };
        private int checkpointCount = 0;

        TestWorker(String name, boolean belongToGlobalStateMgr) {
            super(name, journalWithEveryId());
            this.belongToGlobalStateMgr = belongToGlobalStateMgr;
            when(globalStateMgr.getEpoch()).thenReturn(EPOCH);
            when(globalStateMgr.isLeader()).thenReturn(true);
            when(globalStateMgr.getNodeMgr().getNodeName()).thenReturn("node");
            init();
        }

        private static Journal journalWithEveryId() {
            Journal journal = mock(Journal.class);
            when(journal.getMaxJournalId()).thenReturn(Long.MAX_VALUE);
            return journal;
        }

        @Override
        protected void init() {
            this.servingGlobalState = globalStateMgr;
        }

        @Override
        protected boolean preCheckParamValid(long epoch, long journalId) {
            return true;
        }

        @Override
        void doCheckpoint(long epoch, long journalId, boolean needClusterSnapshotInfo) throws Exception {
            checkpointCount++;
            checkpoint.run();
        }

        @Override
        CheckpointController getCheckpointController() {
            return controller;
        }

        @Override
        boolean isBelongToGlobalStateMgr() {
            return belongToGlobalStateMgr;
        }
    }

    private TestWorker globalStateWorker;
    private TestWorker starMgrWorker;

    @BeforeEach
    public void setUp() throws Exception {
        freeNode();
        globalStateWorker = new TestWorker("global-state-worker", true);
        starMgrWorker = new TestWorker("star-mgr-worker", false);
    }

    // The workers that hold the node are static, and outlive a test.
    private static void freeNode() throws Exception {
        Field busyWorkers = CheckpointWorker.class.getDeclaredField("BUSY_WORKERS");
        busyWorkers.setAccessible(true);
        ((Set<?>) busyWorkers.get(null)).clear();
    }

    private static void assertNodeBusy(CheckpointWorker worker) {
        CheckpointException e = Assertions.assertThrows(CheckpointException.class,
                () -> worker.setNextCheckpoint(EPOCH, 1000, false, false));
        Assertions.assertTrue(e.isNodeBusy(), e.getMessage());
    }

    private void createImageDirs() throws Exception {
        createImageFile();
        new File(Config.meta_dir + "/image" + StarMgrServer.IMAGE_SUBDIR).mkdirs();
    }

    public void createImageFile() throws Exception {
        File metaDir = Files.createTempDirectory(Paths.get("."), "CheckpointWorkerTest").toFile();
        tmpDirs.add(metaDir);
        Config.meta_dir = metaDir.getAbsolutePath();
        new File(Config.meta_dir + "/image/v2/").mkdirs();

        Files.createFile(Path.of(Config.meta_dir, "image", "v2", "image.1000"));
    }

    @AfterEach
    public void cleanup() throws Exception {
        freeNode();
        for (File tmpDir : tmpDirs) {
            FileUtils.deleteDirectory(tmpDir);
        }
    }

    @Test
    public void testPreCheckParamValid() throws Exception {
        BDBHA bdbha = mock(BDBHA.class);
        when(bdbha.getLatestEpoch()).thenReturn(10L);
        GlobalStateMgr.getServingState().setHaProtocol(bdbha);

        createImageFile();

        Assertions.assertTrue(new File(Config.meta_dir + "/image/v2/image.1000").exists());

        CheckpointWorker worker = new GlobalStateCheckpointWorker(null);
        worker.init();
        Assertions.assertFalse(worker.preCheckParamValid(9, 999));
        Assertions.assertFalse(worker.preCheckParamValid(9, 1000));
        Assertions.assertFalse(worker.preCheckParamValid(9, 1001));
    }

    @Test
    public void testNodeRefusesTheOtherKindOfCheckpoint() throws Exception {
        globalStateWorker.setNextCheckpoint(EPOCH, 100, false, false);

        assertNodeBusy(starMgrWorker);
        // A later checkpoint of the same kind replaces the pending one, as it always did.
        globalStateWorker.setNextCheckpoint(EPOCH, 101, false, false);
        assertNodeBusy(starMgrWorker);
    }

    @Test
    public void testInvalidRequestDoesNotTakeTheNode() throws Exception {
        CheckpointException e = Assertions.assertThrows(CheckpointException.class,
                () -> globalStateWorker.setNextCheckpoint(EPOCH + 1, 100, false, false));
        Assertions.assertFalse(e.isNodeBusy());

        starMgrWorker.setNextCheckpoint(EPOCH, 200, false, false);
    }

    @Test
    public void testNodeIsFreeWhenTheCheckpointIsReported() throws Exception {
        createImageDirs();
        globalStateWorker.setNextCheckpoint(EPOCH, 100, false, false);
        globalStateWorker.checkpoint = () -> assertNodeBusy(starMgrWorker);
        // The leader may send the other kind of checkpoint as soon as it hears of the result.
        AtomicBoolean freeWhenReported = new AtomicBoolean(false);
        Mockito.doAnswer(invocation -> {
            starMgrWorker.setNextCheckpoint(EPOCH, 200, false, false);
            freeWhenReported.set(true);
            return null;
        }).when(globalStateWorker.controller).finishCheckpoint(Mockito.anyLong(), Mockito.any(), Mockito.any());

        globalStateWorker.runAfterCatalogReady();

        Assertions.assertEquals(1, globalStateWorker.checkpointCount);
        Mockito.verify(globalStateWorker.controller).finishCheckpoint(Mockito.eq(100L), Mockito.eq("node"), Mockito.any());
        Assertions.assertTrue(freeWhenReported.get());
        // The node now belongs to the other kind.
        assertNodeBusy(globalStateWorker);
    }

    @Test
    public void testNodeIsFreeWhenTheCheckpointFails() throws Exception {
        globalStateWorker.setNextCheckpoint(EPOCH, 100, false, false);
        globalStateWorker.checkpoint = () -> {
            throw new Exception("checkpoint failed");
        };
        globalStateWorker.runAfterCatalogReady();

        Mockito.verify(globalStateWorker.controller).cancelCheckpoint("node", "checkpoint failed");
        starMgrWorker.setNextCheckpoint(EPOCH, 200, false, false);

        // An Error is not reported to the leader, and still frees the node.
        starMgrWorker.checkpoint = () -> {
            throw new OutOfMemoryError("checkpoint failed");
        };
        Assertions.assertThrows(OutOfMemoryError.class, () -> starMgrWorker.runAfterCatalogReady());

        Mockito.verifyNoInteractions(starMgrWorker.controller);
        globalStateWorker.setNextCheckpoint(EPOCH, 101, false, false);
    }

    @Test
    public void testNodeStaysBusyWhileACheckpointIsPending() throws Exception {
        createImageDirs();
        globalStateWorker.setNextCheckpoint(EPOCH, 100, false, false);
        // The leader sends the next checkpoint of this kind while the worker does the first one.
        globalStateWorker.checkpoint = () -> globalStateWorker.setNextCheckpoint(EPOCH, 101, false, false);
        globalStateWorker.runAfterCatalogReady();

        assertNodeBusy(starMgrWorker);

        globalStateWorker.checkpoint = () -> { };
        globalStateWorker.runAfterCatalogReady();

        Assertions.assertEquals(2, globalStateWorker.checkpointCount);
        starMgrWorker.setNextCheckpoint(EPOCH, 200, false, false);
    }

    @Test
    public void testIdleRoundDoesNotFreeTheNode() throws Exception {
        globalStateWorker.setNextCheckpoint(EPOCH, 100, false, false);

        // The other worker has nothing to do in its round, and must leave the node to the one that holds it.
        starMgrWorker.runAfterCatalogReady();

        Assertions.assertEquals(0, starMgrWorker.checkpointCount);
        assertNodeBusy(starMgrWorker);
    }

    @Test
    public void testIgnoreNodeBusyTakesTheCheckpoint() throws Exception {
        createImageDirs();
        globalStateWorker.setNextCheckpoint(EPOCH, 100, false, false);

        starMgrWorker.setNextCheckpoint(EPOCH, 200, false, true);

        // Both workers hold the node now. The first one still does its checkpoint, and the node is not free when it
        // ends, because the second one has not done its checkpoint yet.
        assertNodeBusy(globalStateWorker);
        globalStateWorker.runAfterCatalogReady();
        Assertions.assertEquals(1, globalStateWorker.checkpointCount);
        assertNodeBusy(globalStateWorker);

        starMgrWorker.runAfterCatalogReady();
        Assertions.assertEquals(1, starMgrWorker.checkpointCount);
        globalStateWorker.setNextCheckpoint(EPOCH, 101, false, false);
    }

    @Test
    public void testNodeStaysBusyUntilBothWorkersAreDone() throws Exception {
        createImageDirs();
        globalStateWorker.setNextCheckpoint(EPOCH, 100, false, false);
        starMgrWorker.setNextCheckpoint(EPOCH, 200, false, true);

        // The worker that took its checkpoint with ignoreNodeBusy ends first. The node is not free, because the
        // first worker has not done its checkpoint yet.
        starMgrWorker.runAfterCatalogReady();
        Assertions.assertEquals(1, starMgrWorker.checkpointCount);
        assertNodeBusy(starMgrWorker);

        globalStateWorker.runAfterCatalogReady();
        Assertions.assertEquals(1, globalStateWorker.checkpointCount);
        starMgrWorker.setNextCheckpoint(EPOCH, 201, false, false);
    }

    @Test
    public void testStartCheckpointRpc() throws Exception {
        GlobalStateMgr globalStateMgr = mock(GlobalStateMgr.class);
        when(globalStateMgr.getCheckpointWorker()).thenReturn(globalStateWorker);
        StarMgrServer starMgrServer = mock(StarMgrServer.class);
        when(starMgrServer.getCheckpointWorker()).thenReturn(starMgrWorker);
        FrontendServiceImpl service = new FrontendServiceImpl(null);

        try (MockedStatic<GlobalStateMgr> globalStateMgrStatic =
                        Mockito.mockStatic(GlobalStateMgr.class, Mockito.CALLS_REAL_METHODS);
                MockedStatic<StarMgrServer> starMgrServerStatic =
                        Mockito.mockStatic(StarMgrServer.class, Mockito.CALLS_REAL_METHODS)) {
            globalStateMgrStatic.when(GlobalStateMgr::getCurrentState).thenReturn(globalStateMgr);
            starMgrServerStatic.when(StarMgrServer::getCurrentState).thenReturn(starMgrServer);

            TStartCheckpointRequest request = new TStartCheckpointRequest();
            request.setEpoch(EPOCH);
            request.setJournal_id(100);
            request.setIs_global_state_mgr(true);
            Assertions.assertEquals(TStatusCode.OK, service.startCheckpoint(request).getStatus().getStatus_code());

            // The leader tells a busy node from one that cannot take the checkpoint for another reason.
            request.setIs_global_state_mgr(false);
            Assertions.assertEquals(TStatusCode.RESOURCE_BUSY,
                    service.startCheckpoint(request).getStatus().getStatus_code());
            request.setEpoch(EPOCH + 1);
            Assertions.assertEquals(TStatusCode.CANCELLED,
                    service.startCheckpoint(request).getStatus().getStatus_code());

            request.setEpoch(EPOCH);
            request.setIgnore_node_busy(true);
            Assertions.assertEquals(TStatusCode.OK, service.startCheckpoint(request).getStatus().getStatus_code());
            assertNodeBusy(globalStateWorker);
        }
    }
}
