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
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.journal.CheckpointException;
import com.starrocks.journal.CheckpointWorker;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LeaderLease;
import com.starrocks.server.NodeMgr;
import com.starrocks.system.Frontend;
import com.starrocks.system.FrontendHbResponse;
import com.starrocks.utframe.MockJournal;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class CheckpointJournalCleanupTest {
    private static final String HOST = "127.0.0.1";
    private final int oldPort = Config.http_port;
    private final long oldTimeout = Config.checkpoint_timeout_seconds;
    private HttpServer server;
    private final AtomicInteger pushes = new AtomicInteger();
    private final AtomicInteger reads = new AtomicInteger();
    private volatile int pushStatus = 200;
    private volatile int readStatus = 200;
    private volatile List<String> headers = List.of("120");
    private MockedStatic<GlobalStateMgr> globalState;
    private volatile LeaderLease lease = new LeaderLease(1L, 1L);
    private volatile Runnable onRead = () -> {};

    private final List<Long> deleteBounds = new ArrayList<>();
    private final CheckpointController controller = new CheckpointController("test", new MockJournal() {
        @Override
        public void deleteJournals(long exclusiveUpperBound) {
            deleteBounds.add(exclusiveUpperBound);
        }
    }, "");

    // Complete the local worker synchronously after selection, before the controller polls its result queue.
    private long version;
    private final NodeMgr nodes = new NodeMgr() {
        @Override
        public Frontend getFeByName(String name) {
            if ("self".equals(name)) {
                try {
                    controller.finishCheckpoint(version, name, null);
                } catch (CheckpointException e) {
                    throw new AssertionError(e);
                }
            }
            return super.getFeByName(name);
        }
    };

    @BeforeEach
    public void setUp() throws IOException {
        Config.checkpoint_timeout_seconds = 2;
        nodes.setMySelf(addNode("self", FrontendNodeType.LEADER));
        addNode("peer", FrontendNodeType.FOLLOWER);
        globalState = Mockito.mockStatic(GlobalStateMgr.class, Mockito.CALLS_REAL_METHODS);
        GlobalStateMgr state = Mockito.mock(GlobalStateMgr.class);
        globalState.when(GlobalStateMgr::getServingState).thenReturn(state);
        globalState.when(GlobalStateMgr::getCurrentState).thenReturn(state);
        Mockito.when(state.getNodeMgr()).thenReturn(nodes);
        CheckpointWorker worker = Mockito.mock(CheckpointWorker.class);
        Mockito.when(state.getCheckpointWorker()).thenReturn(worker);
        Mockito.when(state.captureLeaderLease()).thenAnswer(call -> lease);
        Mockito.when(state.isLeaderLeaseValid(Mockito.any())).thenAnswer(call -> lease.equals(call.getArgument(0)));

        server = HttpServer.create(new InetSocketAddress(HOST, 0), 0);
        server.createContext("/put", exchange -> {
            pushes.incrementAndGet();
            exchange.sendResponseHeaders(pushStatus, -1);
            exchange.close();
        });
        server.createContext("/journal_id", exchange -> {
            reads.incrementAndGet();
            onRead.run();
            if (readStatus < 0) {
                exchange.close();
                return;
            }
            for (String id : headers) {
                exchange.getResponseHeaders().add("id", id);
            }
            exchange.sendResponseHeaders(readStatus, -1);
            exchange.close();
        });
        server.start();
        Config.http_port = server.getAddress().getPort();
    }

    @AfterEach
    public void tearDown() {
        Config.http_port = oldPort;
        Config.checkpoint_timeout_seconds = oldTimeout;
        if (globalState != null) {
            globalState.close();
        }
        if (server != null) {
            server.stop(0);
        }
    }

    private Frontend addNode(String name, FrontendNodeType role) {
        Frontend node = new Frontend(role, name, HOST, 9010);
        node.setAlive(true);
        nodes.getFrontends().put(name, node);
        return node;
    }

    private void create(long id) {
        long previous = version;
        version = id;
        assertTrue(controller.runCheckpointControllerWithIds(previous, version, true).first);
    }

    private void tick() {
        controller.runCheckpointControllerWithIds(version, version, false);
    }

    @Test
    public void missingHeaderDefersCleanupUntilNextTickWithoutRepushingImage() {
        headers = List.of();
        create(100);
        assertTrue(deleteBounds.isEmpty());

        headers = List.of("120");
        tick();
        tick();
        assertEquals(List.of(101L), deleteBounds);
        assertEquals(1, pushes.get());
        assertEquals(2, reads.get());
    }

    @Test
    public void malformedOrAmbiguousRepliesNeverAuthorizeDeletion() {
        readStatus = 503;
        create(100);
        assertTrue(deleteBounds.isEmpty());
        readStatus = 200;
        for (String id : List.of("", "oops", "-1", "+1", "9223372036854775808")) {
            headers = List.of(id);
            tick();
            assertTrue(deleteBounds.isEmpty(), id);
        }
        headers = List.of("20", "110");
        tick();
        assertTrue(deleteBounds.isEmpty());

        headers = List.of("100");
        tick();
        assertEquals(List.of(101L), deleteBounds);
    }

    @Test
    public void failedPushAndTransportErrorRequireSeparateRetries() {
        pushStatus = 204;
        create(100);
        assertTrue(deleteBounds.isEmpty());
        assertEquals(0, reads.get());

        pushStatus = 200;
        readStatus = -1;
        tick();
        assertTrue(deleteBounds.isEmpty());

        readStatus = 200;
        tick();
        assertEquals(List.of(101L), deleteBounds);
        assertEquals(2, pushes.get());
    }

    @Test
    public void slowestPeerBoundsCleanupAndIsRechecked() {
        addNode("observer", FrontendNodeType.OBSERVER);
        onRead = () -> headers = List.of(reads.get() == 2 || reads.get() == 4 ? "42" : "130");
        create(100);
        assertEquals(List.of(43L), deleteBounds);
        tick();
        assertEquals(List.of(43L), deleteBounds);
        tick();
        assertEquals(List.of(43L, 101L), deleteBounds);
        assertEquals(2, pushes.get());
    }

    @Test
    public void peerJoiningDuringReadMustReceiveImageBeforeCleanup() {
        onRead = () -> addNode("observer", FrontendNodeType.OBSERVER);
        create(100);
        assertTrue(deleteBounds.isEmpty());
        onRead = () -> {};
        pushStatus = 503;
        tick();
        assertTrue(deleteBounds.isEmpty());
        pushStatus = 200;
        tick();
        assertEquals(List.of(101L), deleteBounds);
        assertTrue(pushes.get() >= 3);
    }

    @Test
    public void newImageCannotReuseEarlierAcknowledgments() {
        headers = List.of();
        create(100);
        pushStatus = 503;
        headers = List.of("250");
        create(200);
        assertTrue(deleteBounds.isEmpty());
        pushStatus = 200;
        tick();
        assertEquals(List.of(201L), deleteBounds);
        assertEquals(3, pushes.get());
    }

    @Test
    public void restartedPeerMustAcknowledgeAgainBeforeCleanup() {
        headers = List.of("0");
        create(100);
        assertTrue(deleteBounds.isEmpty());
        FrontendHbResponse heartbeat = new FrontendHbResponse("peer", 9030, 9020, 120, 456, 123, "", 0, 1, "");
        nodes.getFeByName("peer").handleHbResponse(heartbeat, false);
        pushStatus = 503;
        headers = List.of("120");
        tick();
        assertTrue(deleteBounds.isEmpty());
        assertEquals(1, reads.get());
        pushStatus = 200;
        tick();
        assertEquals(List.of(101L), deleteBounds);
        assertEquals(3, pushes.get());
    }

    @Test
    public void staleLeaderCannotReusePendingCleanup() {
        headers = List.of();
        create(100);
        // A same-node re-election can change just the generation.
        lease = new LeaderLease(1L, 2L);
        headers = List.of("120");
        tick();
        assertTrue(deleteBounds.isEmpty());

        onRead = () -> lease = new LeaderLease(1L, 3L);
        create(110);
        assertTrue(deleteBounds.isEmpty());
    }

    @Test
    public void stoppingDiscardsPendingPush() {
        pushStatus = 503;
        create(100);
        controller.onStopped();
        pushStatus = 200;
        tick();
        assertTrue(deleteBounds.isEmpty());
        assertEquals(1, pushes.get());
    }

    @Test
    public void stoppingDiscardsPendingImage() {
        headers = List.of();
        create(100);
        controller.onStopped();
        headers = List.of("120");
        tick();
        assertTrue(deleteBounds.isEmpty());
        assertEquals(1, reads.get());
    }

    @Test
    public void preexistingImageAloneCannotTriggerDeletion() {
        version = 100;
        tick();
        assertTrue(deleteBounds.isEmpty());
        assertEquals(0, reads.get());

        nodes.getFrontends().remove("peer");
        create(110);
        assertEquals(List.of(111L), deleteBounds);
    }
}
