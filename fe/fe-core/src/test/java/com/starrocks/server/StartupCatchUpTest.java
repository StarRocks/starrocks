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

package com.starrocks.server;

import com.starrocks.common.Config;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.journal.JournalException;
import com.starrocks.staros.StarMgrServer;
import com.starrocks.utframe.MockJournal;
import mockit.Mock;
import mockit.MockUp;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A restarted follower or observer must not open its service ports with the metadata of its image: it first has to
 * replay what the leader has committed since then.
 */
public class StartupCatchUpTest {
    /** The journal of a node that has joined a leader. */
    private static class ReplicaJournal extends MockJournal {
        private final CountDownLatch idIsRead = new CountDownLatch(1);
        private volatile boolean received = false;
        private volatile long committedId = 90L;
        private volatile boolean lookupFails = false;

        @Override
        public boolean hasReceivedLeaderJournals() {
            return received;
        }

        @Override
        public long getLastCommittedJournalId() throws JournalException {
            if (lookupFails) {
                throw new JournalException("injected by the test");
            }
            long id = committedId;
            idIsRead.countDown();
            return id;
        }
    }

    private String savedMetaDir;
    private String savedPluginDir;
    private String testMetaDir;
    private String testPluginDir;

    private final ReplicaJournal journal = new ReplicaJournal();
    private GlobalStateMgr globalStateMgr;
    private AtomicLong replayedId;

    /** A follower has loaded its image, which ends at journal 90. The last timestamp in it is 5 seconds old. */
    @BeforeEach
    public void setUp() throws Exception {
        testMetaDir = UUID.randomUUID().toString();
        testPluginDir = UUID.randomUUID().toString();
        savedMetaDir = Config.meta_dir;
        savedPluginDir = Config.plugin_dir;
        Config.meta_dir = testMetaDir;
        Config.plugin_dir = testPluginDir;

        globalStateMgr = new GlobalStateMgr(new NodeMgr());
        globalStateMgr.setJournal(journal);
        globalStateMgr.setFrontendNodeType(FrontendNodeType.FOLLOWER);
        Field field = GlobalStateMgr.class.getDeclaredField("replayedJournalId");
        field.setAccessible(true);
        replayedId = (AtomicLong) field.get(globalStateMgr);
        replayedId.set(90L);

        globalStateMgr.setSynchronizedTime(System.currentTimeMillis() - 5000L);
        new GlobalStateMgr.MetaFreshnessChecker(globalStateMgr, globalStateMgr.getMetaReplayProgress()).evaluate();
        assertTrue(globalStateMgr.isReady(), "5 seconds are far below meta_delay_toleration_second");
    }

    @AfterEach
    public void tearDown() {
        FileUtils.deleteQuietly(new File(testMetaDir));
        FileUtils.deleteQuietly(new File(testPluginDir));
        Config.meta_dir = savedMetaDir;
        Config.plugin_dir = savedPluginDir;
        Config.enable_wait_for_leader_journal_on_startup = true;
    }

    private Future<?> startUp(ExecutorService executor) {
        return executor.submit(() -> {
            globalStateMgr.waitForReady();
            return null;
        });
    }

    @Test
    public void testWaitsForWhatTheLeaderHadCommitted() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> startup = startUp(executor);

            // All it has received so far is replayed, but there is more to come.
            assertThrows(TimeoutException.class, () -> startup.get(200, TimeUnit.MILLISECONDS),
                    "opens its ports with the metadata of its image");

            journal.committedId = 100L;
            replayedId.set(99L);
            journal.received = true;
            assertTrue(journal.idIsRead.await(30, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> startup.get(200, TimeUnit.MILLISECONDS),
                    "opens its ports before it has replayed what it has received");

            // The leader goes on writing. That must not hold up the start.
            journal.committedId = 200L;
            replayedId.set(100L);
            startup.get(30, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testDoesNotWaitWhenSwitchedOff() throws Exception {
        Config.enable_wait_for_leader_journal_on_startup = false;
        globalStateMgr.setJournal(new MockJournal() {
            @Override
            public boolean hasReceivedLeaderJournals() {
                throw new IllegalStateException("the switch must also help when this does not work");
            }
        });
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            startUp(executor).get(30, TimeUnit.SECONDS);
            assertEquals("", globalStateMgr.describeCatchUp());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testWaitsForStarMgrInSharedDataMode() {
        AtomicLong committedStarMgrId = new AtomicLong(20L);
        AtomicLong replayedStarMgrId = new AtomicLong(10L);
        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return true;
            }
        };
        new MockUp<StarMgrServer>() {
            @Mock
            public long getLastCommittedJournalId() {
                return committedStarMgrId.get();
            }

            @Mock
            public long getReplayId() {
                return replayedStarMgrId.get();
            }
        };

        journal.received = true;
        assertFalse(globalStateMgr.hasCaughtUp(), "StarMgr has not replayed what is in its local journal");
        assertEquals(". before it serves, it has to replay up to journal 90 and StarMgr journal 20. "
                + "replayed so far: journal 90 and StarMgr journal 10", globalStateMgr.describeCatchUp());

        committedStarMgrId.set(30L);
        replayedStarMgrId.set(19L);
        assertFalse(globalStateMgr.hasCaughtUp());
        replayedStarMgrId.set(20L);
        assertTrue(globalStateMgr.hasCaughtUp());
    }

    @Test
    public void testLookupOfTheLastCommittedJournalFails() {
        journal.received = true;
        journal.lookupFails = true;
        assertFalse(globalStateMgr.hasCaughtUp(), "opens its ports without knowing how far it has to replay");

        journal.lookupFails = false;
        assertTrue(globalStateMgr.hasCaughtUp());
    }

    @Test
    public void testLeaderIsLostWhileCatchingUp() {
        globalStateMgr.setFrontendNodeType(FrontendNodeType.UNKNOWN);
        assertFalse(globalStateMgr.hasCaughtUp());

        // It can go on without a leader if it had received everything.
        journal.received = true;
        assertTrue(globalStateMgr.hasCaughtUp());
    }

    @Test
    public void testElectedWhileCatchingUp() {
        assertFalse(globalStateMgr.hasCaughtUp());

        // It has replayed every journal when it is the leader.
        globalStateMgr.setFrontendNodeType(FrontendNodeType.LEADER);
        assertTrue(globalStateMgr.hasCaughtUp());
        assertEquals("", globalStateMgr.describeCatchUp());
    }
}
