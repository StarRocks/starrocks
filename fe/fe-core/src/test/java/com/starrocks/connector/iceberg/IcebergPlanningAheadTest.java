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

package com.starrocks.connector.iceberg;

import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.RemoteFileInfoSource;
import com.starrocks.qe.ConnectContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class IcebergPlanningAheadTest {
    private final ExecutorService pool = Executors.newSingleThreadExecutor();

    @AfterEach
    public void tearDown() {
        pool.shutdownNow();
        ConnectContext.remove();
    }

    // records the threads that pulled it; the first pull can be held until released
    private static class RecordingSource implements RemoteFileInfoSource {
        final List<Thread> pullThreads = new ArrayList<>();
        final AtomicReference<ConnectContext> pullContext = new AtomicReference<>();
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger pulls = new AtomicInteger();
        RuntimeException failure;

        @Override
        public RemoteFileInfo getOutput() {
            return null;
        }

        @Override
        public synchronized boolean hasMoreOutput() {
            pullThreads.add(Thread.currentThread());
            pullContext.set(ConnectContext.get());
            if (pulls.incrementAndGet() == 1) {
                started.countDown();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                if (failure != null) {
                    throw failure;
                }
            }
            return true;
        }
    }

    @Test
    public void testFirstPullRunsAheadWithTheQueryContext() throws Exception {
        ConnectContext context = new ConnectContext();
        ConnectContext.set(context);
        RecordingSource source = new RecordingSource();

        IcebergPlanningAhead ahead = IcebergPlanningAhead.start(source, pool);
        Assertions.assertNotNull(ahead);
        // wait until the pool runs the pull; earlier, await() takes the task back and nothing runs ahead
        Assertions.assertTrue(source.started.await(10, TimeUnit.SECONDS));
        source.release.countDown();
        ahead.await();

        Assertions.assertEquals(1, source.pulls.get());
        Assertions.assertNotSame(Thread.currentThread(), source.pullThreads.get(0));
        Assertions.assertSame(context, source.pullContext.get());
        // the pool thread does not keep the query context
        Assertions.assertNull(pool.submit(ConnectContext::get).get());
    }

    @Test
    public void testAwaitTakesBackATaskThePoolHasNotStarted() throws Exception {
        CountDownLatch blockPool = new CountDownLatch(1);
        pool.execute(() -> {
            try {
                blockPool.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        RecordingSource source = new RecordingSource();
        source.release.countDown();

        IcebergPlanningAhead ahead = IcebergPlanningAhead.start(source, pool);
        // returns at once although the pool is busy: the owner pulls the source itself
        ahead.await();
        blockPool.countDown();
        pool.shutdown();
        Assertions.assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));

        Assertions.assertEquals(0, source.pulls.get(), "the taken-back task never pulls the source");
    }

    // The query thread and a cleanup can both wait for a task the pool has not started: the first takes it back,
    // the second must not wait for a pull that will never run.
    @Test
    public void testTwoWaitersOfATaskThePoolHasNotStarted() throws Exception {
        CountDownLatch blockPool = new CountDownLatch(1);
        pool.execute(() -> {
            try {
                blockPool.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        RecordingSource source = new RecordingSource();
        source.release.countDown();
        IcebergPlanningAhead ahead = IcebergPlanningAhead.start(source, pool);

        ahead.await();
        ExecutorService second = Executors.newSingleThreadExecutor();
        try {
            second.submit(ahead::await).get(10, TimeUnit.SECONDS);
        } finally {
            second.shutdownNow();
        }
        blockPool.countDown();
        pool.shutdown();
        Assertions.assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        Assertions.assertEquals(0, source.pulls.get());
    }

    @Test
    public void testAwaitRethrowsTheFailureOfThePullAhead() throws Exception {
        RecordingSource source = new RecordingSource();
        source.failure = new IllegalStateException("manifest list unreadable");

        IcebergPlanningAhead ahead = IcebergPlanningAhead.start(source, pool);
        Assertions.assertTrue(source.started.await(10, TimeUnit.SECONDS));
        source.release.countDown();
        IllegalStateException e = Assertions.assertThrows(IllegalStateException.class, ahead::await);
        Assertions.assertEquals("manifest list unreadable", e.getMessage());
    }

    // A published pull the pool rejects stays unstarted: a waiter takes it back at once and pulls itself.
    @Test
    public void testRejectedSubmitIsTakenBackByTheWaiter() {
        RecordingSource source = new RecordingSource();
        IcebergPlanningAhead ahead = IcebergPlanningAhead.create(source);
        Assertions.assertFalse(ahead.submit(task -> {
            throw new RejectedExecutionException("full");
        }));
        ahead.await();
        Assertions.assertEquals(0, source.pulls.get());
    }

    @Test
    public void testRejectedStartLeavesThePullToTheOwner() {
        RecordingSource source = new RecordingSource();
        Assertions.assertNull(IcebergPlanningAhead.start(source, task -> {
            throw new RejectedExecutionException("full");
        }));
        Assertions.assertEquals(0, source.pulls.get());
    }
}
