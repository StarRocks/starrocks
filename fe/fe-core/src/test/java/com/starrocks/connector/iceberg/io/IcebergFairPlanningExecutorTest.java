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

package com.starrocks.connector.iceberg.io;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class IcebergFairPlanningExecutorTest {
    private ExecutorService pool;

    private IcebergFairPlanningExecutor newExecutor(int threads) {
        pool = Executors.newFixedThreadPool(threads);
        return new IcebergFairPlanningExecutor(pool, threads);
    }

    @AfterEach
    public void tearDown() {
        if (pool != null) {
            pool.shutdownNow();
        }
    }

    private static void awaitIdle(IcebergFairPlanningExecutor executor) throws InterruptedException {
        for (int i = 0; i < 500 && executor.lanes() > 0; i++) {
            Thread.sleep(10);
        }
        assertEquals(0, executor.lanes());
    }

    @Test
    public void testLightQueryDoesNotWaitForHeavyQuery() throws Exception {
        IcebergFairPlanningExecutor executor = newExecutor(2);
        CountDownLatch gate = new CountDownLatch(1);
        List<String> finished = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch done = new CountDownLatch(1010);
        // the heavy query takes both threads and queues the rest before the light query arrives
        for (int i = 0; i < 1000; i++) {
            executor.execute("heavy", () -> {
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                finished.add("heavy");
                done.countDown();
            });
        }
        for (int i = 0; i < 10; i++) {
            executor.execute("light", () -> {
                finished.add("light");
                done.countDown();
            });
        }
        gate.countDown();
        assertTrue(done.await(30, TimeUnit.SECONDS));

        int lastLight = finished.lastIndexOf("light");
        assertTrue(lastLight < 40, "light query finished at " + lastLight + " of 1010");
        awaitIdle(executor);
    }

    @Test
    public void testSingleQueryUsesEveryThread() throws Exception {
        int threads = 4;
        IcebergFairPlanningExecutor executor = newExecutor(threads);
        CyclicBarrier barrier = new CyclicBarrier(threads);
        CountDownLatch passed = new CountDownLatch(threads);
        for (int i = 0; i < threads; i++) {
            executor.execute("only", () -> {
                try {
                    barrier.await(10, TimeUnit.SECONDS);
                    passed.countDown();
                } catch (Exception e) {
                    // the barrier breaks if the tasks do not run at the same time
                }
            });
        }
        assertTrue(passed.await(15, TimeUnit.SECONDS));
        awaitIdle(executor);
    }

    @Test
    public void testCancelledTaskDoesNotRun() throws Exception {
        IcebergFairPlanningExecutor executor = newExecutor(1);
        CountDownLatch gate = new CountDownLatch(1);
        CountDownLatch started = new CountDownLatch(1);
        executor.execute("q", () -> {
            started.countDown();
            try {
                gate.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertTrue(started.await(10, TimeUnit.SECONDS));
        AtomicBoolean ran = new AtomicBoolean(false);
        CompletableFuture<Void> queued = CompletableFuture.runAsync(() -> ran.set(true),
                command -> executor.execute("q", command));
        assertEquals(1, executor.queuedTasks("q"));
        queued.cancel(true);
        gate.countDown();
        awaitIdle(executor);
        assertFalse(ran.get());
    }

    @Test
    public void testFailingTaskKeepsDrainer() throws Exception {
        IcebergFairPlanningExecutor executor = newExecutor(1);
        AtomicInteger ran = new AtomicInteger();
        executor.execute("q", () -> {
            throw new IllegalStateException("boom");
        });
        CountDownLatch done = new CountDownLatch(1);
        executor.execute("q", () -> {
            ran.incrementAndGet();
            done.countDown();
        });
        assertTrue(done.await(10, TimeUnit.SECONDS));
        assertEquals(1, ran.get());
        awaitIdle(executor);
    }

    @Test
    public void testPropagatingExecutorUsesCapturedKey() throws Exception {
        IcebergFairPlanningExecutor executor = newExecutor(1);
        CountDownLatch gate = new CountDownLatch(1);
        CountDownLatch started = new CountDownLatch(1);
        executor.execute("other", () -> {
            started.countDown();
            try {
                gate.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertTrue(started.await(10, TimeUnit.SECONDS));
        IcebergPlanningIoStats stats = new IcebergPlanningIoStats();
        AtomicBoolean sawStats = new AtomicBoolean(false);
        CountDownLatch done = new CountDownLatch(1);
        stats.wrap(executor, "q1").execute(() -> {
            sawStats.set(IcebergPlanningIoStats.current() == stats);
            done.countDown();
        });
        assertEquals(1, executor.queuedTasks("q1"));
        gate.countDown();
        assertTrue(done.await(10, TimeUnit.SECONDS));
        assertTrue(sawStats.get());
        awaitIdle(executor);
    }

    @Test
    public void testRejectedAfterShutdown() {
        IcebergFairPlanningExecutor executor = newExecutor(1);
        executor.shutdown();
        assertThrows(RejectedExecutionException.class, () -> executor.execute("q", () -> { }));
        assertEquals(0, executor.lanes());
    }

    @Test
    public void testShutdownWhileBusyRejectsNewTasksAndRunsAcceptedOnes() throws Exception {
        IcebergFairPlanningExecutor executor = newExecutor(2);
        CountDownLatch gate = new CountDownLatch(1);
        CountDownLatch started = new CountDownLatch(2);
        for (int i = 0; i < 2; i++) {
            executor.execute("q", () -> {
                started.countDown();
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }
        assertTrue(started.await(10, TimeUnit.SECONDS));
        CountDownLatch accepted = new CountDownLatch(1);
        executor.execute("q", accepted::countDown);
        executor.shutdown();
        assertTrue(executor.isShutdown());
        // every drainer is busy, so this submission never reaches the pool: the executor itself must reject it
        assertThrows(RejectedExecutionException.class, () -> executor.execute("other", () -> { }));
        gate.countDown();
        assertTrue(accepted.await(10, TimeUnit.SECONDS));
        assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        assertEquals(0, executor.lanes());
    }

    @Test
    public void testShutdownNowReturnsQueuedTasks() throws Exception {
        IcebergFairPlanningExecutor executor = newExecutor(1);
        CountDownLatch started = new CountDownLatch(1);
        executor.execute("q", () -> {
            started.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertTrue(started.await(10, TimeUnit.SECONDS));
        AtomicBoolean ran = new AtomicBoolean(false);
        Runnable queued = () -> ran.set(true);
        executor.execute("q", queued);
        executor.execute("other", queued);
        List<Runnable> notRun = executor.shutdownNow();
        assertEquals(2, notRun.size());
        assertThrows(RejectedExecutionException.class, () -> executor.execute("q", () -> { }));
        assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        assertFalse(ran.get());
        assertEquals(0, executor.lanes());
    }
}
