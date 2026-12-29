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

package com.starrocks.task;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class LeaderTaskExecutorTest {
    private static final Logger LOG = LoggerFactory.getLogger(LeaderTaskExecutorTest.class);
    private static final int THREAD_NUM = 1;
    private static final long SLEEP_MS = 10L;

    private LeaderTaskExecutor executor;

    @BeforeEach
    public void setUp() {
        executor = new LeaderTaskExecutor("master_task_executor_test", THREAD_NUM, false);
        executor.start();
    }

    @AfterEach
    public void tearDown() {
        if (executor != null) {
            executor.close();
        }
    }

    @Test
    public void testSubmit() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        SubmissionTask task1 = new SubmissionTask(1L, release);
        SubmissionTask task2 = new SubmissionTask(2L, release);
        try {
            try {
                Assertions.assertTrue(executor.submit(task1));
                Assertions.assertTrue(task1.started.await(5, TimeUnit.SECONDS), "First task did not start");
                Assertions.assertEquals(1, executor.getTaskNum());
                Assertions.assertFalse(executor.submit(task1));
                Assertions.assertEquals(1, executor.getTaskNum());

                // The first task holds the only worker, so the second must be queued, not running.
                Assertions.assertTrue(executor.submit(task2));
                Assertions.assertEquals(2, executor.getTaskNum());
                Assertions.assertFalse(task1.completed.isDone());
                Assertions.assertEquals(1, executor.executor.getQueue().size());
                Assertions.assertEquals(0, task2.runs.get());
            } finally {
                release.countDown();
            }

            task1.completed.get(5, TimeUnit.SECONDS);
            task2.completed.get(5, TimeUnit.SECONDS);
            // Only the periodic TaskChecker should remove the completed futures before close().
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertEquals(0, executor.getTaskNum()));
            Assertions.assertEquals(1, task1.runs.get());
            Assertions.assertEquals(1, task2.runs.get());
        } finally {
            executor.close(5000L);
            Assertions.assertTrue(executor.isTerminated(), "Worker and checker pools must both terminate");
            executor = null;
        }
    }

    @Test
    public void testPoolSize() {
        int size = executor.getCorePoolSize();
        executor.setPoolSize(size + 1);
        Assertions.assertEquals(size + 1, executor.getCorePoolSize());
        executor.setPoolSize(size);
        Assertions.assertEquals(size, executor.getCorePoolSize());
    }

    @Test
    public void testStartAfterCloseRebuildsPoolsForReuse() {
        // close() shuts down both pools so a singleton instance (pendingLoadTaskScheduler,
        // loadingLoadTaskScheduler in GlobalStateMgr) can be used by the demotion drain. A
        // subsequent start() on the SAME instance must rebuild both pools so the next leader
        // session does not get RejectedExecutionException when scheduling tasks.
        LeaderTaskExecutor target = new LeaderTaskExecutor("leader_task_executor_reuse_test", 1, 10, false);
        target.start();
        ThreadPoolExecutor originalExecutor = target.executor;
        ScheduledThreadPoolExecutor originalSched = target.scheduledThreadPool;

        target.close(5000L);
        Awaitility.await().timeout(5, TimeUnit.SECONDS).until(originalExecutor::isTerminated);

        target.start();

        Assertions.assertNotSame(originalExecutor, target.executor, "executor must be rebuilt on restart");
        Assertions.assertNotSame(originalSched, target.scheduledThreadPool,
                "scheduledThreadPool must be rebuilt on restart");
        Assertions.assertFalse(target.executor.isShutdown());
        Assertions.assertFalse(target.scheduledThreadPool.isShutdown());

        // The rebuilt scheduler must accept new work; submit a no-op task and verify it does
        // not raise RejectedExecutionException.
        Assertions.assertTrue(target.submit(new TestLeaderTask(99L)));

        target.close(5000L);
    }

    @Test
    public void testCloseWithTimeoutLogsWhenExecutorRefusesToTerminate() {
        // close(awaitMillis) returning false from awaitTermination triggers a LOG.warn for
        // each pool that did not drain. Submit an uninterruptible task and use a very short
        // timeout budget to hit both LOG.warn branches.
        LeaderTaskExecutor target =
                new LeaderTaskExecutor("leader_task_executor_timeout_test", 1, 10, false);
        target.start();
        target.executor.execute(() -> {
            long deadline = System.currentTimeMillis() + 1500L;
            while (System.currentTimeMillis() < deadline) {
                try {
                    Thread.sleep(50);
                } catch (InterruptedException ignored) {
                    // simulate uninterruptible work
                }
            }
        });

        target.close(50L);

        Assertions.assertTrue(target.executor.isShutdown());
        target.executor.shutdownNow();
    }

    @Test
    public void testCloseInterruptsInFlightTaskFast() throws Exception {
        // Demotion-drain contract: close() uses shutdownNow() so an in-flight task blocked in
        // an interruptible wait is cancelled immediately instead of waiting out its own await.
        LeaderTaskExecutor target = new LeaderTaskExecutor("leader_task_executor_interrupt_test", 1, 10, false);
        target.start();
        java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.atomic.AtomicBoolean interrupted = new java.util.concurrent.atomic.AtomicBoolean(false);
        LeaderTask blocked = new LeaderTask() {
            {
                this.signature = 7L;
            }

            @Override
            protected void exec() {
                entered.countDown();
                try {
                    new java.util.concurrent.CountDownLatch(1).await();
                } catch (InterruptedException e) {
                    interrupted.set(true);
                }
            }
        };
        Assertions.assertTrue(target.submit(blocked));
        Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));

        target.close(5000L);

        Assertions.assertTrue(interrupted.get(), "shutdownNow must interrupt the in-flight task");
        Assertions.assertTrue(target.executor.isTerminated());
    }

    private static class SubmissionTask extends LeaderTask {
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch release;
        private final AtomicInteger runs = new AtomicInteger();
        private final CompletableFuture<Void> completed = new CompletableFuture<>();

        SubmissionTask(long signature, CountDownLatch release) {
            this.signature = signature;
            this.release = release;
        }

        @Override
        protected void exec() {
            try {
                runs.incrementAndGet();
                started.countDown();
                LOG.info("run exec. signature: {}", signature);
                Assertions.assertTrue(release.await(5, TimeUnit.SECONDS), "Timed out waiting to release task " + signature);
                completed.complete(null);
            } catch (Throwable t) {
                // PriorityLeaderTask.run logs exceptions instead of propagating them to the test.
                completed.completeExceptionally(t);
                LOG.error("error", t);
            }
        }
    }

    private class TestLeaderTask extends LeaderTask {

        public TestLeaderTask(long signature) {
            this.signature = signature;
        }

        @Override
        protected void exec() {
            LOG.info("run exec. signature: {}", signature);
            try {
                Thread.sleep(SLEEP_MS);
            } catch (InterruptedException e) {
                LOG.error("error", e);
            }
        }

    }
}
