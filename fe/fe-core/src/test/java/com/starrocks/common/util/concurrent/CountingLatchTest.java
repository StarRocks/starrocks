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

package com.starrocks.common.util.concurrent;

import com.google.common.util.concurrent.Futures;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class CountingLatchTest {
    private static final int TIMEOUT_SECONDS = 10;

    @Test
    public void testCountUpAndDown() throws Exception {
        int numThreads = 5;
        CountingLatch counter = new CountingLatch(0);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch incremented = new CountDownLatch(numThreads);
        CountDownLatch release = new CountDownLatch(1);
        List<Future<?>> tasks = new ArrayList<>();
        ExecutorService pool = Executors.newFixedThreadPool(numThreads);
        try (AutoCloseable cleanup = () -> {
            start.countDown();
            release.countDown();
            tasks.forEach(task -> task.cancel(true));
            pool.shutdownNow();
            awaitTermination(pool);
        }) {
            for (int i = 0; i < numThreads; i++) {
                tasks.add(pool.submit(() -> {
                    awaitGate(start, "start");
                    for (int round = 0; round < 100; round++) {
                        counter.increment();
                        try {
                            if (round == 0) {
                                incremented.countDown();
                                awaitGate(release, "first decrement");
                            }
                        } finally {
                            counter.decrement();
                        }
                    }
                    return null;
                }));
            }

            start.countDown();
            Assertions.assertTrue(incremented.await(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    () -> "Timed out waiting for first increments, missing: " + incremented.getCount());
            Assertions.assertEquals(numThreads, counter.getCount());
            Assertions.assertFalse(counter.awaitZero(1, TimeUnit.MILLISECONDS));
            release.countDown();
            for (Future<?> task : tasks) {
                task.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }

            Assertions.assertTrue(counter.awaitZero(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            // Keep the unbounded overload off the test thread so a regression cannot hang the suite.
            Future<?> waiter = pool.submit(() -> {
                counter.awaitZero();
                return null;
            });
            tasks.add(waiter);
            waiter.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Assertions.assertEquals(0, counter.getCount());
        } catch (Exception | AssertionError failure) {
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            // A worker can fail before signalling or while the test is inspecting the count.
            for (Future<?> task : tasks) {
                if (task.isDone() && !task.isCancelled()) {
                    try {
                        Futures.getDone(task);
                    } catch (ExecutionException e) {
                        if (e.getCause() != failure.getCause()) {
                            failure.addSuppressed(e);
                        }
                    }
                }
            }
            throw failure;
        }
    }

    private static void awaitGate(CountDownLatch gate, String phase) throws InterruptedException, TimeoutException {
        if (!gate.await(2 * TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            throw new TimeoutException("Timed out waiting for " + phase);
        }
    }

    private static void awaitTermination(ExecutorService pool) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
        InterruptedException interrupted = null;
        while (!pool.isTerminated()) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                break;
            }
            try {
                pool.awaitTermination(remaining, TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                if (interrupted == null) {
                    interrupted = e;
                }
            }
        }
        if (interrupted != null) {
            Thread.currentThread().interrupt();
            if (!pool.isTerminated()) {
                interrupted.addSuppressed(new AssertionError("Workers did not terminate"));
            }
            throw interrupted;
        }
        Assertions.assertTrue(pool.isTerminated(), "Workers did not terminate");
    }
}
