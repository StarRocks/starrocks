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
import com.google.common.util.concurrent.Uninterruptibles;
import com.starrocks.common.util.LogUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class QueryableReentrantLockTest {
    private static final int TIMEOUT_SECONDS = 10;

    @Test
    public void test() throws Exception {
        QueryableReentrantLock lock = new QueryableReentrantLock(true);
        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        FutureTask<Void> holder = new FutureTask<>(() -> {
            lock.lockInterruptibly();
            try {
                locked.countDown();
                if (!release.await(2 * TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    throw new TimeoutException("Timed out waiting for lock inspection");
                }
                return null;
            } finally {
                lock.unlock();
            }
        });
        Thread thread1 = new Thread(holder, "thread1");
        try (AutoCloseable cleanup = () -> {
            release.countDown();
            holder.cancel(true);
            Uninterruptibles.joinUninterruptibly(thread1, TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Interrupted joining thread1, still alive: " + thread1.isAlive());
            }
            Assertions.assertFalse(thread1.isAlive(), "Lock holder did not terminate");
        }) {
            thread1.start();
            Assertions.assertTrue(locked.await(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "Timed out waiting for thread1 to acquire the lock");

            boolean acquired = lock.tryLock(10, TimeUnit.MILLISECONDS);
            if (acquired) {
                lock.unlock();
            }
            Assertions.assertFalse(acquired, "Acquired the lock while thread1 should hold it");
            Thread owner = lock.getOwner();
            Assertions.assertSame(thread1, owner);
            Assertions.assertEquals("thread1", owner.getName());
            Assertions.assertFalse(LogUtil.dumpThread(owner, 10).isEmpty(), "Expected a lock owner dump");

            release.countDown();
            holder.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Assertions.assertFalse(lock.isLocked());
        } catch (Exception | AssertionError failure) {
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            // An early exit by the holder can also cause a timeout or an unexpected acquisition.
            if (!(failure instanceof ExecutionException) && holder.isDone() && !holder.isCancelled()) {
                try {
                    Futures.getDone(holder);
                } catch (ExecutionException e) {
                    failure.addSuppressed(e);
                }
            }
            throw failure;
        }
    }
}
