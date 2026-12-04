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
package com.starrocks.common.lock;

import com.google.common.collect.ImmutableList;
import com.starrocks.common.util.concurrent.lock.LockManager;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.server.GlobalStateMgr;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * The try-lock methods of {@link Locker} take a (timeout, unit) pair. The unit used to be dropped and the
 * timeout read as milliseconds, so {@code tryLock(..., 1, TimeUnit.SECONDS)} gave up after 1 ms and failed
 * whenever any other thread happened to hold a conflicting lock for a moment.
 */
public class LockerTryLockTimeUnitTest {
    private static final long DB_ID = 2_000_001L;
    private static final long TABLE_ID = 2_000_002L;

    private ExecutorService other;

    @BeforeEach
    public void setUp() {
        GlobalStateMgr.getCurrentState().setLockManager(new LockManager());
        // The lock owner is the thread, so the contender must run on another one.
        other = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "locker-time-unit-contender");
            t.setDaemon(true);
            return t;
        });
    }

    @AfterEach
    public void tearDown() {
        other.shutdownNow();
        GlobalStateMgr.getCurrentState().setLockManager(new LockManager());
    }

    @Test
    public void tryLockTableWaitsForTheGivenSeconds() throws Exception {
        Locker holder = new Locker();
        holder.lockTablesWithIntensiveDbLock(DB_ID, ImmutableList.of(TABLE_ID), LockType.READ);
        try {
            long start = System.nanoTime();
            boolean locked = runOnOtherThread(() -> {
                Locker locker = new Locker();
                boolean ok = locker.tryLockTableWithIntensiveDbLock(DB_ID, TABLE_ID, LockType.WRITE,
                        1, TimeUnit.SECONDS);
                if (ok) {
                    locker.unLockTableWithIntensiveDbLock(DB_ID, TABLE_ID, LockType.WRITE);
                }
                return ok;
            });
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            Assertions.assertFalse(locked, "WRITE must not be granted while READ is held");
            Assertions.assertTrue(elapsedMs >= 900, "a 1 second try-lock gave up after " + elapsedMs + " ms");
        } finally {
            holder.unLockTablesWithIntensiveDbLock(DB_ID, ImmutableList.of(TABLE_ID), LockType.READ);
        }
    }

    @Test
    public void tryLockTableIsGrantedWhenTheHolderReleasesWithinTheTimeout() throws Exception {
        Locker holder = new Locker();
        holder.lockTablesWithIntensiveDbLock(DB_ID, ImmutableList.of(TABLE_ID), LockType.READ);
        Future<Boolean> contender;
        try {
            contender = other.submit(() -> {
                Locker locker = new Locker();
                boolean ok = locker.tryLockTableWithIntensiveDbLock(DB_ID, TABLE_ID, LockType.WRITE,
                        30, TimeUnit.SECONDS);
                if (ok) {
                    locker.unLockTableWithIntensiveDbLock(DB_ID, TABLE_ID, LockType.WRITE);
                }
                return ok;
            });
            // Long enough that a timeout read as 30 ms would already have expired.
            Thread.sleep(200);
        } finally {
            holder.unLockTablesWithIntensiveDbLock(DB_ID, ImmutableList.of(TABLE_ID), LockType.READ);
        }
        Assertions.assertTrue(contender.get(30, TimeUnit.SECONDS),
                "WRITE must be granted once READ is released inside the 30 second timeout");
    }

    @Test
    public void tryLockDatabaseWaitsForTheGivenSeconds() throws Exception {
        Locker holder = new Locker();
        holder.lockDatabase(DB_ID, LockType.READ);
        try {
            long start = System.nanoTime();
            boolean locked = runOnOtherThread(() -> {
                Locker locker = new Locker();
                boolean ok = locker.tryLockDatabase(DB_ID, LockType.WRITE, 1, TimeUnit.SECONDS);
                if (ok) {
                    locker.unLockDatabase(DB_ID, LockType.WRITE);
                }
                return ok;
            });
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            Assertions.assertFalse(locked, "WRITE must not be granted while READ is held");
            Assertions.assertTrue(elapsedMs >= 900, "a 1 second try-lock gave up after " + elapsedMs + " ms");
        } finally {
            holder.unLockDatabase(DB_ID, LockType.READ);
        }
    }

    @Test
    public void subMillisecondTimeoutDoesNotWaitForever() throws Exception {
        Locker holder = new Locker();
        holder.lockTablesWithIntensiveDbLock(DB_ID, ImmutableList.of(TABLE_ID), LockType.READ);
        try {
            // 500 us rounds down to 0 ms, which LockManager would read as "wait forever".
            boolean locked = runOnOtherThread(() -> new Locker().tryLockTableWithIntensiveDbLock(DB_ID, TABLE_ID,
                    LockType.WRITE, 500, TimeUnit.MICROSECONDS));
            Assertions.assertFalse(locked);
        } finally {
            holder.unLockTablesWithIntensiveDbLock(DB_ID, ImmutableList.of(TABLE_ID), LockType.READ);
        }
    }

    private boolean runOnOtherThread(Callable<Boolean> task) throws Exception {
        return other.submit(task).get(30, TimeUnit.SECONDS);
    }
}
