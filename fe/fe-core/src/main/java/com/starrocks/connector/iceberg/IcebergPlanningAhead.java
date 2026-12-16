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

import com.google.common.base.Throwables;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.connector.RemoteFileInfoSource;
import com.starrocks.qe.ConnectContext;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.starrocks.common.profile.Tracers.Module.EXTERNAL;

/**
 * Starts the file planning of one Iceberg scan on another thread, so that the scans of a query plan their files at
 * the same time while the coordinator assigns their first scan ranges one scan after another.
 *
 * <p>Only the first pull of the source ({@link RemoteFileInfoSource#hasMoreOutput()}) runs ahead: it reads the
 * manifest list and starts the manifest planning, which then keeps going on the planning pool. The owner calls
 * {@link #await()} before it touches the source again, so the source is never used by two threads at once. A task
 * the pool has not started yet is taken back by {@link #await()}: the owner then plans on its own thread, as without
 * planning ahead.
 */
final class IcebergPlanningAhead implements Runnable {
    // The tasks mostly wait for the planning pool; a full queue rejects, and the scan plans on the query thread.
    private static final String POOL_NAME = "iceberg-planning-ahead";
    private static final ThreadPoolExecutor EXECUTOR = ThreadPoolManager.newDaemonFixedThreadPoolWithAbortPolicy(
            Math.max(16, 2 * Runtime.getRuntime().availableProcessors()), 1024, POOL_NAME, false);

    static {
        // created on first use, after the FE start registered the pool metrics
        ThreadPoolManager.registerLazyThreadPoolMetric(POOL_NAME, EXECUTOR);
    }

    private final RemoteFileInfoSource source;
    private final ConnectContext connectContext;
    private final Tracers ownerTracers;
    private final Tracers forkedTracers;
    private final AtomicBoolean claimed = new AtomicBoolean(false);
    private final CompletableFuture<Void> done = new CompletableFuture<>();
    private final AtomicBoolean merged = new AtomicBoolean(false);

    private IcebergPlanningAhead(RemoteFileInfoSource source) {
        this.source = source;
        this.connectContext = ConnectContext.get();
        this.ownerTracers = Tracers.get();
        this.forkedTracers = ownerTracers.fork(false);
    }

    /**
     * Creates the first pull of the source without running it. Publish it where every user of the source finds it,
     * then {@link #submit()} it: a concurrent waiter that saw it then always waits for the pull.
     */
    static IcebergPlanningAhead create(RemoteFileInfoSource source) {
        return new IcebergPlanningAhead(source);
    }

    /**
     * Runs the pull on another thread. When the pool rejects it, it stays unstarted and {@link #await()} takes it
     * back at once.
     */
    void submit() {
        submit(EXECUTOR);
    }

    boolean submit(Executor executor) {
        try {
            executor.execute(this);
            return true;
        } catch (RejectedExecutionException e) {
            return false;
        }
    }

    /**
     * Creates and submits the first pull of the source. Returns null when the pool rejects it.
     */
    static IcebergPlanningAhead start(RemoteFileInfoSource source, Executor executor) {
        IcebergPlanningAhead ahead = create(source);
        return ahead.submit(executor) ? ahead : null;
    }

    @Override
    public void run() {
        if (!claimed.compareAndSet(false, true)) {
            return;
        }
        ConnectContext savedContext = ConnectContext.get();
        Tracers.set(forkedTracers);
        if (connectContext != null) {
            ConnectContext.set(connectContext);
        }
        Throwable failure = null;
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "ICEBERG.planningAhead")) {
            source.hasMoreOutput();
        } catch (Throwable t) {
            failure = t;
        } finally {
            Tracers.close();
            if (savedContext != null) {
                ConnectContext.set(savedContext);
            } else {
                ConnectContext.remove();
            }
        }
        // only after the timer above is closed: the owner merges the forked tracers once it is woken up
        if (failure == null) {
            done.complete(null);
        } else {
            done.completeExceptionally(failure);
        }
    }

    /**
     * Returns when the source is free to use on the calling thread, the owner's. Rethrows a failure of the first
     * pull, which the owner would have hit itself.
     */
    void await() {
        if (claimed.compareAndSet(false, true)) {
            // never started: the owner pulls the source itself. Complete the task too, so that another waiter (the
            // query thread and a cleanup can both get here) does not wait for a pull that will never run.
            done.complete(null);
            return;
        }
        try {
            done.join();
        } catch (CompletionException e) {
            Throwables.throwIfUnchecked(e.getCause());
            throw new RuntimeException(e.getCause());
        } finally {
            if (merged.compareAndSet(false, true)) {
                ownerTracers.mergeFrom(forkedTracers);
            }
        }
    }
}
