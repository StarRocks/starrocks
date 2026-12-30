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

import com.google.common.base.Preconditions;
import com.starrocks.qe.ConnectContext;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * The Iceberg planning pool of a catalog, shared fairly between queries.
 *
 * <p>A plain pool runs tasks in submission order, so a query planning a large table queues many manifest reads and a
 * light query submitted after it waits for all of them. Here every query has its own queue (a lane). The pool runs at
 * most {@code threads} drainers; each takes the next task from the lane with the fewest running tasks, rotating
 * between lanes on a tie. A query alone still uses every thread; a second query gets the next free thread.
 *
 * <p>Nothing blocks the submitter: iceberg's ParallelIterable also submits from the thread that consumes its results.
 * A task cancelled before it runs (ParallelIterable cancels its futures on close) costs only its turn.
 */
public final class IcebergFairPlanningExecutor extends AbstractExecutorService {
    private static final Logger LOG = LogManager.getLogger(IcebergFairPlanningExecutor.class);

    // Tasks submitted without a query, e.g. from a background thread.
    private static final Object NO_QUERY = new Object();

    private final ExecutorService pool;
    private final int threads;
    // Lanes in rotation order; a lane is removed once it has nothing queued or running.
    private final Map<Object, Lane> lanes = new LinkedHashMap<>();
    private int drainers;
    private boolean shutdown;

    private static final class Lane {
        private final ArrayDeque<Runnable> queued = new ArrayDeque<>();
        private int running;
    }

    public IcebergFairPlanningExecutor(ExecutorService pool, int threads) {
        Preconditions.checkArgument(threads > 0, "threads must be positive");
        this.pool = pool;
        this.threads = threads;
    }

    /** The lane of the query on the current thread. */
    public static Object currentKey() {
        return keyOf(ConnectContext.get());
    }

    public static Object keyOf(ConnectContext context) {
        if (context == null || context.getQueryId() == null) {
            return NO_QUERY;
        }
        return context.getQueryId();
    }

    @Override
    public void execute(Runnable command) {
        execute(currentKey(), command);
    }

    public void execute(Object key, Runnable command) {
        Preconditions.checkNotNull(command);
        Object laneKey = key == null ? NO_QUERY : key;
        // Under the lock with shutdown(): a task accepted here always has a drainer, because the pool cannot shut down
        // between taking the task and starting the drainer. pool.execute neither blocks nor runs the task inline.
        synchronized (this) {
            if (shutdown) {
                throw new RejectedExecutionException("the Iceberg planning pool is shut down");
            }
            Lane lane = lanes.computeIfAbsent(laneKey, k -> new Lane());
            lane.queued.addLast(command);
            if (drainers < threads) {
                try {
                    pool.execute(this::drain);
                } catch (RejectedExecutionException e) {
                    // the pool was shut down behind this executor (JVM exit)
                    lane.queued.removeLastOccurrence(command);
                    removeIfIdle(laneKey, lane);
                    throw e;
                }
                drainers++;
            }
        }
    }

    private void drain() {
        while (true) {
            Object key;
            Lane lane;
            Runnable task;
            synchronized (this) {
                Map.Entry<Object, Lane> next = pickLane();
                if (next == null) {
                    drainers--;
                    return;
                }
                key = next.getKey();
                lane = next.getValue();
                task = lane.queued.pollFirst();
                lane.running++;
                // to the end of the rotation, so the next tie goes to another query
                lanes.remove(key);
                lanes.put(key, lane);
            }
            try {
                task.run();
            } catch (Throwable t) {
                // The task owns its failure (a CompletableFuture records it); keep the drainer alive.
                LOG.warn("Iceberg planning task failed", t);
            } finally {
                synchronized (this) {
                    lane.running--;
                    removeIfIdle(key, lane);
                }
            }
        }
    }

    // The first lane in rotation order among those with the fewest running tasks, or null if nothing is queued.
    private Map.Entry<Object, Lane> pickLane() {
        Map.Entry<Object, Lane> best = null;
        Iterator<Map.Entry<Object, Lane>> it = lanes.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<Object, Lane> entry = it.next();
            Lane lane = entry.getValue();
            if (!lane.queued.isEmpty() && (best == null || lane.running < best.getValue().running)) {
                best = entry;
                if (lane.running == 0) {
                    break;
                }
            }
        }
        return best;
    }

    private void removeIfIdle(Object key, Lane lane) {
        if (lane.running == 0 && lane.queued.isEmpty() && lanes.get(key) == lane) {
            lanes.remove(key);
        }
    }

    // For tests.
    synchronized int queuedTasks(Object key) {
        Lane lane = lanes.get(key);
        return lane == null ? 0 : lane.queued.size();
    }

    // For tests.
    synchronized int lanes() {
        return lanes.size();
    }

    @Override
    public void shutdown() {
        // Tasks taken before this still run: their drainers are already on the pool.
        synchronized (this) {
            shutdown = true;
            pool.shutdown();
        }
    }

    @Override
    public List<Runnable> shutdownNow() {
        List<Runnable> notRun = new ArrayList<>();
        synchronized (this) {
            shutdown = true;
            for (Lane lane : lanes.values()) {
                notRun.addAll(lane.queued);
                lane.queued.clear();
            }
            lanes.values().removeIf(lane -> lane.running == 0);
            pool.shutdownNow();
        }
        return notRun;
    }

    @Override
    public synchronized boolean isShutdown() {
        return shutdown || pool.isShutdown();
    }

    @Override
    public boolean isTerminated() {
        return pool.isTerminated();
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        return pool.awaitTermination(timeout, unit);
    }
}
