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

package com.starrocks.load.routineload;

import com.google.common.annotations.VisibleForTesting;
import com.starrocks.common.Config;
import com.starrocks.metric.MetricRepo;

import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * What a routine load job remembers across the rounds of the coordinated execution mode. It is not persisted: a new
 * leader starts over, which costs a few rounds until the parallelism converges again.
 */
class CoordinatedRoundState {
    // rounds committed behind the source in a row before the parallelism doubles, and caught-up rounds in a row before
    // it gives back a quarter of its instances
    @VisibleForTesting
    static final int BEHIND_ROUNDS_TO_GROW = 2;
    @VisibleForTesting
    static final int CAUGHT_UP_ROUNDS_TO_SHRINK = 3;
    // After the parallelism had to grow, the job does not shrink back below the parallelism it grew from, which was
    // too few, for this many caught-up rounds: shrinking into it again would only fall behind again.
    @VisibleForTesting
    static final int SHRINK_FLOOR_ROUNDS = 40;
    // At most this many rounds of a job wait to commit while the next one consumes, and the next round waits while this
    // many committed rounds wait to become visible: see canStartNextRound.
    @VisibleForTesting
    static final int MAX_UNCOMMITTED_ROUNDS = 8;
    @VisibleForTesting
    static final int MAX_INVISIBLE_ROUNDS = 2;
    // how long the highest ingestion slowdown factor of the target table seen when planning or committing a round still
    // sizes the rounds: the compaction score swings while other loads write the table, and a round planned in a dip
    // would commit at the next peak
    @VisibleForTesting
    static final long SLOWDOWN_MEMORY_MS = 60000;
    // A job shrinks only to as many instances as keep what each consumes under these rates, about what one core loads:
    // well within what an instance loads on a node that is not saturated, so that shrinking never makes the job fall
    // behind, while a light job gives back the instances it does not need.
    @VisibleForTesting
    static final double SAFE_ROWS_PER_INSTANCE = 50000;
    @VisibleForTesting
    static final double SAFE_BYTES_PER_INSTANCE = 16 << 20;
    // A caught-up job does not need its instances for a whole window: they would mostly wait for messages. A round
    // then consumes about as long as its instances take to consume what arrives in a window, at these rates each, plus
    // DRAIN_MARGIN_MS, and the next round starts a window after it started, so that the rounds commit as often as with
    // whole windows while the instances, their task slots and their overhead are taken only for a part of each. A
    // round that turns out too short ends behind, and the next one starts at once with a whole window.
    @VisibleForTesting
    static final double DRAIN_ROWS_PER_INSTANCE = 200000;
    @VisibleForTesting
    static final double DRAIN_BYTES_PER_INSTANCE = 64 << 20;
    @VisibleForTesting
    static final long DRAIN_MARGIN_MS = 1000;
    @VisibleForTesting
    static final long MIN_DRAIN_CONSUME_MS = 1000;
    private static final long INITIAL_BACKOFF_MS = 1000;
    // A round that ran out of time halves the consume time of the rounds after it, down to this, and each round that
    // commits doubles it back, see onRoundFailed.
    @VisibleForTesting
    static final long MIN_CONSUME_AFTER_TIMEOUT_MS = 500;

    // the number of partition groups, each consumed by one instance; 0 until the first round
    private int parallelism;
    // the partitions of the job when the last round was planned, 0 when not known, see neededParallelism
    private int partitionNum;
    // the rounds committed in a row with data left, and the rounds committed in a row caught up
    private int behindRounds;
    private int caughtUpRounds;
    // the parallelism the job last grew from, too few for it then, and the caught-up rounds since, see
    // SHRINK_FLOOR_ROUNDS
    private int grownFrom;
    private int caughtUpRoundsSinceGrowth;
    // the node of each partition group in the last round, so that the consumers of a group stay on one node and
    // reuse its pooled Kafka connections
    private final Map<Integer, Long> groupNodes = new HashMap<>();
    private int consecutiveFailures;
    // whether the consecutive failures were all rounds that ran out of time
    private boolean failuresTimedOut;
    // the most the next round consumes after rounds that ran out of time, or 0
    private long timeoutConsumeCapMs;
    // the committed but not yet visible transactions of the rounds
    private final Set<Long> committedTxnIds = new HashSet<>();
    // the transactions of the rounds whose data is written and which wait to commit
    private final Set<Long> writtenTxnIds = new HashSet<>();
    // the slowdown factors seen in the last SLOWDOWN_MEMORY_MS that may still become the highest one, and when, oldest
    // first: each is lower than the ones before it, so the first one is the highest, see rememberSlowdownFactor
    private final Deque<SlowdownFactor> recentSlowdownFactors = new ArrayDeque<>();
    // The physical partitions the last committed round wrote, whose compaction scores size the next rounds under the
    // ingestion slowdown, as they delay the commits into them; empty until a round committed. Kept over a pause: the
    // partitions a job writes do not change with it.
    private Set<Long> writtenPartitionIds = Set.of();
    // the pace of the last round whose data is written: the rows and bytes per second that arrived, and when its
    // instances stopped consuming; and whether the job caught up after the last round that could tell, and when that
    // round stopped consuming
    private boolean lastRoundCaughtUp;
    private long lastCatchUpEndMs = -1L;
    private double lastRowsPerSecond;
    private double lastBytesPerSecond;
    // the rows each partition held in the last round whose pace is known, which tells how unevenly the source spreads
    // its messages over the partitions
    private Map<Integer, Long> lastPartitionRows = new HashMap<>();
    private long lastConsumeEndMs = -1L;
    // for SHOW: the way and the instances of the last round
    private RoutineLoadExecutionMode lastExecutionPath;
    private int lastInstanceNum;

    /**
     * Returns the number of partition groups of a round: {@code initial} for the first round, and twice as many once
     * several rounds in a row committed behind the source, that is stopped at their consume time or size limit with
     * data left, which means the instances cannot keep up; always within [1, max].
     *
     * <p>Whether a round left data behind is what its scan ranges report, so this holds while the job drains a backlog
     * too. The lag computed from the cached latest offsets of the source cannot tell: the cache is not refreshed while
     * the job is behind, so that lag only falls as the progress advances. The rounds count when they commit, so a round
     * scheduled again for want of a free slot, which asks for its parallelism again, counts once.
     */
    synchronized int nextRoundParallelism(int initial, int max) {
        return nextRoundParallelism(initial, max, 0);
    }

    // the same, for a job of partitionNum partitions, 0 when not known
    synchronized int nextRoundParallelism(int initial, int max, int partitionNum) {
        this.partitionNum = partitionNum;
        if (parallelism <= 0) {
            parallelism = initial;
        }
        if (behindRounds >= BEHIND_ROUNDS_TO_GROW && parallelism < max) {
            grownFrom = parallelism;
            caughtUpRoundsSinceGrowth = 0;
            parallelism *= 2;
            behindRounds = 0;
        }
        // as many instances as the rate of the last round needs, so that a load spike on the nodes, such as a
        // compaction, does not make the job fall behind first
        int needed = neededParallelism(lastRowsPerSecond, lastBytesPerSecond, partitionNum);
        if (parallelism < needed) {
            parallelism = needed;
        }
        parallelism = Math.max(1, Math.min(parallelism, max));
        return parallelism;
    }

    /**
     * Returns the instances a rate needs so that none consumes more than SAFE_ROWS_PER_INSTANCE and
     * SAFE_BYTES_PER_INSTANCE. An instance consumes the partitions of its group, and a group holds as many partitions as
     * the others or one more: with the rate spread over partitionNum partitions, the groups of the most partitions
     * count, so 1M rows per second over 64 partitions need 22 instances of at most 3 partitions, not 20 of which some
     * take 4. When the partitions are not known, 0, the rate counts as spread over the instances.
     */
    @VisibleForTesting
    static int neededParallelism(double rowsPerSecond, double bytesPerSecond, int partitionNum) {
        double instances = Math.max(rowsPerSecond / SAFE_ROWS_PER_INSTANCE, bytesPerSecond / SAFE_BYTES_PER_INSTANCE);
        if (instances <= 0) {
            return 0;
        }
        if (partitionNum <= 0) {
            return (int) Math.ceil(instances);
        }
        // the partitions an instance takes at those rates
        int partitionsPerInstance = (int) Math.max(1, Math.floor(partitionNum / instances + 1e-9));
        return (partitionNum + partitionsPerInstance - 1) / partitionsPerInstance;
    }

    synchronized void onRoundCommitted(long txnId, boolean caughtUp) {
        onRoundCommitted(txnId, caughtUp, false, 0, 0);
    }

    synchronized void onRoundCommitted(long txnId, boolean caughtUp, boolean farBehind, double rowsPerSecond,
                                       double bytesPerSecond) {
        onRoundCommitted(txnId);
        onRoundPaced(caughtUp, farBehind, rowsPerSecond, bytesPerSecond);
    }

    // the round's transaction committed
    synchronized void onRoundCommitted(long txnId) {
        consecutiveFailures = 0;
        failuresTimedOut = false;
        if (timeoutConsumeCapMs > 0) {
            timeoutConsumeCapMs *= 2;
        }
        writtenTxnIds.remove(txnId);
        committedTxnIds.add(txnId);
    }

    /**
     * Tells how a committed round went, once that is known. A round that left data behind counts toward doubling the
     * parallelism, and one that left more than it consumed doubles it for the next round at once. A job that stays
     * caught up gives back a quarter of its instances every few rounds, so that a job that grew for a backlog or a
     * burst does not keep the task slots, the instances and their overhead it no longer needs: but never below the
     * instances its rate needs at SAFE_ROWS_PER_INSTANCE and SAFE_BYTES_PER_INSTANCE each, nor, for a while, below the
     * parallelism it last had to grow from.
     */
    synchronized void onRoundPaced(boolean caughtUp, boolean farBehind, double rowsPerSecond, double bytesPerSecond) {
        behindRounds = caughtUp ? 0 : behindRounds + 1;
        if (!caughtUp && farBehind) {
            behindRounds = Math.max(behindRounds, BEHIND_ROUNDS_TO_GROW);
        }
        caughtUpRounds = caughtUp ? caughtUpRounds + 1 : 0;
        if (caughtUp && ++caughtUpRoundsSinceGrowth >= SHRINK_FLOOR_ROUNDS) {
            grownFrom = 0;
        }
        if (caughtUpRounds >= CAUGHT_UP_ROUNDS_TO_SHRINK && parallelism > 1) {
            int floor = grownFrom > 0 ? grownFrom + 1 : 1;
            int needed = neededParallelism(rowsPerSecond, bytesPerSecond, partitionNum);
            int target = Math.max(parallelism - Math.max(1, parallelism / 4), Math.max(floor, needed));
            parallelism = Math.min(parallelism, target);
            caughtUpRounds = 0;
        }
    }

    // the round's data is written and it waits to commit
    synchronized void onRoundWritten(long txnId) {
        writtenTxnIds.add(txnId);
    }

    // The round's transaction aborted at nowMs. Unless it consumed nothing, the job starts over from the committed
    // progress with the data of the round left, so the next round consumes a whole window.
    synchronized void onRoundAborted(long txnId, boolean leftData, long nowMs) {
        writtenTxnIds.remove(txnId);
        committedTxnIds.remove(txnId);
        if (leftData) {
            lastRoundCaughtUp = false;
            lastCatchUpEndMs = Math.max(lastCatchUpEndMs, nowMs);
        }
    }

    /**
     * Returns whether the next round may start while the rounds before it wait, so that a slow commit or publish does
     * not pile up rounds. It is asked once the round before it is written, which then counts among the rounds that
     * wait to commit: the next round starts while at most MAX_UNCOMMITTED_ROUNDS rounds, that one included, wait to
     * commit, and fewer than MAX_INVISIBLE_ROUNDS committed rounds wait to become visible. Once the next round is
     * written too, MAX_UNCOMMITTED_ROUNDS + 1 rounds wait to commit, and the round after it waits.
     */
    synchronized boolean canStartNextRound() {
        return writtenTxnIds.size() <= MAX_UNCOMMITTED_ROUNDS && committedTxnIds.size() < MAX_INVISIBLE_ROUNDS;
    }

    synchronized int getUncommittedRoundNum() {
        return writtenTxnIds.size();
    }

    /**
     * Records the pace of a round once its data is written, which sizes the next round: see DRAIN_ROWS_PER_INSTANCE.
     * {@code caughtUp} is null while the round cannot tell yet, see onRoundCatchUp.
     */
    synchronized void onRoundPace(Boolean caughtUp, double rowsPerSecond, double bytesPerSecond, long consumeEndMs) {
        lastRowsPerSecond = rowsPerSecond;
        lastBytesPerSecond = bytesPerSecond;
        lastConsumeEndMs = consumeEndMs;
        onRoundCatchUp(caughtUp, consumeEndMs);
    }

    /**
     * Records whether the job caught up with its source after the round whose instances stopped consuming at
     * {@code consumeEndMs}, once that round can tell, which may be after a later round's data is written: null leaves
     * what a round before it told, and what a later round told is kept.
     */
    synchronized void onRoundCatchUp(Boolean caughtUp, long consumeEndMs) {
        if (caughtUp != null && consumeEndMs >= lastCatchUpEndMs) {
            lastRoundCaughtUp = caughtUp;
            lastCatchUpEndMs = consumeEndMs;
        }
    }

    // when the instances of the last round whose data is written stopped consuming, or -1
    synchronized long getLastConsumeEndMs() {
        return lastConsumeEndMs;
    }

    /**
     * Returns how long the next round consumes: a whole window while the job is behind or its pace is unknown, and once
     * it caught up, about as long as {@code parallelism} instances take to consume what arrives in a window.
     */
    synchronized long drainConsumeMs(long windowMs, int parallelism) {
        return drainConsumeMs(windowMs, 1, Math.max(1, parallelism));
    }

    /**
     * The same, for instances of which the one of the most partitions takes {@code heaviestPartitions} of the job's
     * {@code partitionNum}: with the rate spread over the partitions, that instance takes the longest.
     */
    synchronized long drainConsumeMs(long windowMs, int heaviestPartitions, int partitionNum) {
        return drainConsumeMsOfShare(windowMs, Math.max(1, heaviestPartitions) / (double) Math.max(1, partitionNum));
    }

    /**
     * The same, for the instances that consume {@code groups} of the job's {@code partitionNum} partitions: the
     * instance with the most of the job's messages takes the longest. Its share is that of its partitions in the last
     * round (see onRoundPartitionRows), and no less than that of its number of partitions: a source whose messages
     * mostly go to a few partitions would otherwise end the round before that instance consumed them, and the job
     * would fall behind for a window.
     */
    synchronized long drainConsumeMs(long windowMs, Collection<? extends Collection<Integer>> groups, int partitionNum) {
        long totalRows = 0;
        for (long rows : lastPartitionRows.values()) {
            totalRows += rows;
        }
        double share = 0;
        for (Collection<Integer> group : groups) {
            share = Math.max(share, group.size() / (double) Math.max(1, partitionNum));
            if (totalRows > 0) {
                long rows = 0;
                for (int partition : group) {
                    rows += lastPartitionRows.getOrDefault(partition, 0L);
                }
                share = Math.max(share, rows / (double) totalRows);
            }
        }
        return drainConsumeMsOfShare(windowMs, share > 0 ? share : 1.0 / Math.max(1, partitionNum));
    }

    // a caught-up round's length when its slowest instance consumes {@code share} of what arrives in a window
    private long drainConsumeMsOfShare(long windowMs, double share) {
        if (!lastRoundCaughtUp || (lastRowsPerSecond <= 0 && lastBytesPerSecond <= 0)) {
            return windowMs;
        }
        double load = Math.max(lastRowsPerSecond * share / DRAIN_ROWS_PER_INSTANCE,
                lastBytesPerSecond * share / DRAIN_BYTES_PER_INSTANCE);
        long drainMs = (long) (windowMs * Math.min(1, load)) + DRAIN_MARGIN_MS;
        return Math.min(windowMs, Math.max(MIN_DRAIN_CONSUME_MS, drainMs));
    }

    /**
     * Records the rows each partition held in a round whose data is written, for the length of the next caught-up
     * rounds; a round that consumed nothing leaves what the round before it recorded.
     */
    synchronized void onRoundPartitionRows(Map<Integer, Long> partitionRows) {
        long total = 0;
        for (long rows : partitionRows.values()) {
            total += rows;
        }
        if (total > 0) {
            lastPartitionRows = new HashMap<>(partitionRows);
        }
    }

    /**
     * Records the ingestion slowdown factor of the target table seen now, and returns the highest one seen in the last
     * SLOWDOWN_MEMORY_MS, which the next round sizes itself by.
     */
    synchronized double rememberSlowdownFactor(double factor, long nowMs) {
        // the factors seen before the last SLOWDOWN_MEMORY_MS
        while (!recentSlowdownFactors.isEmpty()
                && nowMs - recentSlowdownFactors.peekFirst().seenMs() > SLOWDOWN_MEMORY_MS) {
            recentSlowdownFactors.pollFirst();
        }
        // the factors that this one, as high and seen later, keeps from ever being the highest one again
        while (!recentSlowdownFactors.isEmpty() && recentSlowdownFactors.peekLast().factor() <= factor) {
            recentSlowdownFactors.pollLast();
        }
        recentSlowdownFactors.addLast(new SlowdownFactor(factor, nowMs));
        return recentSlowdownFactors.peekFirst().factor();
    }

    // an ingestion slowdown factor of the target table, and when it was seen
    private record SlowdownFactor(double factor, long seenMs) {
    }

    synchronized Set<Long> getWrittenPartitionIds() {
        return writtenPartitionIds;
    }

    synchronized void setWrittenPartitionIds(Set<Long> partitionIds) {
        writtenPartitionIds = Set.copyOf(partitionIds);
    }

    synchronized void onRoundFailed() {
        onRoundFailed(false, -1L);
    }

    /**
     * Counts a failed round toward the backoff. A round that ran out of time ({@code timedOut}), as while the object
     * storage is slow, may only have met a slow spell: while the failures are all such rounds the backoff stays within
     * a window (see getEffectiveIntervalMs), so that the job loads again soon after the spell ends, and the rounds after
     * it consume half as long as it did ({@code consumeMs}), so that they fit their timeout meanwhile.
     */
    synchronized void onRoundFailed(boolean timedOut, long consumeMs) {
        failuresTimedOut = timedOut && (consecutiveFailures == 0 || failuresTimedOut);
        consecutiveFailures++;
        if (timedOut && consumeMs > 0) {
            long fromMs = timeoutConsumeCapMs > 0 ? Math.min(timeoutConsumeCapMs, consumeMs) : consumeMs;
            timeoutConsumeCapMs = Math.max(MIN_CONSUME_AFTER_TIMEOUT_MS, fromMs / 2);
        }
        if (MetricRepo.hasInit) {
            MetricRepo.COUNTER_ROUTINE_LOAD_ROUND_BACKOFFS.increase(1L);
        }
    }

    // How long the next round consumes, {@code consumeMs} as sized, after rounds that ran out of time: no longer than
    // the cap they left, which the rounds that committed since raised back toward the window of {@code windowMs}.
    synchronized long consumeMsAfterTimeouts(long consumeMs, long windowMs) {
        if (timeoutConsumeCapMs <= 0) {
            return consumeMs;
        }
        if (timeoutConsumeCapMs >= windowMs) {
            timeoutConsumeCapMs = 0;
            return consumeMs;
        }
        return Math.min(consumeMs, timeoutConsumeCapMs);
    }

    // returns whether the transactions committed before txnId are all visible
    synchronized boolean isOnlyCommittedTxn(long txnId) {
        return committedTxnIds.size() == 1 && committedTxnIds.contains(txnId);
    }

    synchronized void onTxnVisible(long txnId) {
        committedTxnIds.remove(txnId);
    }

    /**
     * Returns the wait before the next round: the load interval, or after consecutive failures a backoff that doubles
     * from 1s up to routine_load_max_backoff_interval_second, whichever is longer. While the failures are all rounds
     * that ran out of time, the backoff stays within the window of {@code windowMs}, or 1s if the window is shorter.
     */
    synchronized long getEffectiveIntervalMs(long loadIntervalMs, long windowMs) {
        if (consecutiveFailures == 0) {
            return loadIntervalMs;
        }
        long maxBackoffMs = Math.max(INITIAL_BACKOFF_MS, Config.routine_load_max_backoff_interval_second * 1000);
        if (failuresTimedOut) {
            maxBackoffMs = Math.min(maxBackoffMs, Math.max(INITIAL_BACKOFF_MS, windowMs));
        }
        long backoffMs = consecutiveFailures > 30 ? maxBackoffMs
                : Math.min(maxBackoffMs, INITIAL_BACKOFF_MS << (consecutiveFailures - 1));
        return Math.max(loadIntervalMs, backoffMs);
    }

    synchronized Long getGroupNode(int group) {
        return groupNodes.get(group);
    }

    synchronized void setGroupNode(int group, long nodeId) {
        groupNodes.put(group, nodeId);
    }

    synchronized void onRoundScheduled(RoutineLoadExecutionMode executionPath, int instanceNum) {
        lastExecutionPath = executionPath;
        lastInstanceNum = instanceNum;
        if (MetricRepo.hasInit) {
            (executionPath == RoutineLoadExecutionMode.COORDINATED ? MetricRepo.COUNTER_ROUTINE_LOAD_COORDINATED_ROUNDS
                    : MetricRepo.COUNTER_ROUTINE_LOAD_CLASSIC_ROUNDS).increase(1L);
        }
    }

    synchronized int getConsecutiveFailures() {
        return consecutiveFailures;
    }

    synchronized RoutineLoadExecutionMode getLastExecutionPath() {
        return lastExecutionPath;
    }

    synchronized int getLastInstanceNum() {
        return lastInstanceNum;
    }

    // a paused or rescheduled job starts its rounds over
    synchronized void reset() {
        committedTxnIds.clear();
        writtenTxnIds.clear();
        lastRoundCaughtUp = false;
        lastCatchUpEndMs = -1L;
        lastConsumeEndMs = -1L;
        consecutiveFailures = 0;
        failuresTimedOut = false;
        timeoutConsumeCapMs = 0;
        behindRounds = 0;
        caughtUpRounds = 0;
        lastPartitionRows = new HashMap<>();
    }
}
