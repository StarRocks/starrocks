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

import com.starrocks.common.Config;
import com.starrocks.metric.MetricRepo;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class CoordinatedRoundStateTest {
    private final long savedMaxBackoffSecond = Config.routine_load_max_backoff_interval_second;

    @AfterEach
    public void tearDown() {
        Config.routine_load_max_backoff_interval_second = savedMaxBackoffSecond;
    }

    @Test
    public void testParallelismStartsAtTheInitialValueWithinTheBounds() {
        Assertions.assertEquals(3, new CoordinatedRoundState().nextRoundParallelism(3, 5));
        Assertions.assertEquals(2, new CoordinatedRoundState().nextRoundParallelism(3, 2));
        Assertions.assertEquals(1, new CoordinatedRoundState().nextRoundParallelism(0, 5));
    }

    // A job draining a backlog commits round after round with data left: every second such round doubles the
    // parallelism, from the 3 instances of a 3-node cluster to 48 by the ninth round, never beyond the maximum.
    @Test
    public void testParallelismDoublesWhileTheRoundsStayBehind() {
        Assertions.assertEquals(2, CoordinatedRoundState.BEHIND_ROUNDS_TO_GROW);
        Assertions.assertEquals(List.of(3, 3, 6, 6, 12, 12, 24, 24, 48, 48), runBehindRounds(48, 10));
        Assertions.assertEquals(List.of(3, 3, 6, 6, 12, 12, 24, 24, 40, 40), runBehindRounds(40, 10));
    }

    // the parallelism of each of rounds that all commit with data left
    private static List<Integer> runBehindRounds(int max, int rounds) {
        CoordinatedRoundState state = new CoordinatedRoundState();
        List<Integer> parallelisms = new ArrayList<>();
        for (int i = 0; i < rounds; i++) {
            parallelisms.add(state.nextRoundParallelism(3, max));
            state.onRoundCommitted(i, false);
            state.onTxnVisible(i);
        }
        return parallelisms;
    }

    @Test
    public void testACaughtUpRoundStartsTheCountOver() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        Assertions.assertEquals(3, state.nextRoundParallelism(3, 48));
        state.onRoundCommitted(1, false);
        state.onRoundCommitted(2, true);
        state.onRoundCommitted(3, false);
        Assertions.assertEquals(3, state.nextRoundParallelism(3, 48));
        state.onRoundCommitted(4, false);
        Assertions.assertEquals(6, state.nextRoundParallelism(3, 48));

        // a paused or rescheduled job starts the count over too
        state.onRoundCommitted(5, false);
        state.reset();
        state.onRoundCommitted(6, false);
        Assertions.assertEquals(6, state.nextRoundParallelism(3, 48));
        state.onRoundCommitted(7, false);
        Assertions.assertEquals(12, state.nextRoundParallelism(3, 48));
    }

    // A round that finds no free slot is scheduled again and asks for its parallelism again; it still counts once.
    @Test
    public void testARoundScheduledAgainCountsOnce() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        Assertions.assertEquals(3, state.nextRoundParallelism(3, 48));
        state.onRoundCommitted(1, false);
        for (int i = 0; i < 5; i++) {
            Assertions.assertEquals(3, state.nextRoundParallelism(3, 48));
        }
        state.onRoundCommitted(2, false);
        Assertions.assertEquals(6, state.nextRoundParallelism(3, 48));
        Assertions.assertEquals(6, state.nextRoundParallelism(3, 48));
    }

    // A job that stays caught up gives back a quarter of its instances every few rounds, at least one, down to one.
    @Test
    public void testParallelismShrinksWhenTheJobStaysCaughtUp() {
        Assertions.assertEquals(3, CoordinatedRoundState.CAUGHT_UP_ROUNDS_TO_SHRINK);
        CoordinatedRoundState state = new CoordinatedRoundState();
        Assertions.assertEquals(48, state.nextRoundParallelism(48, 48));
        Assertions.assertEquals(List.of(48, 48, 48, 36, 36, 36, 27, 27, 27, 21, 21, 21), runCaughtUpRounds(state, 12));

        CoordinatedRoundState small = new CoordinatedRoundState();
        Assertions.assertEquals(3, small.nextRoundParallelism(3, 5));
        Assertions.assertEquals(List.of(3, 3, 3, 2, 2, 2, 1, 1, 1, 1), runCaughtUpRounds(small, 10));
    }

    // A round that leaves data behind starts the caught-up count over.
    @Test
    public void testARoundBehindStartsTheShrinkCountOver() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        Assertions.assertEquals(8, state.nextRoundParallelism(8, 8));
        state.onRoundCommitted(1, true);
        state.onRoundCommitted(2, true);
        state.onRoundCommitted(3, false);
        state.onRoundCommitted(4, true);
        state.onRoundCommitted(5, true);
        Assertions.assertEquals(8, state.nextRoundParallelism(8, 8));
        state.onRoundCommitted(6, true);
        Assertions.assertEquals(6, state.nextRoundParallelism(8, 8));
    }

    // After the parallelism had to grow, the job shrinks back no further than one above the parallelism it grew from,
    // which was too few, until it stayed caught up for SHRINK_FLOOR_ROUNDS rounds.
    @Test
    public void testShrinkingStopsAboveTheParallelismTheJobGrewFrom() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        Assertions.assertEquals(6, state.nextRoundParallelism(6, 48));
        state.onRoundCommitted(1, false);
        state.onRoundCommitted(2, false);
        Assertions.assertEquals(12, state.nextRoundParallelism(6, 48));
        List<Integer> parallelisms = runCaughtUpRounds(state, CoordinatedRoundState.SHRINK_FLOOR_ROUNDS - 1);
        Assertions.assertEquals(List.of(12, 12, 12, 9, 9, 9, 7, 7, 7, 7), parallelisms.subList(0, 10));
        Assertions.assertEquals(7, (int) parallelisms.get(parallelisms.size() - 1));
        // the floor expires: the job shrinks on
        Assertions.assertEquals(List.of(7, 7, 7, 6, 6, 6), runCaughtUpRounds(state, 6));
    }

    // A job shrinks no further than the instances its rate needs at SAFE_ROWS_PER_INSTANCE and SAFE_BYTES_PER_INSTANCE
    // each: 600k rows per second keep 12 instances, 64MB per second keep 4.
    @Test
    public void testShrinkingKeepsTheInstancesTheRateNeeds() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        Assertions.assertEquals(48, state.nextRoundParallelism(48, 48));
        Assertions.assertEquals(List.of(48, 48, 48, 36, 36, 36, 27, 27, 27, 21, 21, 21, 16, 16, 16, 12, 12, 12, 12, 12,
                12), runCaughtUpRounds(state, 21, 600000, 0));

        CoordinatedRoundState wide = new CoordinatedRoundState();
        Assertions.assertEquals(8, wide.nextRoundParallelism(8, 8));
        Assertions.assertEquals(List.of(8, 8, 8, 6, 6, 6, 5, 5, 5, 4, 4, 4, 4),
                runCaughtUpRounds(wide, 13, 1000, 64 << 20));
    }

    // The parallelism grows to what the rate of the last round needs at SAFE_ROWS_PER_INSTANCE each, within the maximum.
    @Test
    public void testParallelismGrowsToWhatTheRateNeeds() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        Assertions.assertEquals(3, state.nextRoundParallelism(3, 48));
        state.onRoundPace(true, 600000, 0, 1000);
        Assertions.assertEquals(12, state.nextRoundParallelism(3, 48));
        Assertions.assertEquals(5, new CoordinatedRoundState().nextRoundParallelism(5, 5));
        CoordinatedRoundState capped = new CoordinatedRoundState();
        Assertions.assertEquals(3, capped.nextRoundParallelism(3, 5));
        capped.onRoundPace(true, 600000, 0, 1000);
        Assertions.assertEquals(5, capped.nextRoundParallelism(3, 5));
        // a light job stays where it is
        CoordinatedRoundState light = new CoordinatedRoundState();
        Assertions.assertEquals(3, light.nextRoundParallelism(3, 48));
        light.onRoundPace(true, 20000, 0, 1000);
        Assertions.assertEquals(3, light.nextRoundParallelism(3, 48));
    }

    // The instances a rate needs keep each under SAFE_ROWS_PER_INSTANCE, counting the groups of the most partitions.
    @Test
    public void testTheInstancesARateNeedsCountTheLargestPartitionGroups() {
        Assertions.assertEquals(22, CoordinatedRoundState.neededParallelism(1_000_000, 0, 64));
        Assertions.assertEquals(20, CoordinatedRoundState.neededParallelism(1_000_000, 0, 0));
        Assertions.assertEquals(13, CoordinatedRoundState.neededParallelism(600_000, 0, 64));
        Assertions.assertEquals(16, CoordinatedRoundState.neededParallelism(800_000, 0, 64));
        Assertions.assertEquals(1, CoordinatedRoundState.neededParallelism(20_000, 0, 64));
        Assertions.assertEquals(0, CoordinatedRoundState.neededParallelism(0, 0, 64));
        // a partition takes more than an instance loads: one instance each
        Assertions.assertEquals(64, CoordinatedRoundState.neededParallelism(5_000_000, 0, 64));
        Assertions.assertEquals(4, CoordinatedRoundState.neededParallelism(1000, 64 << 20, 64));

        CoordinatedRoundState state = new CoordinatedRoundState();
        Assertions.assertEquals(3, state.nextRoundParallelism(3, 48, 64));
        state.onRoundPace(true, 1_000_000, 0, 1000);
        Assertions.assertEquals(22, state.nextRoundParallelism(3, 48, 64));
        // nor does it shrink below them
        for (int i = 0; i < CoordinatedRoundState.CAUGHT_UP_ROUNDS_TO_SHRINK * 4; i++) {
            state.onRoundCommitted(i, true, false, 1_000_000, 0);
            state.onTxnVisible(i);
            Assertions.assertEquals(22, state.nextRoundParallelism(3, 48, 64));
        }
    }

    // A round that left more data than it consumed doubles the parallelism for the next round at once.
    @Test
    public void testARoundFarBehindDoublesAtOnce() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        Assertions.assertEquals(3, state.nextRoundParallelism(3, 48));
        state.onRoundCommitted(1, false, true, 100000, 0);
        Assertions.assertEquals(6, state.nextRoundParallelism(3, 48));
        state.onRoundCommitted(2, false, false, 100000, 0);
        Assertions.assertEquals(6, state.nextRoundParallelism(3, 48));
        state.onRoundCommitted(3, false, true, 100000, 0);
        Assertions.assertEquals(12, state.nextRoundParallelism(3, 48));
    }

    // A caught-up job consumes in each round about as long as its instances take to consume a window's data.
    @Test
    public void testACaughtUpRoundConsumesAboutAsLongAsItsDataTakes() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        // the pace is unknown, or the job is behind: a whole window
        Assertions.assertEquals(15000, state.drainConsumeMs(15000, 1));
        state.onRoundPace(false, 4000, 0, 1000);
        Assertions.assertEquals(15000, state.drainConsumeMs(15000, 1));
        Assertions.assertEquals(1000, state.getLastConsumeEndMs());

        // 4000 rows a second, 60000 a window, take one instance 0.3s at DRAIN_ROWS_PER_INSTANCE, plus the margin
        state.onRoundPace(true, 4000, 0, 2000);
        Assertions.assertEquals(1300, state.drainConsumeMs(15000, 1));
        // never under MIN_DRAIN_CONSUME_MS, never over the window
        state.onRoundPace(true, 1, 0, 3000);
        Assertions.assertEquals(CoordinatedRoundState.MIN_DRAIN_CONSUME_MS, state.drainConsumeMs(15000, 1));
        state.onRoundPace(true, 600000, 0, 4000);
        Assertions.assertEquals(15000, state.drainConsumeMs(15000, 3));
        Assertions.assertEquals(8500, state.drainConsumeMs(15000, 6));
        // the instance of the most partitions takes the longest: 1M rows a second over 64 partitions, 4 of which take
        // an instance 4.69s of a window at DRAIN_ROWS_PER_INSTANCE, 3 take it 3.52s
        state.onRoundPace(true, 1_000_000, 0, 4500);
        Assertions.assertEquals(5687, state.drainConsumeMs(15000, 4, 64));
        Assertions.assertEquals(4515, state.drainConsumeMs(15000, 3, 64));
        // wide rows take longer by their bytes
        state.onRoundPace(true, 1000, 32 << 20, 5000);
        Assertions.assertEquals(8500, state.drainConsumeMs(15000, 1));
        // a round that cannot tell yet leaves whether the job caught up as the round before it told, until it can
        state.onRoundPace(null, 4000, 0, 6000);
        Assertions.assertEquals(1300, state.drainConsumeMs(15000, 1));
        state.onRoundCatchUp(false, 6000);
        Assertions.assertEquals(15000, state.drainConsumeMs(15000, 1));
        state.onRoundPace(true, 4000, 0, 7000);
        state.reset();
        Assertions.assertEquals(15000, state.drainConsumeMs(15000, 1));
        Assertions.assertEquals(-1, state.getLastConsumeEndMs());
    }

    // A source that sends most of its messages to a few partitions: the instance that consumes them takes the longest,
    // by their share of the rows of the last round, and no less than by the share of its partitions.
    @Test
    public void testACaughtUpRoundLastsAsLongAsItsHeaviestInstanceTakes() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        List<Set<Integer>> groups = List.of(Set.of(0, 3, 6), Set.of(1, 4, 7), Set.of(2, 5));
        state.onRoundPace(true, 50000, 0, 1000);
        // the rows of the partitions are unknown: 3 of the 8 partitions take an instance 1.41s of a window at
        // DRAIN_ROWS_PER_INSTANCE, plus the margin
        Assertions.assertEquals(2406, state.drainConsumeMs(15000, groups, 8));
        Assertions.assertEquals(state.drainConsumeMs(15000, 3, 8), state.drainConsumeMs(15000, groups, 8));

        // 90% of the rows go to partition 0: its instance takes 93% of them, 3.48s of a window
        Map<Integer, Long> skewed = rowsOfPartitions(8, 14285);
        skewed.put(0, 900000L);
        state.onRoundPartitionRows(skewed);
        Assertions.assertEquals(4482, state.drainConsumeMs(15000, groups, 8));
        // a round that consumed nothing leaves the rows of the round before it
        state.onRoundPartitionRows(rowsOfPartitions(8, 0));
        Assertions.assertEquals(4482, state.drainConsumeMs(15000, groups, 8));
        // rows spread evenly: by the partitions
        state.onRoundPartitionRows(rowsOfPartitions(8, 1000));
        Assertions.assertEquals(2406, state.drainConsumeMs(15000, groups, 8));
        // a partition the last round did not consume, such as a new one, counts by the partitions
        state.onRoundPartitionRows(skewed);
        Assertions.assertEquals(state.drainConsumeMs(15000, 4, 16),
                state.drainConsumeMs(15000, List.of(Set.of(8, 9, 10, 11), Set.of(12, 13, 14, 15)), 16));

        // the job behind: a whole window
        state.onRoundCatchUp(false, 2000);
        Assertions.assertEquals(15000, state.drainConsumeMs(15000, groups, 8));
        // a paused or rescheduled job forgets the rows
        state.reset();
        state.onRoundPace(true, 50000, 0, 3000);
        Assertions.assertEquals(2406, state.drainConsumeMs(15000, groups, 8));
    }

    private static Map<Integer, Long> rowsOfPartitions(int partitionNum, long rows) {
        Map<Integer, Long> partitionRows = new HashMap<>();
        for (int partition = 0; partition < partitionNum; partition++) {
            partitionRows.put(partition, rows);
        }
        return partitionRows;
    }

    // A round tells whether the job caught up once it committed, which may be after a later round's data is written:
    // what the later round told is kept. A round that aborted with data starts the job over with a whole window, which
    // what a round before it tells later does not change; one that found no data changes nothing.
    @Test
    public void testTheLatestRoundThatCanTellSaysWhetherTheJobCaughtUp() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        state.onRoundPace(true, 4000, 0, 1000);
        state.onRoundPace(true, 4000, 0, 2000);
        state.onRoundCatchUp(false, 1000);
        Assertions.assertEquals(1300, state.drainConsumeMs(15000, 1));
        state.onRoundCatchUp(false, 2000);
        Assertions.assertEquals(15000, state.drainConsumeMs(15000, 1));
        state.onRoundCatchUp(true, 2000);
        Assertions.assertEquals(1300, state.drainConsumeMs(15000, 1));

        state.onRoundWritten(1);
        state.onRoundAborted(1, false, 3000);
        Assertions.assertEquals(1300, state.drainConsumeMs(15000, 1));
        state.onRoundWritten(2);
        state.onRoundAborted(2, true, 4000);
        Assertions.assertEquals(0, state.getUncommittedRoundNum());
        Assertions.assertEquals(15000, state.drainConsumeMs(15000, 1));
        state.onRoundCatchUp(true, 2000);
        Assertions.assertEquals(15000, state.drainConsumeMs(15000, 1));
        state.onRoundPace(true, 4000, 0, 5000);
        Assertions.assertEquals(1300, state.drainConsumeMs(15000, 1));
    }

    // the parallelism of each of rounds that all commit caught up at these rates
    private static List<Integer> runCaughtUpRounds(CoordinatedRoundState state, int rounds, double rowsPerSecond,
                                                   double bytesPerSecond) {
        List<Integer> parallelisms = new ArrayList<>();
        for (int i = 0; i < rounds; i++) {
            parallelisms.add(state.nextRoundParallelism(1, 48));
            state.onRoundCommitted(2000 + i, true, false, rowsPerSecond, bytesPerSecond);
            state.onTxnVisible(2000 + i);
        }
        return parallelisms;
    }

    // the parallelism of each of rounds that all commit caught up
    private static List<Integer> runCaughtUpRounds(CoordinatedRoundState state, int rounds) {
        List<Integer> parallelisms = new ArrayList<>();
        for (int i = 0; i < rounds; i++) {
            parallelisms.add(state.nextRoundParallelism(1, 48));
            state.onRoundCommitted(1000 + i, true);
            state.onTxnVisible(1000 + i);
        }
        return parallelisms;
    }

    // The next round starts while at most MAX_UNCOMMITTED_ROUNDS rounds wait to commit, the round before it included,
    // which asks once it is written, and fewer than MAX_INVISIBLE_ROUNDS committed rounds wait to become visible.
    @Test
    public void testHowManyRoundsMayWait() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        Assertions.assertTrue(state.canStartNextRound());
        for (int i = 1; i <= CoordinatedRoundState.MAX_UNCOMMITTED_ROUNDS; i++) {
            state.onRoundWritten(i);
            Assertions.assertTrue(state.canStartNextRound());
        }
        state.onRoundWritten(100);
        Assertions.assertFalse(state.canStartNextRound());
        Assertions.assertEquals(CoordinatedRoundState.MAX_UNCOMMITTED_ROUNDS + 1, state.getUncommittedRoundNum());

        // an aborted round waits no more
        state.onRoundAborted(100, true, 0);
        Assertions.assertTrue(state.canStartNextRound());

        // committed rounds that wait to become visible hold the next round back too
        state.onRoundCommitted(1, true);
        Assertions.assertTrue(state.canStartNextRound());
        state.onRoundCommitted(2, true);
        Assertions.assertFalse(state.canStartNextRound());
        state.onTxnVisible(1);
        Assertions.assertTrue(state.canStartNextRound());

        state.reset();
        Assertions.assertEquals(0, state.getUncommittedRoundNum());
    }

    // The highest slowdown factor seen lately sizes the rounds, until SLOWDOWN_MEMORY_MS passed without one as high.
    @Test
    public void testTheHighestRecentSlowdownSizesTheRounds() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        long memory = CoordinatedRoundState.SLOWDOWN_MEMORY_MS;
        Assertions.assertEquals(0, state.rememberSlowdownFactor(0, 1000), 0.001);
        Assertions.assertEquals(12, state.rememberSlowdownFactor(12, 2000), 0.001);
        // a dip does not count yet
        Assertions.assertEquals(12, state.rememberSlowdownFactor(0, 2000 + memory / 2), 0.001);
        Assertions.assertEquals(12, state.rememberSlowdownFactor(3, 2000 + memory), 0.001);
        // a higher one replaces it at once, a lower one once the memory passed
        Assertions.assertEquals(15, state.rememberSlowdownFactor(15, 3000 + memory), 0.001);
        Assertions.assertEquals(2, state.rememberSlowdownFactor(2, 4000 + 2 * memory), 0.001);
    }

    // Once the highest factor leaves the window, the highest one seen since sizes the rounds: a dip right after it
    // does not hide a factor almost as high seen shortly before.
    @Test
    public void testAnExpiredPeakLeavesTheHighestFactorSeenSince() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        long memory = CoordinatedRoundState.SLOWDOWN_MEMORY_MS;
        Assertions.assertEquals(10, state.rememberSlowdownFactor(10, 0), 0.001);
        Assertions.assertEquals(10, state.rememberSlowdownFactor(9, memory - 1000), 0.001);
        Assertions.assertEquals(9, state.rememberSlowdownFactor(0, memory + 1000), 0.001);
        // until that one leaves the window too
        Assertions.assertEquals(0, state.rememberSlowdownFactor(0, 2 * memory), 0.001);
    }

    @Test
    public void testBackoffDoublesUpToTheLimitAndSuccessResetsIt() {
        Config.routine_load_max_backoff_interval_second = 10;
        CoordinatedRoundState state = new CoordinatedRoundState();
        Assertions.assertEquals(200, state.getEffectiveIntervalMs(200, 15000));

        state.onRoundFailed();
        Assertions.assertEquals(1000, state.getEffectiveIntervalMs(200, 15000));
        state.onRoundFailed();
        Assertions.assertEquals(2000, state.getEffectiveIntervalMs(200, 15000));
        state.onRoundFailed();
        Assertions.assertEquals(4000, state.getEffectiveIntervalMs(200, 15000));
        for (int i = 0; i < 100; i++) {
            state.onRoundFailed();
        }
        Assertions.assertEquals(10000, state.getEffectiveIntervalMs(200, 15000));
        Assertions.assertEquals(103, state.getConsecutiveFailures());
        // never shorter than the load interval
        Assertions.assertEquals(30000, state.getEffectiveIntervalMs(30000, 15000));

        state.onRoundCommitted(1, false);
        Assertions.assertEquals(0, state.getConsecutiveFailures());
        Assertions.assertEquals(200, state.getEffectiveIntervalMs(200, 15000));
    }

    // Rounds that ran out of time, as while the object storage is slow, back off at most a window while the failures
    // are all such rounds, and halve how long the rounds after them consume, down to MIN_CONSUME_AFTER_TIMEOUT_MS; the
    // rounds that commit afterwards double it back to the window.
    @Test
    public void testRoundsThatRanOutOfTimeBackOffAWindowAndConsumeLess() {
        Config.routine_load_max_backoff_interval_second = 60;
        CoordinatedRoundState state = new CoordinatedRoundState();
        Assertions.assertEquals(3000, state.consumeMsAfterTimeouts(3000, 3000));
        state.onRoundFailed(true, 3000);
        Assertions.assertEquals(1000, state.getEffectiveIntervalMs(200, 3000));
        Assertions.assertEquals(1500, state.consumeMsAfterTimeouts(3000, 3000));
        // a round sized shorter stays so
        Assertions.assertEquals(1200, state.consumeMsAfterTimeouts(1200, 3000));
        state.onRoundFailed(true, 1500);
        Assertions.assertEquals(2000, state.getEffectiveIntervalMs(200, 3000));
        Assertions.assertEquals(750, state.consumeMsAfterTimeouts(3000, 3000));
        for (int i = 0; i < 6; i++) {
            state.onRoundFailed(true, 750);
        }
        // never more than the window of 3s, where other failures back off up to 60s; never under 500ms
        Assertions.assertEquals(3000, state.getEffectiveIntervalMs(200, 3000));
        Assertions.assertEquals(5000, state.getEffectiveIntervalMs(5000, 3000));
        Assertions.assertEquals(CoordinatedRoundState.MIN_CONSUME_AFTER_TIMEOUT_MS,
                state.consumeMsAfterTimeouts(3000, 3000));
        // a failure of another kind among them: the backoff of other failures, and the rounds stay short
        state.onRoundFailed(false, 500);
        Assertions.assertEquals(60000, state.getEffectiveIntervalMs(200, 3000));
        Assertions.assertEquals(500, state.consumeMsAfterTimeouts(3000, 3000));
        state.onRoundFailed(true, 500);
        Assertions.assertEquals(60000, state.getEffectiveIntervalMs(200, 3000));

        // each round that commits doubles how long the next one may consume, until the window
        state.onRoundCommitted(1L);
        Assertions.assertEquals(200, state.getEffectiveIntervalMs(200, 3000));
        Assertions.assertEquals(1000, state.consumeMsAfterTimeouts(3000, 3000));
        state.onRoundCommitted(2L);
        Assertions.assertEquals(2000, state.consumeMsAfterTimeouts(3000, 3000));
        state.onRoundCommitted(3L);
        Assertions.assertEquals(3000, state.consumeMsAfterTimeouts(3000, 3000));
        state.onRoundFailed(false, 3000);
        Assertions.assertEquals(3000, state.consumeMsAfterTimeouts(3000, 3000));

        // a failure without a consume time, as when the transaction timed out before the round ran, still backs off
        // within the window; a paused or rescheduled job starts over
        state.onRoundCommitted(4L);
        state.onRoundFailed(true, -1L);
        Assertions.assertEquals(1000, state.getEffectiveIntervalMs(200, 3000));
        Assertions.assertEquals(3000, state.consumeMsAfterTimeouts(3000, 3000));
        state.onRoundFailed(true, 3000);
        state.reset();
        Assertions.assertEquals(200, state.getEffectiveIntervalMs(200, 3000));
        Assertions.assertEquals(3000, state.consumeMsAfterTimeouts(3000, 3000));
    }

    // The backoff starts at 1s, so rounds that ran out of time in a window shorter than that back off 1s, not the
    // window.
    @Test
    public void testRoundsThatRanOutOfTimeInAWindowUnderASecondBackOffASecond() {
        Config.routine_load_max_backoff_interval_second = 60;
        CoordinatedRoundState state = new CoordinatedRoundState();
        state.onRoundFailed(true, 400);
        Assertions.assertEquals(1000, state.getEffectiveIntervalMs(200, 400));
        state.onRoundFailed(true, 400);
        Assertions.assertEquals(1000, state.getEffectiveIntervalMs(200, 400));
    }

    @Test
    public void testTheNextRoundWaitsForTheRoundsCommittedBefore() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        state.onRoundCommitted(1, false);
        Assertions.assertTrue(state.isOnlyCommittedTxn(1));

        // round 2 commits while round 1 is not visible yet
        state.onRoundCommitted(2, false);
        Assertions.assertFalse(state.isOnlyCommittedTxn(2));

        state.onTxnVisible(1);
        Assertions.assertTrue(state.isOnlyCommittedTxn(2));
        state.onTxnVisible(2);

        state.onRoundCommitted(3, false);
        state.reset();
        state.onRoundCommitted(4, false);
        Assertions.assertTrue(state.isOnlyCommittedTxn(4));
    }

    @Test
    public void testGroupNodesAndLastRound() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        Assertions.assertNull(state.getGroupNode(0));
        state.setGroupNode(0, 10001L);
        Assertions.assertEquals(10001L, state.getGroupNode(0));

        Assertions.assertNull(state.getLastExecutionPath());
        state.onRoundScheduled(RoutineLoadExecutionMode.COORDINATED, 3);
        Assertions.assertEquals(RoutineLoadExecutionMode.COORDINATED, state.getLastExecutionPath());
        Assertions.assertEquals(3, state.getLastInstanceNum());
    }

    @Test
    public void testTheWrittenPartitionsAreAnUnmodifiableCopy() {
        CoordinatedRoundState state = new CoordinatedRoundState();
        Assertions.assertTrue(state.getWrittenPartitionIds().isEmpty());

        Set<Long> partitionIds = new HashSet<>(Set.of(1L, 2L));
        state.setWrittenPartitionIds(partitionIds);
        // a later change to the caller's set does not reach the state
        partitionIds.add(3L);
        Assertions.assertEquals(Set.of(1L, 2L), state.getWrittenPartitionIds());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> state.getWrittenPartitionIds().add(4L));
    }

    @Test
    public void testRoundsAndBackoffsAreCounted() {
        MetricRepo.init();
        long coordinatedRounds = MetricRepo.COUNTER_ROUTINE_LOAD_COORDINATED_ROUNDS.getValue();
        long classicRounds = MetricRepo.COUNTER_ROUTINE_LOAD_CLASSIC_ROUNDS.getValue();
        long backoffs = MetricRepo.COUNTER_ROUTINE_LOAD_ROUND_BACKOFFS.getValue();

        CoordinatedRoundState state = new CoordinatedRoundState();
        state.onRoundScheduled(RoutineLoadExecutionMode.COORDINATED, 2);
        state.onRoundScheduled(RoutineLoadExecutionMode.COORDINATED, 2);
        state.onRoundScheduled(RoutineLoadExecutionMode.CLASSIC, 1);
        // both a failed round and one that ran out of time back off
        state.onRoundFailed();
        state.onRoundFailed(true, 1000L);

        Assertions.assertEquals(coordinatedRounds + 2,
                MetricRepo.COUNTER_ROUTINE_LOAD_COORDINATED_ROUNDS.getValue().longValue());
        Assertions.assertEquals(classicRounds + 1, MetricRepo.COUNTER_ROUTINE_LOAD_CLASSIC_ROUNDS.getValue().longValue());
        Assertions.assertEquals(backoffs + 2, MetricRepo.COUNTER_ROUTINE_LOAD_ROUND_BACKOFFS.getValue().longValue());
    }
}
