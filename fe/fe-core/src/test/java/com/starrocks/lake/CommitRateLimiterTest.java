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

package com.starrocks.lake;

import com.google.common.collect.Lists;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.common.Config;
import com.starrocks.common.util.ThreadUtil;
import com.starrocks.lake.compaction.CompactionMgr;
import com.starrocks.lake.compaction.PartitionIdentifier;
import com.starrocks.lake.compaction.Quantiles;
import com.starrocks.transaction.CommitRateExceededException;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import mockit.Mock;
import mockit.MockUp;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class CommitRateLimiterTest {
    private final long dbId = 1;
    private final long tableId = 2;
    private final long timeoutMs = 60_000;
    private CompactionMgr compactionMgr;
    private TransactionState transactionState;
    private CommitRateLimiter limiter;
    private final double ratio;
    private final double threshold;

    public CommitRateLimiterTest() {
        ratio = Config.lake_ingest_slowdown_ratio;
        threshold = Config.lake_ingest_slowdown_threshold;
    }

    @BeforeEach
    public void before() {
        compactionMgr = new CompactionMgr();
        transactionState = new TransactionState(dbId, Lists.newArrayList(tableId), 123456L, "label", null,
                TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK, null, 0, timeoutMs);
        limiter = new CommitRateLimiter(compactionMgr, transactionState, tableId);
    }

    @Test
    public void testEmptyPartitionList() throws CommitRateExceededException {
        long currentTimeMs = System.currentTimeMillis();
        transactionState.setPrepareTime(currentTimeMs - 10_000);
        transactionState.setWriteEndTimeMs(currentTimeMs);

        limiter.check(Collections.emptySet(), currentTimeMs);
        Assertions.assertEquals(transactionState.getWriteEndTimeMs(), transactionState.getAllowCommitTimeMs());
    }

    @Test
    public void testNotThrottled() throws CommitRateExceededException {
        long partitionId = 54321;
        Set<Long> partitions = new HashSet<>(Collections.singletonList(partitionId));

        long currentTimeMs = System.currentTimeMillis();
        transactionState.setPrepareTime(currentTimeMs - 100);
        transactionState.setWriteEndTimeMs(currentTimeMs);

        Assertions.assertTrue(ratio > 0.01);
        Assertions.assertTrue(threshold > 0);

        compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, partitionId), 3, currentTimeMs,
                Quantiles.compute(Lists.newArrayList(threshold)));

        limiter.check(partitions, currentTimeMs);
        Assertions.assertEquals(transactionState.getWriteEndTimeMs(), transactionState.getAllowCommitTimeMs());
    }

    @Test
    public void testThrottled() {
        long partitionId = 54321;
        Set<Long> partitions = new HashSet<>(Collections.singletonList(partitionId));

        long currentTimeMs = System.currentTimeMillis();
        transactionState.setPrepareTime(currentTimeMs - 100);
        transactionState.setWriteEndTimeMs(currentTimeMs);

        Assertions.assertTrue(ratio > 0.01);
        Assertions.assertTrue(threshold > 0);

        compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, partitionId), 3, currentTimeMs,
                Quantiles.compute(Lists.newArrayList(threshold + 1.0)));

        CommitRateExceededException e1 =
                Assertions.assertThrows(CommitRateExceededException.class, () -> limiter.check(partitions, currentTimeMs));
        Assertions.assertTrue(e1.getAllowCommitTime() > currentTimeMs);

        // test retry after compaction score changed
        compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, partitionId), 4, currentTimeMs,
                Quantiles.compute(Lists.newArrayList(threshold + 10.0)));

        CommitRateExceededException e2 =
                Assertions.assertThrows(CommitRateExceededException.class, () -> limiter.check(partitions, currentTimeMs));
        // allowCommitTime will not be affected by new compaction score
        Assertions.assertEquals(e1.getAllowCommitTime(), e2.getAllowCommitTime());
    }

    @Test
    public void testDelayTime() {
        long partitionId = 54321;
        Set<Long> partitions = new HashSet<>(Collections.singletonList(partitionId));

        long writeDurationMs = 10000;
        long currentTimeMs = System.currentTimeMillis();
        transactionState.setPrepareTime(currentTimeMs - 100);
        transactionState.setWriteEndTimeMs(currentTimeMs);
        transactionState.setWriteDurationMs(writeDurationMs);

        Assertions.assertTrue(ratio > 0.01);
        Assertions.assertTrue(threshold > 0);

        compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, partitionId), 3, currentTimeMs,
                Quantiles.compute(Lists.newArrayList(threshold + 1.0)));

        CommitRateExceededException e1 =
                Assertions.assertThrows(CommitRateExceededException.class, () -> limiter.check(partitions, currentTimeMs));
        Assertions.assertTrue(e1.getAllowCommitTime() > currentTimeMs);
        Assertions.assertEquals(currentTimeMs + writeDurationMs * 1.0 * ratio, e1.getAllowCommitTime(), 0.1);

        // test retry after compaction score changed
        compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, partitionId), 4, currentTimeMs,
                Quantiles.compute(Lists.newArrayList(threshold + 10.0)));

        CommitRateExceededException e2 =
                Assertions.assertThrows(CommitRateExceededException.class, () -> limiter.check(partitions, currentTimeMs));
        // allowCommitTime will be affected by new compaction score
        Assertions.assertEquals(e1.getAllowCommitTime(), e2.getAllowCommitTime());
    }

    @Test
    public void testAborted() {
        long partitionId = 54321;
        Set<Long> partitions = new HashSet<>(Collections.singletonList(partitionId));

        long currentTimeMs = System.currentTimeMillis();
        transactionState.setPrepareTime(currentTimeMs - timeoutMs);
        transactionState.setWriteEndTimeMs(currentTimeMs);

        Assertions.assertTrue(ratio > 0.01);
        Assertions.assertTrue(threshold > 0);

        compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, partitionId), 3, currentTimeMs,
                Quantiles.compute(Lists.newArrayList(threshold + 10.0)));

        CommitFailedException e1 =
                Assertions.assertThrows(CommitFailedException.class, () -> limiter.check(partitions, currentTimeMs));
        Assertions.assertTrue(e1.getMessage().contains("timed out"));
    }

    @Test
    public void testPreparedTransactionUsesPreparedDeadline() {
        long partitionId = 54321;
        Set<Long> partitions = new HashSet<>(Collections.singletonList(partitionId));

        long currentTimeMs = System.currentTimeMillis();
        transactionState.setPrepareTime(currentTimeMs - timeoutMs);
        transactionState.setWriteEndTimeMs(currentTimeMs);
        transactionState.setWriteDurationMs(1_000);
        transactionState.setTransactionStatus(TransactionStatus.PREPARED);
        transactionState.setPreparedTimeAndTimeout(currentTimeMs, timeoutMs);

        Assertions.assertTrue(ratio > 0.01);
        Assertions.assertTrue(threshold > 0);

        compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, partitionId), 3, currentTimeMs,
                Quantiles.compute(Lists.newArrayList(threshold + 1.0)));

        Assertions.assertThrows(CommitRateExceededException.class, () -> limiter.check(partitions, currentTimeMs));
    }

    @Test
    public void testPreparedTransactionAbortedAtPreparedDeadline() {
        long partitionId = 54321;
        Set<Long> partitions = new HashSet<>(Collections.singletonList(partitionId));

        long currentTimeMs = System.currentTimeMillis();
        transactionState.setPrepareTime(currentTimeMs - 100);
        transactionState.setWriteEndTimeMs(currentTimeMs);
        transactionState.setWriteDurationMs(1_000);
        transactionState.setTransactionStatus(TransactionStatus.PREPARED);
        transactionState.setPreparedTimeAndTimeout(currentTimeMs - timeoutMs, timeoutMs);

        Assertions.assertTrue(ratio > 0.01);
        Assertions.assertTrue(threshold > 0);

        compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, partitionId), 3, currentTimeMs,
                Quantiles.compute(Lists.newArrayList(threshold + 1.0)));

        CommitFailedException e =
                Assertions.assertThrows(CommitFailedException.class, () -> limiter.check(partitions, currentTimeMs));
        Assertions.assertTrue(e.getMessage().contains("timed out"));
    }

    @Test
    public void testOnePhasePreparedTransactionUsesOriginalDeadline() {
        long currentTimeMs = System.currentTimeMillis();
        transactionState.setPrepareTime(currentTimeMs - timeoutMs + 1_000);
        transactionState.setWriteEndTimeMs(currentTimeMs);
        transactionState.setWriteDurationMs(1_000);
        transactionState.setAllowCommitTimeMs(currentTimeMs + 2_000);
        transactionState.setTransactionStatus(TransactionStatus.PREPARED);
        transactionState.setPreparedTimeAndTimeout(
                currentTimeMs, timeoutMs, TransactionState.TxnPrepareMode.INTERNAL_ONE_PHASE);

        CommitFailedException e = Assertions.assertThrows(
                CommitFailedException.class, () -> limiter.check(Collections.emptySet(), currentTimeMs));
        Assertions.assertTrue(e.getMessage().contains("timed out"));
    }

    @Test
    public void testSuccessfulRetryClearsTemporaryReason() throws CommitRateExceededException {
        long partitionId = 54321;
        Set<Long> partitions = new HashSet<>(Collections.singletonList(partitionId));

        long currentTimeMs = System.currentTimeMillis();
        transactionState.setPrepareTime(currentTimeMs - 100);
        transactionState.setWriteEndTimeMs(currentTimeMs);
        transactionState.setReason("unrelated reason");

        compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, partitionId), 3, currentTimeMs,
                Quantiles.compute(Lists.newArrayList(threshold + 1.0)));

        CommitRateExceededException e = Assertions.assertThrows(
                CommitRateExceededException.class, () -> limiter.check(partitions, currentTimeMs));
        Assertions.assertTrue(transactionState.getReason().contains("delay commit"));

        limiter.check(partitions, e.getAllowCommitTime());
        Assertions.assertEquals("unrelated reason", transactionState.getReason());
    }

    @Test
    public void testPartitionHasNoStatistics() throws CommitRateExceededException {
        long partitionId = 54321;
        Set<Long> partitions = new HashSet<>(Collections.singletonList(partitionId));

        long currentTimeMs = System.currentTimeMillis();
        transactionState.setPrepareTime(currentTimeMs - 100);
        transactionState.setWriteEndTimeMs(currentTimeMs);

        Assertions.assertTrue(ratio > 0.01);
        Assertions.assertTrue(threshold > 0);

        limiter.check(partitions, currentTimeMs);
        Assertions.assertEquals(transactionState.getWriteEndTimeMs(), transactionState.getAllowCommitTimeMs());
    }

    @Test
    public void testCompactionTxn() throws CommitRateExceededException {
        long partitionId = 54321;
        long currentTimeMs = System.currentTimeMillis();
        Set<Long> partitions = new HashSet<>(Collections.singletonList(partitionId));

        transactionState = new TransactionState(dbId, Lists.newArrayList(tableId), 123456L, "label", null,
                TransactionState.LoadJobSourceType.LAKE_COMPACTION, null, 0, timeoutMs);

        transactionState.setPrepareTime(currentTimeMs - 100);
        transactionState.setWriteEndTimeMs(currentTimeMs);

        limiter = new CommitRateLimiter(compactionMgr, transactionState, tableId);

        Assertions.assertTrue(ratio > 0.01);
        Assertions.assertTrue(threshold > 0);

        compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, partitionId), 3, currentTimeMs,
                Quantiles.compute(Lists.newArrayList(threshold + 100)));

        limiter.check(partitions, currentTimeMs);
    }

    @Test
    public void testShadowRewriteTxn() throws CommitRateExceededException {
        long partitionId = 54321;
        long currentTimeMs = System.currentTimeMillis();
        Set<Long> partitions = new HashSet<>(Collections.singletonList(partitionId));

        new MockUp<CommitRateLimiter>() {
            @Mock
            long compactionScoreUpperBound() {
                return (long) (threshold + 10);
            }
        };
        // Above both the slowdown threshold and the upper bound, as on a table whose compaction is skipped
        // while an online-rewrite schema change runs.
        compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, partitionId), 3, currentTimeMs,
                Quantiles.compute(Lists.newArrayList(threshold + 20)));

        // A client load is delayed, then rejected by the upper bound.
        transactionState.setPrepareTime(currentTimeMs - 100);
        transactionState.setWriteEndTimeMs(currentTimeMs);
        CommitRateExceededException e =
                Assertions.assertThrows(CommitRateExceededException.class, () -> limiter.check(partitions, currentTimeMs));
        Assertions.assertThrows(CommitFailedException.class, () -> limiter.check(partitions, e.getAllowCommitTime()));

        // The rewrite commits right away, even after a write long enough to be delayed past its own timeout.
        TransactionState rewriteTxn = new TransactionState(dbId, Lists.newArrayList(tableId), 123457L, "rewrite",
                null, TransactionState.LoadJobSourceType.SHADOW_REWRITE, null, 0, timeoutMs);
        rewriteTxn.setPrepareTime(currentTimeMs - 50_000);
        rewriteTxn.setWriteEndTimeMs(currentTimeMs);
        new CommitRateLimiter(compactionMgr, rewriteTxn, tableId).check(partitions, currentTimeMs);
        Assertions.assertEquals(-1, rewriteTxn.getAllowCommitTimeMs());
    }

    @Test
    public void testCompactionUpperBoundLimit01() {
        long partitionId = 54321;
        Set<Long> partitions = new HashSet<>(Collections.singletonList(partitionId));

        long currentTimeMs = System.currentTimeMillis();
        transactionState.setPrepareTime(currentTimeMs - 100);
        transactionState.setWriteEndTimeMs(currentTimeMs);

        Assertions.assertTrue(ratio > 0.01);
        Assertions.assertTrue(threshold > 0);

        new MockUp<CommitRateLimiter>() {
            @Mock
            long compactionScoreUpperBound() {
                return (long) (threshold - 10);
            }
        };

        // lake_compaction_score_upper_bound < compactionScore < lake_ingest_slowdown_threshold
        double compactionScore = threshold - 5;
        compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, partitionId), 3, currentTimeMs,
                Quantiles.compute(Lists.newArrayList(compactionScore)));

        Assertions.assertThrows(CommitFailedException.class, () -> limiter.check(partitions, currentTimeMs));
    }

    @Test
    public void testCompactionUpperBoundLimit02() {
        long partitionId = 54321;
        Set<Long> partitions = new HashSet<>(Collections.singletonList(partitionId));

        long currentTimeMs = System.currentTimeMillis();
        transactionState.setPrepareTime(currentTimeMs - 100);
        transactionState.setWriteEndTimeMs(currentTimeMs);

        Assertions.assertTrue(ratio > 0.01);
        Assertions.assertTrue(threshold > 0);

        new MockUp<CommitRateLimiter>() {
            @Mock
            long compactionScoreUpperBound() {
                return (long) (threshold + 10);
            }
        };

        // lake_ingest_slowdown_threshold < compactionScore < lake_compaction_score_upper_bound
        double compactionScore = threshold + 5;
        compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, partitionId), 3, currentTimeMs,
                Quantiles.compute(Lists.newArrayList(compactionScore)));

        // Commit should be denied by lake_ingest_slowdown_threshold
        CommitRateExceededException e =
                Assertions.assertThrows(CommitRateExceededException.class, () -> limiter.check(partitions, currentTimeMs));

        ThreadUtil.sleepAtLeastIgnoreInterrupts(e.getAllowCommitTime() - currentTimeMs);
        long newCurrentTimeMs = System.currentTimeMillis();

        // Update the compaction score, make it greater than the lake_compaction_score_upper_bound
        compactionScore = threshold + 15;
        compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, partitionId), 4, newCurrentTimeMs,
                Quantiles.compute(Lists.newArrayList(compactionScore)));

        // This time commit should be denied by the lake_compaction_score_upper_bound
        Assertions.assertThrows(CommitFailedException.class,
                () -> limiter.check(partitions, newCurrentTimeMs));
    }

    @Test
    public void testThrottlesIngestion() {
        boolean oldSlowdown = Config.lake_enable_ingest_slowdown;
        long oldThreshold = Config.lake_ingest_slowdown_threshold;
        double oldMinScore = Config.lake_compaction_score_selector_min_score;
        double oldRatio = Config.lake_ingest_slowdown_ratio;
        long oldUpperBound = Config.lake_compaction_score_upper_bound;
        try {
            Config.lake_enable_ingest_slowdown = true;
            Config.lake_ingest_slowdown_threshold = 100;
            Config.lake_compaction_score_selector_min_score = 10;
            Config.lake_ingest_slowdown_ratio = 0.1;
            Config.lake_compaction_score_upper_bound = 2000;
            // Commits are delayed only above the slowdown threshold.
            Assertions.assertFalse(CommitRateLimiter.throttlesIngestion(100));
            Assertions.assertTrue(CommitRateLimiter.throttlesIngestion(101));

            // Without a positive ratio nothing is delayed, but commits are still rejected above the upper bound.
            Config.lake_ingest_slowdown_ratio = 0;
            Assertions.assertFalse(CommitRateLimiter.throttlesIngestion(101));
            Assertions.assertFalse(CommitRateLimiter.throttlesIngestion(2000));
            Assertions.assertTrue(CommitRateLimiter.throttlesIngestion(2001));
            Config.lake_compaction_score_upper_bound = 0;
            Assertions.assertFalse(CommitRateLimiter.throttlesIngestion(5000));

            // With ingestion slowdown disabled the limiter does not run at all.
            Config.lake_ingest_slowdown_ratio = 0.1;
            Config.lake_compaction_score_upper_bound = 2000;
            Config.lake_enable_ingest_slowdown = false;
            Assertions.assertFalse(CommitRateLimiter.throttlesIngestion(5000));
        } finally {
            Config.lake_enable_ingest_slowdown = oldSlowdown;
            Config.lake_ingest_slowdown_threshold = oldThreshold;
            Config.lake_compaction_score_selector_min_score = oldMinScore;
            Config.lake_ingest_slowdown_ratio = oldRatio;
            Config.lake_compaction_score_upper_bound = oldUpperBound;
        }
    }

    @Test
    public void testCommitDelayFactor() {
        boolean oldSlowdown = Config.lake_enable_ingest_slowdown;
        long oldThreshold = Config.lake_ingest_slowdown_threshold;
        double oldMinScore = Config.lake_compaction_score_selector_min_score;
        double oldRatio = Config.lake_ingest_slowdown_ratio;
        try {
            Config.lake_enable_ingest_slowdown = true;
            Config.lake_ingest_slowdown_threshold = 100;
            Config.lake_compaction_score_selector_min_score = 10;
            Config.lake_ingest_slowdown_ratio = 0.1;
            // no delay up to the threshold, then (score - threshold) * ratio times the write duration
            Assertions.assertEquals(0, CommitRateLimiter.commitDelayFactor(100), 1e-9);
            Assertions.assertEquals(5.0, CommitRateLimiter.commitDelayFactor(150), 1e-9);
            // the threshold is never below the score at which compaction selects a partition
            Config.lake_compaction_score_selector_min_score = 200;
            Assertions.assertEquals(0, CommitRateLimiter.commitDelayFactor(150), 1e-9);
            Assertions.assertEquals(1.0, CommitRateLimiter.commitDelayFactor(210), 1e-9);
            // nothing is delayed without a positive ratio, or with the slowdown off
            Config.lake_ingest_slowdown_ratio = 0;
            Assertions.assertEquals(0, CommitRateLimiter.commitDelayFactor(1000), 1e-9);
            Config.lake_ingest_slowdown_ratio = 0.1;
            Config.lake_enable_ingest_slowdown = false;
            Assertions.assertEquals(0, CommitRateLimiter.commitDelayFactor(1000), 1e-9);
        } finally {
            Config.lake_enable_ingest_slowdown = oldSlowdown;
            Config.lake_ingest_slowdown_threshold = oldThreshold;
            Config.lake_compaction_score_selector_min_score = oldMinScore;
            Config.lake_ingest_slowdown_ratio = oldRatio;
        }
    }

    /**
     * A lake alter that waits for earlier transactions is cancelled once a partition of its table rejects commits
     * (LakeAlterWaitGuard), so the lookup must find a partition exactly where check() rejects a commit into it.
     */
    @Test
    public void testFindPartitionRejectingCommits() {
        boolean oldSlowdown = Config.lake_enable_ingest_slowdown;
        double oldRatio = Config.lake_ingest_slowdown_ratio;
        double oldMinScore = Config.lake_compaction_score_selector_min_score;
        long oldUpperBound = Config.lake_compaction_score_upper_bound;
        try {
            Config.lake_enable_ingest_slowdown = true;
            // No delay, so that check() goes on to the upper bound.
            Config.lake_ingest_slowdown_ratio = 0;
            Config.lake_compaction_score_selector_min_score = 10;
            Config.lake_compaction_score_upper_bound = 100;
            long now = System.currentTimeMillis();
            transactionState.setPrepareTime(now - 100);
            transactionState.setWriteEndTimeMs(now);

            OlapTable table = mock(OlapTable.class);
            when(table.getId()).thenReturn(tableId);
            PhysicalPartition atBound = new PhysicalPartition(3L, 3L);
            PhysicalPartition aboveBound = new PhysicalPartition(6L, 6L);
            when(table.getAllPhysicalPartitions()).thenReturn(List.of(atBound, aboveBound));
            // Neither a partition without statistics nor one at the bound rejects commits.
            Assertions.assertTrue(
                    CommitRateLimiter.findPartitionRejectingCommits(compactionMgr, dbId, table).isEmpty());
            compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, 3), 2, now,
                    new Quantiles(1.0, 1.0, 100.0));
            Assertions.assertTrue(
                    CommitRateLimiter.findPartitionRejectingCommits(compactionMgr, dbId, table).isEmpty());
            // Scores recorded under a different table or database do not count, even for the same partition id.
            compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId + 1, 6), 2, now,
                    new Quantiles(1.0, 1.0, 500.0));
            compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId + 1, tableId, 6), 2, now,
                    new Quantiles(1.0, 1.0, 500.0));
            Assertions.assertTrue(
                    CommitRateLimiter.findPartitionRejectingCommits(compactionMgr, dbId, table).isEmpty());

            // Above the bound check() rejects a commit into the partition, and the lookup finds it.
            compactionMgr.handleLoadingFinished(new PartitionIdentifier(dbId, tableId, 6), 2, now,
                    new Quantiles(1.0, 1.0, 101.0));
            Assertions.assertThrows(CommitFailedException.class, () -> limiter.check(Set.of(6L), now));
            Assertions.assertEquals(new CommitRateLimiter.RejectingPartition(6, 101.0, 100),
                    CommitRateLimiter.findPartitionRejectingCommits(compactionMgr, dbId, table).orElseThrow());

            // A partition the table no longer has, dropped or replaced by TRUNCATE, keeps its statistics until the
            // scheduler cleans them up. It does not count, and the lookup goes on to the partitions the table has.
            when(table.getAllPhysicalPartitions()).thenReturn(List.of(atBound));
            Assertions.assertTrue(
                    CommitRateLimiter.findPartitionRejectingCommits(compactionMgr, dbId, table).isEmpty());

            // The bound is never below the selector's minimum score, as in check().
            Config.lake_compaction_score_upper_bound = 5;
            Assertions.assertEquals(10,
                    CommitRateLimiter.findPartitionRejectingCommits(compactionMgr, dbId, table).orElseThrow().upperBound());

            // Without a positive bound, or with ingestion slowdown off, nothing is rejected.
            when(table.getAllPhysicalPartitions()).thenReturn(List.of(atBound, aboveBound));
            Config.lake_compaction_score_upper_bound = 0;
            Assertions.assertTrue(
                    CommitRateLimiter.findPartitionRejectingCommits(compactionMgr, dbId, table).isEmpty());
            Config.lake_compaction_score_upper_bound = 100;
            Config.lake_enable_ingest_slowdown = false;
            Assertions.assertTrue(
                    CommitRateLimiter.findPartitionRejectingCommits(compactionMgr, dbId, table).isEmpty());
        } finally {
            Config.lake_enable_ingest_slowdown = oldSlowdown;
            Config.lake_ingest_slowdown_ratio = oldRatio;
            Config.lake_compaction_score_selector_min_score = oldMinScore;
            Config.lake_compaction_score_upper_bound = oldUpperBound;
        }
    }
}
