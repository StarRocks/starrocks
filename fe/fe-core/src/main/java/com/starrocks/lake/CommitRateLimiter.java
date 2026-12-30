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

import com.google.common.base.Preconditions;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.lake.compaction.CompactionMgr;
import com.starrocks.lake.compaction.PartitionIdentifier;
import com.starrocks.lake.compaction.PartitionStatistics;
import com.starrocks.lake.compaction.Quantiles;
import com.starrocks.transaction.CommitRateExceededException;
import com.starrocks.transaction.TransactionState;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import javax.validation.constraints.NotNull;

public class CommitRateLimiter {
    private static final Logger LOG = LogManager.getLogger(CommitRateLimiter.class);

    private final CompactionMgr compactionMgr;
    private final TransactionState transactionState;
    private final long tableId;

    /**
     * Creates a CommitRateLimiter object.
     *
     * @param compactionMgr    The CompactionMgr object used for compacting the lake table. Must not be null.
     * @param transactionState The TransactionState object representing the current transaction state. Must not be null.
     * @param tableId          The id of the table to which the commit rate limiter is applied.
     *
     */
    public CommitRateLimiter(@NotNull CompactionMgr compactionMgr, @NotNull TransactionState transactionState, long tableId) {
        this.compactionMgr = Objects.requireNonNull(compactionMgr, "compactionMgr is null");
        this.transactionState = Objects.requireNonNull(transactionState, "transactionState is null");
        this.tableId = tableId;
    }

    // Minimum absolute time allowed to commit the transaction
    private static long getAllowCommitTime(TransactionState txnState, double compactionScore) {
        Preconditions.checkState(txnState.getWriteDurationMs() >= 0);
        return txnState.getWriteEndTimeMs() +
                delayTimeMs(txnState.getWriteDurationMs(), compactionScore, slowdownThreshold(), slowdownRatio());
    }

    // How many milliseconds to delay before committing
    private static long delayTimeMs(long writeDuration, double compactionScore, double slowdownThreshold,
                                    double slowdownRatio) {
        if (compactionScore <= slowdownThreshold) {
            return 0;
        }
        return (long) (writeDuration * (compactionScore - slowdownThreshold) * slowdownRatio);
    }

    // The compaction score above which commits are delayed while the ingestion slowdown is on.
    public static double slowdownThreshold() {
        return Math.max(Config.lake_ingest_slowdown_threshold, Config.lake_compaction_score_selector_min_score);
    }

    private static double slowdownRatio() {
        return Config.lake_ingest_slowdown_ratio;
    }

    /**
     * A partition whose compaction score makes the commit path reject commits into it.
     */
    public record RejectingPartition(long partitionId, double compactionScore, long upperBound) {
    }

    /**
     * The first partition of the table whose compaction score makes {@link #check} reject a commit into it, or empty
     * when none does. Mirrors the commit path: the limiter runs only when lake_enable_ingest_slowdown is on
     * (LakeTableTxnStateListener.preCommit), it rejects only above a positive upper bound, a partition without a
     * compaction score yet is not throttled, and only partitions the table still has are checked. The caller holds
     * the table's read or write lock while this reads the partitions and their scores.
     */
    public static Optional<RejectingPartition> findPartitionRejectingCommits(@NotNull CompactionMgr compactionMgr,
                                                                             long dbId, @NotNull OlapTable table) {
        if (!Config.lake_enable_ingest_slowdown) {
            return Optional.empty();
        }
        long upperBound = compactionScoreUpperBound();
        if (upperBound <= 0) {
            return Optional.empty();
        }
        long tableId = table.getId();
        for (PhysicalPartition partition : table.getAllPhysicalPartitions()) {
            long partitionId = partition.getId();
            Quantiles compactionScore = getCompactionScore(compactionMgr, dbId, tableId, partitionId);
            if (compactionScore != null && compactionScore.getMax() > upperBound) {
                return Optional.of(new RejectingPartition(partitionId, compactionScore.getMax(), upperBound));
            }
        }
        return Optional.empty();
    }

    // 0 means no limit
    static long compactionScoreUpperBound() {
        long upper = Config.lake_compaction_score_upper_bound;
        return upper <= 0 ? 0 : (long) Math.max(upper, Config.lake_compaction_score_selector_min_score);
    }

    /**
     * Returns how many times its write duration a commit into a partition with this compaction score is delayed: 0
     * below the slowdown threshold, or while the slowdown is off. A load that wants its commit to make the timeout of
     * its transaction can size its writes by it.
     */
    public static double commitDelayFactor(double compactionScore) {
        if (!slowdownDelaysCommits() || compactionScore <= slowdownThreshold()) {
            return 0;
        }
        return (compactionScore - slowdownThreshold()) * slowdownRatio();
    }

    // Whether the ingestion slowdown delays any commit now; while it does not, commitDelayFactor is 0 for every score.
    public static boolean slowdownDelaysCommits() {
        return Config.lake_enable_ingest_slowdown && slowdownRatio() > 0;
    }

    /**
     * Whether a commit into a partition with this compaction score is delayed or rejected right now, i.e. whether
     * loads already feel the score. Mirrors the commit path: the limiter only runs when lake_enable_ingest_slowdown
     * is on (LakeTableTxnStateListener.preCommit), a commit is delayed only above the slowdown threshold with a
     * positive slowdown ratio, and rejected only above a positive upper bound.
     */
    public static boolean throttlesIngestion(double compactionScore) {
        if (!Config.lake_enable_ingest_slowdown) {
            return false;
        }
        boolean delayed = compactionScore > slowdownThreshold() && slowdownRatio() > 0;
        long upperBound = compactionScoreUpperBound();
        boolean rejected = upperBound > 0 && compactionScore > upperBound;
        return delayed || rejected;
    }

    /**
     * Checks the commit rate for the given partition IDs and throws a CommitRateExceededException if necessary.
     *
     * @param partitionIds the set of physical partition IDs to check. Must not be null.
     * @throws CommitFailedException       if the allow commit time exceeds the transaction timeout
     * @throws CommitRateExceededException if the commit rate exceeds the threshold
     */
    public void check(@NotNull Set<Long> partitionIds, long currentTimeMs)
            throws CommitRateExceededException, CommitFailedException {
        Preconditions.checkNotNull(partitionIds, "partitionIds is null");
        // Does not limit the commit rate of compaction transactions, nor of an online-rewrite alter's shadow
        // rewrite. Compaction is skipped on a table under that alter (see CompactionScheduler), so only the
        // rewrite finishing lets the score come down: delaying it parks the single alter scheduler thread
        // while concurrent loads keep raising the score, and the upper bound below then rejects it outright.
        TransactionState.LoadJobSourceType sourceType = transactionState.getSourceType();
        if (sourceType == TransactionState.LoadJobSourceType.LAKE_COMPACTION
                || sourceType == TransactionState.LoadJobSourceType.SHADOW_REWRITE) {
            return;
        }

        updateWriteDuration(transactionState);
        setAllowCommitTimeOnce(partitionIds);

        long txnId = transactionState.getTransactionId();
        long abortTime = transactionState.getTimeoutDeadlineMs();

        if (transactionState.getAllowCommitTimeMs() >= abortTime) {
            transactionState.clearTemporaryReason();
            throw new CommitFailedException("Txn " + txnId + " timed out due to ingestion slowdown", txnId);
        }
        if (transactionState.getAllowCommitTimeMs() > currentTimeMs) {
            LOG.info("delay commit of txn {} for {}ms, write took {}ms", transactionState.getTransactionId(),
                    transactionState.getAllowCommitTimeMs() - currentTimeMs,
                    transactionState.getWriteDurationMs());
            // it will show in `show proc '/transactions/xxx/running'`
            transactionState.setTemporaryReason("Partition's compaction score is larger than " + slowdownThreshold() +
                    ", delay commit for " + (transactionState.getAllowCommitTimeMs() - currentTimeMs) + "ms." +
                    " You can try to increase compaction concurrency.");
            throw new CommitRateExceededException(txnId, transactionState.getAllowCommitTimeMs());
        }
        transactionState.clearTemporaryReason();
        long upperBound = compactionScoreUpperBound();
        if (upperBound > 0) {
            Optional<Pair<Long, Double>> partitionAndScore = anyCompactionScoreExceedsUpperBound(partitionIds, upperBound);
            if (partitionAndScore.isPresent()) {
                Pair<Long, Double> pair = partitionAndScore.get();
                throw new CommitFailedException("Failed to load data into partition " + pair.first
                        + ", because of too large compaction score, current/limit: " + pair.second
                        + "/" + upperBound + ". You can reduce the loading job concurrency, " 
                        + "or increase compaction concurrency", txnId);
            }
        }
    }

    private void updateWriteDuration(@NotNull TransactionState txnState) {
        if (txnState.getWriteDurationMs() < 0) {
            txnState.setWriteDurationMs(Math.max(txnState.getWriteEndTimeMs() - txnState.getPrepareTime(), 0));
        }
    }

    private void setAllowCommitTimeOnce(@NotNull Set<Long> partitionIds) {
        if (transactionState.getAllowCommitTimeMs() < 0) {
            long maxScorePartitionId = -1;
            double maxCompactionScore = 0;
            for (Long partitionId : partitionIds) {
                double compactionScore = getPartitionCompactionScore(partitionId);
                if (compactionScore > maxCompactionScore) {
                    maxScorePartitionId = partitionId;
                    maxCompactionScore = compactionScore;
                }
            }
            long allowCommitTime = getAllowCommitTime(transactionState, maxCompactionScore);
            transactionState.setAllowCommitTimeMs(allowCommitTime);
            if (allowCommitTime > transactionState.getWriteEndTimeMs()) {
                LOG.info("txn {} commit is delayed {}ms after write end, because compaction score {} of partition {}"
                                + " in table {} exceeds the slowdown threshold {}, write took {}ms",
                        transactionState.getTransactionId(), allowCommitTime - transactionState.getWriteEndTimeMs(),
                        maxCompactionScore, maxScorePartitionId, tableId, slowdownThreshold(),
                        transactionState.getWriteDurationMs());
            }
        }
    }

    // partitionId is a physical partition id, the key under which compaction statistics are recorded
    private double getPartitionCompactionScore(@NotNull Long partitionId) {
        Quantiles compactionScore = getCompactionScore(compactionMgr, transactionState.getDbId(), tableId, partitionId);
        if (compactionScore == null) {
            // Expected only before the partition's first load becomes visible. Anything else means the lookup key
            // does not match the one the statistics were recorded under, and the partition escapes throttling.
            LOG.info("txn {} found no compaction score for partition {} in table {}, its commit is not throttled"
                            + " by this partition", transactionState.getTransactionId(), partitionId, tableId);
            return 0;
        }
        return compactionScore.getMax();
    }

    private static Quantiles getCompactionScore(CompactionMgr compactionMgr, long dbId, long tableId, long partitionId) {
        PartitionStatistics statistics = compactionMgr.getStatistics(new PartitionIdentifier(dbId, tableId, partitionId));
        return statistics == null ? null : statistics.getCompactionScore();
    }

    // Returns the first partition id and its compaction score that exceeds the upper bound
    private Optional<Pair<Long, Double>> anyCompactionScoreExceedsUpperBound(@NotNull Set<Long> partitionIds, long upperBound) {
        for (Long partitionId : partitionIds) {
            double compactionScore = getPartitionCompactionScore(partitionId);
            if (compactionScore > upperBound) {
                return Optional.of(new Pair<>(partitionId, compactionScore));
            }
        }
        return Optional.empty();
    }
}
