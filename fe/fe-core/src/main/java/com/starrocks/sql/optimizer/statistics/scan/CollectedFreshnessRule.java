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

package com.starrocks.sql.optimizer.statistics.scan;

import com.starrocks.connector.statistics.TableChangesSince;

/**
 * Accounts for what was written to a table since the statistics a row count was collected from, for every policy
 * alike: the source counts the analyzed partitions and reports
 * {@link PartitionRowsEstimate.AnalyzedPartitionFreshness}, and this rule decides what that count is worth for the
 * table version being read.
 * <ul>
 *   <li>Nothing written since: the count stands. When no analyzed partition matches, nothing else can either: one
 *       row.</li>
 *   <li>Something written since, to a table partitioned by several columns: a partition added inside every column's
 *       analyzed values would go unnoticed, so the count cannot answer.</li>
 *   <li>Only rows appended, and a conjunct may reach a partition ANALYZE has not seen: the count plus the appended
 *       rows, an upper bound of what it can select there. The count is then an estimate as a whole
 *       ({@link PartitionRowsEstimate#rowsEstimated()}).</li>
 *   <li>Otherwise (the conjuncts stay inside the analyzed values): the count stands when some analyzed partition
 *       matches. When the changes are unknown, a conjunct that may reach a partition ANALYZE has not seen cannot be
 *       answered.</li>
 * </ul>
 * Returns a declined estimate when the count cannot answer, so the policy falls back to the next source.
 */
public final class CollectedFreshnessRule {
    private CollectedFreshnessRule() {
    }

    /**
     * Whether {@link #apply} declines any count reported with these changes, before the source counts anything: the
     * source checks it to skip the work, the decision stays here.
     *
     * @param reachesUnanalyzed some conjunct may select a value in a partition ANALYZE has not seen; false when the
     *                          source has not looked yet
     */
    public static boolean declines(TableChangesSince changes, boolean severalPartitionColumns,
                                   boolean reachesUnanalyzed) {
        return declineReason(changes, severalPartitionColumns, reachesUnanalyzed) != null;
    }

    /** Why {@link #declines} declines; null when it does not. */
    public static DeclineReason declineReason(TableChangesSince changes, boolean severalPartitionColumns,
                                              boolean reachesUnanalyzed) {
        if (changes.isUnchanged()) {
            return null;
        }
        // a partition written since that the count cannot see: one inside every column's analyzed values, or one
        // past them with no appended row count to bound it
        if (severalPartitionColumns || reachesUnanalyzed && changes.appendedRows() <= 0) {
            return changes.isUnknown() ? DeclineReason.STALE_UNKNOWN : DeclineReason.STALE_PARTITIONS;
        }
        return null;
    }

    /**
     * The count {@code estimate} is worth for the table version read; a declined estimate when it cannot answer.
     * A missing or declined estimate is returned as it is.
     */
    public static PartitionRowsEstimate apply(PartitionRowsEstimate estimate) {
        if (!PartitionRowsEstimate.answers(estimate)) {
            return estimate;
        }
        PartitionRowsEstimate.AnalyzedPartitionFreshness freshness = estimate.freshness();
        TableChangesSince changes = freshness.changes();
        if (changes.isUnchanged()) {
            return estimate.rows() > 0 ? estimate : estimate.withRows(1, false);
        }
        DeclineReason reason =
                declineReason(changes, freshness.severalPartitionColumns(), freshness.reachesUnanalyzed());
        if (reason != null) {
            return PartitionRowsEstimate.declined(reason);
        }
        if (freshness.reachesUnanalyzed()) {
            return estimate.withRows(estimate.rows() + changes.appendedRows(), true);
        }
        return estimate.rows() > 0 ? estimate : PartitionRowsEstimate.declined(DeclineReason.NO_MATCH);
    }
}
