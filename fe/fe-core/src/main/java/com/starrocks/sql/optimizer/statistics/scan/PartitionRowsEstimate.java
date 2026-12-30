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
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;

import java.util.List;
import java.util.Set;

/**
 * A scan row count estimated from the per-partition ANALYZE rows, with the conjuncts it accounts for. The source
 * reports them itself: only the conjuncts on {@code coveredPartitionColumns} (the partition columns whose
 * per-partition rows it used) are in {@code appliedConjuncts}; a conjunct on another partition column is left to the
 * optimizer's selectivity.
 * <p>
 * The source counts the analyzed partitions only and reports {@link AnalyzedPartitionFreshness}: what was written
 * since ANALYZE is accounted for by {@link CollectedFreshnessRule}, never by the source.
 *
 * @param rows                    the rows the applied conjuncts leave
 * @param appliedConjuncts        conjuncts of the scan predicate (the same objects) the row count includes
 * @param coveredPartitionColumns lower-cased partition columns whose per-partition rows the count used
 * @param rowsEstimated           the count includes rows written since ANALYZE that the applied conjuncts did not
 *                                filter, so it is not exact as a whole; set by {@link CollectedFreshnessRule}
 * @param freshness               what the table holds beyond the version ANALYZE read
 * @param declinedReason          why the per-partition rows cannot answer for the scan; null when they answer. A
 *                                declined estimate has no rows and applies no conjunct
 */
public record PartitionRowsEstimate(double rows, List<ScalarOperator> appliedConjuncts,
                                    Set<String> coveredPartitionColumns, boolean rowsEstimated,
                                    AnalyzedPartitionFreshness freshness, DeclineReason declinedReason) {
    public PartitionRowsEstimate {
        appliedConjuncts = List.copyOf(appliedConjuncts);
        coveredPartitionColumns = Set.copyOf(coveredPartitionColumns);
    }

    /** A count of the analyzed partitions, with what was written since ANALYZE reported in {@code freshness}. */
    public PartitionRowsEstimate(double rows, List<ScalarOperator> appliedConjuncts,
                                 Set<String> coveredPartitionColumns, boolean rowsEstimated,
                                 AnalyzedPartitionFreshness freshness) {
        this(rows, appliedConjuncts, coveredPartitionColumns, rowsEstimated, freshness, null);
    }

    /** The per-partition rows cannot answer for the scan, for {@code reason}. */
    public static PartitionRowsEstimate declined(DeclineReason reason) {
        return new PartitionRowsEstimate(Double.NaN, List.of(), Set.of(), false, AnalyzedPartitionFreshness.UNCHANGED,
                reason);
    }

    /** Whether the estimate answers for the scan: present and not declined. */
    public static boolean answers(PartitionRowsEstimate estimate) {
        return estimate != null && estimate.declinedReason() == null;
    }

    /** A count of the analyzed partitions whose table version is the one ANALYZE read. */
    public PartitionRowsEstimate(double rows, List<ScalarOperator> appliedConjuncts,
                                 Set<String> coveredPartitionColumns) {
        this(rows, appliedConjuncts, coveredPartitionColumns, false, AnalyzedPartitionFreshness.UNCHANGED);
    }

    PartitionRowsEstimate withRows(double newRows, boolean estimated) {
        return new PartitionRowsEstimate(newRows, appliedConjuncts, coveredPartitionColumns, estimated, freshness,
                declinedReason);
    }

    /**
     * What the table version holds beyond the version ANALYZE read, and what the estimate needs to account for it.
     *
     * @param changes                 what the table format tells was written since ANALYZE
     * @param reachesUnanalyzed       some conjunct may select a value in a partition ANALYZE has not seen
     * @param severalPartitionColumns the table is partitioned by more than one column, so a partition added since
     *                                ANALYZE can sit inside every column's analyzed values
     */
    public record AnalyzedPartitionFreshness(TableChangesSince changes, boolean reachesUnanalyzed,
                                             boolean severalPartitionColumns) {
        public static final AnalyzedPartitionFreshness UNCHANGED =
                new AnalyzedPartitionFreshness(TableChangesSince.UNCHANGED, false, false);
    }
}
