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

import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;

import java.util.List;
import java.util.Set;

/**
 * A scan row count estimated from the per-partition ANALYZE rows, with the conjuncts it accounts for. The source
 * reports them itself: only the conjuncts on {@code coveredPartitionColumns} (the partition columns whose
 * per-partition rows it used) are in {@code appliedConjuncts}; a conjunct on another partition column is left to the
 * optimizer's selectivity.
 *
 * @param rows                    the rows the applied conjuncts leave
 * @param appliedConjuncts        conjuncts of the scan predicate (the same objects) the row count includes
 * @param coveredPartitionColumns lower-cased partition columns whose per-partition rows the count used
 * @param rowsEstimated           the count includes rows appended since ANALYZE that the applied conjuncts did not
 *                                filter (an upper bound of what they select there), so it is not exact as a whole
 */
public record PartitionRowsEstimate(double rows, List<ScalarOperator> appliedConjuncts,
                                    Set<String> coveredPartitionColumns, boolean rowsEstimated) {
    public PartitionRowsEstimate {
        appliedConjuncts = List.copyOf(appliedConjuncts);
        coveredPartitionColumns = Set.copyOf(coveredPartitionColumns);
    }
}
