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

import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;

import java.util.function.Predicate;

/**
 * Tells which conjuncts of a scan predicate the row count of the scan's statistics already includes, so that their
 * selectivity is not applied a second time. Each table format owns its resolver: only the format knows how its
 * statistics were planned (which conjuncts pruned whole partitions, files or splits).
 * <p>
 * {@link ScanAppliedConjuncts} calls a resolver only for statistics computed from table metadata
 * ({@link Statistics.StatsSource#TABLE_METADATA}) and only for conjuncts on partition columns that partition pruning
 * can evaluate; a resolver narrows that further.
 */
public interface AppliedConjunctResolver {
    /**
     * @param scan            the scan whose statistics were computed
     * @param scanStatistics  the statistics the scan was given, before its predicate is estimated
     * @param sessionVariable the session's variables, or null when there is no session
     * @return a test accepting the conjuncts whose selectivity the row count already includes, or null when it
     *         includes none
     */
    Predicate<ScalarOperator> resolve(LogicalScanOperator scan, Statistics scanStatistics,
                                      SessionVariable sessionVariable);
}
