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

import com.starrocks.common.AnalysisException;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.operator.ScanOperatorPredicates;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;

import java.util.List;
import java.util.function.Predicate;

/**
 * The generic rule for metadata statistics that count the rows of the partitions the scan keeps (the statistics
 * calculator passes their keys once the scan is partition-pruned): a partition conjunct the pruner evaluated is already
 * in the row count. Conjuncts the pruner could not evaluate (noEvalPartitionConjuncts) are not, except a partition
 * expression conjunct it applied exactly (fullyAppliedPartitionConjuncts): the backend still evaluates it, but the kept
 * partitions hold exactly its rows. Hive and Hudi use it.
 */
public final class PrunedPartitionConjunctResolver implements AppliedConjunctResolver {
    public static final PrunedPartitionConjunctResolver INSTANCE = new PrunedPartitionConjunctResolver();

    private PrunedPartitionConjunctResolver() {
    }

    @Override
    public Predicate<ScalarOperator> resolve(LogicalScanOperator scan, Statistics scanStatistics,
                                             SessionVariable sessionVariable) {
        ScanOperatorPredicates predicates;
        try {
            predicates = scan.getScanOperatorPredicates();
        } catch (AnalysisException e) {
            return null;
        }
        if (predicates == null || !predicates.hasPrunedPartition()) {
            return null;
        }
        List<ScalarOperator> partitionConjuncts = predicates.getPartitionConjuncts();
        List<ScalarOperator> noEvalConjuncts = predicates.getNoEvalPartitionConjuncts();
        List<ScalarOperator> fullyApplied = predicates.getFullyAppliedPartitionConjuncts();
        return conjunct -> partitionConjuncts.contains(conjunct)
                && (!noEvalConjuncts.contains(conjunct) || fullyApplied.contains(conjunct));
    }
}
