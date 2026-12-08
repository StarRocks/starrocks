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

package com.starrocks.connector.statistics;

import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.AppliedConjunctResolver;

import java.util.Set;
import java.util.function.Predicate;

/**
 * The row count of statistics estimated from per-partition ANALYZE rows
 * ({@link Statistics.StatsSource#ANALYZE_PARTITIONS}) applied exactly the conjuncts {@link PartitionAnalyzedRows}
 * handles on the table's partition columns.
 */
public class AnalyzedPartitionAppliedConjunctResolver implements AppliedConjunctResolver {
    @Override
    public Predicate<ScalarOperator> resolve(LogicalScanOperator scan, Statistics scanStatistics,
                                             SessionVariable sessionVariable) {
        Set<String> partitionColumns = scan.getTable().getPartitionColumnGranules().keySet();
        return conjunct -> PartitionAnalyzedRows.isHandled(conjunct, partitionColumns);
    }
}
