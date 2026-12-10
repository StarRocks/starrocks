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

package com.starrocks.connector.delta;

import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.AppliedConjunctResolver;
import io.delta.kernel.internal.actions.Metadata;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Delta Lake statistics plan files with the scan predicate converted into the kernel predicate. Conjuncts not
 * converted (non-identity cast, long or large IN list, unsupported literal ...) do not prune files, so the row count
 * still includes the rows they filter out. The exception is a string-to-temporal cast on string partition columns,
 * which the connector prunes files with separately.
 */
public final class DeltaLakeAppliedConjunctResolver implements AppliedConjunctResolver {
    // stateless: one instance serves every scan
    public static final DeltaLakeAppliedConjunctResolver INSTANCE = new DeltaLakeAppliedConjunctResolver();

    private DeltaLakeAppliedConjunctResolver() {
    }

    @Override
    public Predicate<ScalarOperator> resolve(LogicalScanOperator scan, Statistics scanStatistics,
                                             SessionVariable sessionVariable) {
        DeltaLakeTable table = (DeltaLakeTable) scan.getTable();
        if (table.getDeltaSnapshot() == null) {
            return null;
        }
        Metadata metadata = table.getDeltaMetadata();
        ScalarOperationToDeltaLakeExpr.DeltaLakeContext context =
                new ScalarOperationToDeltaLakeExpr.DeltaLakeContext(metadata.getSchema(),
                        metadata.getPartitionColNames());
        ScalarOperationToDeltaLakeExpr converter = new ScalarOperationToDeltaLakeExpr();
        // A string-to-temporal cast on string partition columns is not converted, but DeltaLakeMetadata evaluates it
        // against each file's partition values when planning (ExternalScanPredicates.splitStringPartitionCast), so the
        // row count already reflects it.
        Set<String> stringPartitionColumns =
                DeltaLakeMetadata.identityStringPartitionColumns(table, metadata.getPartitionColNames());
        return conjunct -> {
            if (ExternalScanPredicates.containsStringToTemporalCast(conjunct)) {
                List<ColumnRefOperator> refs = conjunct.getColumnRefs();
                return !refs.isEmpty() && refs.stream().allMatch(r ->
                        stringPartitionColumns.contains(StringUtils.lowerCase(r.getName())));
            }
            return converter.canConvert(conjunct, context);
        };
    }
}
