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

package com.starrocks.connector.iceberg;

import com.starrocks.catalog.IcebergTable;
import com.starrocks.connector.PartitionCastPredicatePruner;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.AppliedConjunctResolver;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Iceberg prunes by partition transform: a conjunct on the source column of a bucket / truncate / time transform
 * only narrows the row count to whole transformed partitions (a range on a bucket column does not prune at all), so
 * only conjuncts on columns that are identity-partitioned in every partition spec are applied. Conjuncts the Iceberg
 * expression converter rejects are not. A string-to-temporal cast on an identity string partition column is not
 * converted, but the connector prunes with it outside the converted predicate (the partition residual of
 * ExternalScanPredicates.splitStringPartitionCast). It is applied only when that residual prunes on both the
 * manifest and the file path: the CAST(c AS DATETIME) &lt;op&gt; &lt;temporal const&gt; shape the manifest range
 * check handles, on a table without partition transform evolution (whose file partition values are not read).
 * <p>
 * A range comparison (&lt;, &lt;=, &gt;, &gt;=) with a constant on the source column of a year / month / day / hour
 * partition field in every spec is applied too: the row count keeps whole partitions of the range, from file planning
 * or from the manifest extrapolation (IcebergManifestRowFraction). An equality is not: it selects much less than the
 * partition it falls in. With a known column statistic (Iceberg column statistics on) the range is not applied: its
 * min/max still narrows the rows inside the kept partitions.
 */
public final class IcebergAppliedConjunctResolver implements AppliedConjunctResolver {
    // stateless: one instance serves every scan
    public static final IcebergAppliedConjunctResolver INSTANCE = new IcebergAppliedConjunctResolver();

    private IcebergAppliedConjunctResolver() {
    }

    @Override
    public Predicate<ScalarOperator> resolve(LogicalScanOperator scan, Statistics scanStatistics,
                                             SessionVariable sessionVariable) {
        return appliedBy((IcebergTable) scan.getTable(), scanStatistics);
    }

    /**
     * The conjuncts the row count of {@code scanStatistics} (computed by this connector from table metadata)
     * already includes, or null when it includes none.
     */
    public static Predicate<ScalarOperator> appliedBy(IcebergTable table, Statistics scanStatistics) {
        return appliedBy(table, scanStatistics, Set.of());
    }

    /**
     * As {@link #appliedBy(IcebergTable, Statistics)}, for a row count that keeps whole manifests: a conjunct on an
     * identity partition column in {@code multiValuedIdentityColumns} (lower-cased; some counted manifest holds
     * more than one value of it) is not applied, the manifest it keeps holds rows of other partitions too.
     */
    public static Predicate<ScalarOperator> appliedBy(IcebergTable table, Statistics scanStatistics,
                                                      Set<String> multiValuedIdentityColumns) {
        org.apache.iceberg.Table nativeTable;
        try {
            nativeTable = table.getNativeTable();
        } catch (Exception e) {
            return null;
        }
        if (nativeTable == null) {
            return null;
        }
        org.apache.iceberg.Schema schema = nativeTable.schema();
        IcebergPartitionPredicates.ColumnsInEverySpec everySpec =
                IcebergPartitionPredicates.columnsInEverySpec(nativeTable, schema);
        if (everySpec == null || everySpec.isEmpty()) {
            return null;
        }
        Set<String> identityPartitionColumns = everySpec.identity();
        Set<String> orderedPartitionColumns = everySpec.ordered();
        boolean castResidualPrunes = !table.hasPartitionTransformedEvolution();
        ScalarOperatorToIcebergExpr.IcebergContext context =
                new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct());
        ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();
        return conjunct -> {
            // a leaf (TRUE, a bare boolean column) has no operand
            ScalarOperator column = conjunct.getChildren().isEmpty() ? null : conjunct.getChild(0);
            if (column == null
                    || (!column.isColumnRef() && !(column instanceof CastOperator && column.getChild(0).isColumnRef()))) {
                return false;
            }
            ColumnRefOperator ref = column.isColumnRef() ? (ColumnRefOperator) column : column.getChild(0).cast();
            String name = StringUtils.lowerCase(ref.getName());
            if (!identityPartitionColumns.contains(name)) {
                ColumnStatistic columnStatistic = scanStatistics.getColumnStatistics().get(ref);
                return orderedPartitionColumns.contains(name) && column.isColumnRef()
                        && (columnStatistic == null || columnStatistic.isUnknown())
                        && IcebergPartitionPredicates.isRangeComparison(conjunct)
                        && converter.convertStrict(List.of(conjunct), context) != null;
            }
            if (multiValuedIdentityColumns.contains(name)) {
                return false;
            }
            if (ExternalScanPredicates.containsStringToTemporalCast(conjunct)) {
                // the cast column is the identity partition column checked above, the other side a constant
                return castResidualPrunes && PartitionCastPredicatePruner.isRangePrunable(conjunct);
            }
            return converter.convertStrict(List.of(conjunct), context) != null;
        };
    }
}
