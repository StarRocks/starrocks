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
import com.starrocks.sql.optimizer.Utils;
<<<<<<< HEAD
=======
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
>>>>>>> 8bdde48 ([Refactor] Unify external scan statistics planning across Iceberg and Delta (#86540))
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.transformation.ListPartitionPruner;

import java.util.Locale;
import java.util.Set;

/**
 * What the partitions of an Iceberg table can tell about the conjuncts of a scan predicate, so the file-level
 * statistics source takes these facts from one place and keeps its own rule for what it counts exactly.
 */
public final class IcebergPartitionPredicates {
    private IcebergPartitionPredicates() {
    }

    /**
     * Whether the conjunct falls on partition source columns only ({@code partitionSourceColumns}, lower-cased); a
     * conjunct on other columns, or on none, is left to the selectivity of the counted rows.
     */
    public static boolean onPartitionSourceColumns(ScalarOperator conjunct, Set<String> partitionSourceColumns) {
        return !conjunct.isNotEvalEstimate() && !Utils.extractColumnRef(conjunct).isEmpty()
                && Utils.extractColumnRef(conjunct).stream()
                .allMatch(ref -> partitionSourceColumns.contains(ref.getName().toLowerCase(Locale.ROOT)));
    }

    /**
     * What the partition definitions say about one conjunct of a scan predicate. Every Iceberg statistics source
     * reads these facts from here, then applies its own rule for what it counts exactly:
     * <ul>
     *   <li>the file-level source needs {@link #onSourceColumns()} and {@link #resolvedByPartitionValues()};</li>
     *   <li>the applied conjuncts of a manifest-level row count need {@link #identityInEverySpec()} or
     *       {@link #orderedInEverySpec()} together with {@link #rangeComparison()}.</li>
     * </ul>
     *
     * @param column       the source column the conjunct names, directly or through a cast; null when it names none
     * @param name         the lower-cased name of {@code column}; null when there is none
     * @param bareColumn   the conjunct compares a bare column, not a cast or function of one
     * @param onSourceColumns every column the conjunct uses is a partition source column
     * @param prunable     partition pruning can evaluate the conjunct
     * @param resolvedByPartitionValues a prunable comparison of a bare partition column: the partition values decide
     *                     it, as the optimizer's applied-conjunct contract needs (compound predicates and function
     *                     or cast operands may be converted by Iceberg, but would stay in its selectivity)
     * @param identityInEverySpec the source column is identity-partitioned in every spec
     * @param orderedInEverySpec  the source column is time-transform partitioned in every spec
     * @param rangeComparison     a range comparison of a bare column (see {@link #isRangeComparison})
     */
    public record PartitionConjunct(ColumnRefOperator column, String name, boolean bareColumn,
                                    boolean onSourceColumns, boolean prunable, boolean resolvedByPartitionValues,
                                    boolean identityInEverySpec, boolean orderedInEverySpec,
                                    boolean rangeComparison) {
    }

    /**
     * The facts of one conjunct, with the spec-shared columns computed by the caller; {@code everySpec} may be null
     * when the caller does not need them.
     */
    public static PartitionConjunct classify(ScalarOperator conjunct, IcebergTable table,
                                             ColumnsInEverySpec everySpec, Set<String> partitionSourceColumns) {
        ColumnRefOperator column = sourceColumn(conjunct);
        String name = column == null ? null : StringUtils.lowerCase(column.getName());
        boolean bareColumn = !conjunct.getChildren().isEmpty() && conjunct.getChild(0).isColumnRef();
        boolean prunable = ListPartitionPruner.canPruneWithConjunct(conjunct);
        boolean resolved = bareColumn && prunable && table.getPartitionColumnNames().stream()
                .anyMatch(partition -> partition.equalsIgnoreCase(column.getName()));
        return new PartitionConjunct(column, name, bareColumn,
                onPartitionSourceColumns(conjunct, partitionSourceColumns), prunable, resolved,
                everySpec != null && name != null && everySpec.identity().contains(name),
                everySpec != null && name != null && everySpec.ordered().contains(name),
                isRangeComparison(conjunct));
    }

    /** As {@link #classify(ScalarOperator, IcebergTable, ColumnsInEverySpec, Set)}, reading the source columns. */
    public static PartitionConjunct classify(ScalarOperator conjunct, IcebergTable table,
                                             ColumnsInEverySpec everySpec) {
        return classify(conjunct, table, everySpec, table.getPartitionSourceColumnNames());
    }

    // The source column a comparison names, directly or through a cast; null for anything else (a leaf, a function).
    private static ColumnRefOperator sourceColumn(ScalarOperator conjunct) {
        if (conjunct.getChildren().isEmpty()) {
            return null;
        }
        ScalarOperator operand = conjunct.getChild(0);
        if (operand.isColumnRef()) {
            return (ColumnRefOperator) operand;
        }
        return operand instanceof CastOperator && operand.getChild(0).isColumnRef()
                ? (ColumnRefOperator) operand.getChild(0) : null;
    }
}
