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
     * Whether the partition values of the table decide the conjunct, as the optimizer's applied-conjunct contract
     * needs it: a prunable comparison of a bare partition column. Compound predicates and function or cast operands
     * may be converted by Iceberg, but would stay in the optimizer's selectivity.
     */
    public static boolean resolvedByPartitionValues(ScalarOperator conjunct, IcebergTable table) {
        return !conjunct.getChildren().isEmpty() && conjunct.getChild(0).isColumnRef()
                && ListPartitionPruner.canPruneWithConjunct(conjunct)
                && table.getPartitionColumnNames().stream()
                .anyMatch(name -> name.equalsIgnoreCase(((ColumnRefOperator) conjunct.getChild(0)).getName()));
    }
}
