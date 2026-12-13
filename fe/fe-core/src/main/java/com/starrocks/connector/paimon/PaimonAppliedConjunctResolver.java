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

package com.starrocks.connector.paimon;

import com.starrocks.catalog.PaimonTable;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.AppliedConjunctResolver;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.RowType;

import java.util.function.Predicate;

/**
 * Paimon statistics without the table's column statistics count the rows of the splits planned with the scan
 * predicate, and Paimon prunes whole partitions with the converted conjuncts on partition columns. Statistics from the
 * table's column statistics count the whole table and report that they apply no conjunct
 * ({@link Statistics#getAppliedConjuncts()}), so this resolver is not asked for them; with the session switch on but
 * no column statistics in the table, the split-planned count is used and is resolved here. A TIMESTAMP WITH LOCAL TIME ZONE
 * column is excluded: the converter passes the session wall clock as the instant, which is not the BE filter (off by
 * the zone offset, and ambiguous in a DST overlap or gap), so its pruning is not the conjunct's.
 */
public final class PaimonAppliedConjunctResolver implements AppliedConjunctResolver {
    // stateless: one instance serves every scan
    public static final PaimonAppliedConjunctResolver INSTANCE = new PaimonAppliedConjunctResolver();

    private PaimonAppliedConjunctResolver() {
    }

    @Override
    public Predicate<ScalarOperator> resolve(LogicalScanOperator scan, Statistics scanStatistics,
                                             SessionVariable sessionVariable) {
        org.apache.paimon.table.Table nativeTable = ((PaimonTable) scan.getTable()).getNativeTable();
        if (nativeTable == null) {
            return null;
        }
        RowType rowType = nativeTable.rowType();
        PaimonPredicateConverter converter = new PaimonPredicateConverter(rowType);
        return conjunct -> {
            if (!conjunct.getChild(0).isColumnRef()) {
                return false;
            }
            String name = ((ColumnRefOperator) conjunct.getChild(0)).getName();
            if (rowType.getFields().stream().anyMatch(field -> field.name().equals(name) &&
                    field.type().is(DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE))) {
                return false;
            }
            try {
                return converter.convert(conjunct) != null;
            } catch (RuntimeException e) {
                return false;
            }
        };
    }
}
