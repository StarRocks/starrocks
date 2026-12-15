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

import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.HudiTable;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.StarRocksExternalTable;
import com.starrocks.catalog.Table;
import com.starrocks.connector.delta.DeltaLakePreimagePredicates;
import com.starrocks.connector.iceberg.ScalarOperatorToIcebergExpr;
import com.starrocks.connector.paimon.PaimonPartitionPredicates;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates;
import com.starrocks.sql.optimizer.rewrite.FunctionPreimage;
import io.delta.kernel.internal.actions.Metadata;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * The scan predicate as the statistics of an Iceberg, Delta Lake or Paimon scan use it. A function predicate with a
 * preimage on a column (e.g. {@code year(c) = 2024}, {@code date_trunc('month', c) IN (...)}) is replaced by that
 * preimage ({@code c >= 2024-01-01 AND c < 2025-01-01}, the OR of the IN list's month ranges): the statistics know
 * how to estimate a range on a column and the source can report a range it counted with, while a function only gets
 * a default selectivity, applied again on a row count the preimage already pruned. The original and its preimage
 * are estimated once, as one of them. The scan itself is unchanged: the backend still evaluates the function.
 * <p>
 * One predicate serves both sides of a scan's statistics: the source counts the rows with it and reports the
 * conjuncts of it its row count includes, and the selectivity of the others is estimated on that row count. A
 * source that counts with the scan's own plan (Paimon) takes the scan predicate and reports the preimages it derives.
 * Each connector derives the preimages it prunes with, on the columns and types it takes them on (Paimon: DATE and a
 * TIMESTAMP of at most microsecond precision), so a preimage never prunes more than the source does.
 */
public final class ScanStatisticsPredicates {
    private ScanStatisticsPredicates() {
    }

    /**
     * The statistics predicate of {@code predicate} for a scan of {@code table}; the predicate itself for another
     * table, with no function predicate whose preimage the connector derives, or with function predicate pruning off.
     * <p>
     * For a scan whose source reports the conjuncts it counted with (Iceberg, Delta Lake, Paimon, Hive, Hudi, and a
     * StarRocks external table, which reports none), a range
     * the optimizer derived from another predicate only to prune ({@link ScalarOperator#isFromPredicateRangeDerive},
     * e.g. {@code p IN ('a', 'b')} from {@code (p = 'a' AND c = 1) OR (p = 'b' AND c = 2)}) is left out: the predicate
     * it comes from is estimated, at the scan or at the join it comes from, so the range would apply its selectivity
     * a second time, whether a source counted with it or the optimizer estimated it. Null when nothing is left.
     */
    public static ScalarOperator estimated(Table table, ScalarOperator predicate) {
        if (predicate == null) {
            return null;
        }
        List<ScalarOperator> conjuncts = Utils.extractConjuncts(predicate);
        if (excludesDerivedRanges(table)) {
            List<ScalarOperator> withoutDerived = conjuncts.stream()
                    .filter(conjunct -> !conjunct.isFromPredicateRangeDerive()).toList();
            if (withoutDerived.size() != conjuncts.size()) {
                conjuncts = withoutDerived;
                predicate = Utils.compoundAnd(withoutDerived);
                if (predicate == null) {
                    return null;
                }
            }
        }
        Function<List<ScalarOperator>, List<ScalarOperator>> preimage = preimages(table);
        if (preimage == null) {
            return predicate;
        }
        // every preimage the source derives from the conjuncts, those of several conjuncts together included
        List<ScalarOperator> derived = preimage.apply(conjuncts);
        if (derived.isEmpty()) {
            return predicate;
        }
        // A conjunct the statistics estimate specially, one not to be estimated, is kept as it is: a preimage of it
        // would be estimated as a new predicate.
        List<ScalarOperator> plain = conjuncts.stream().filter(conjunct -> !conjunct.isNotEvalEstimate()).toList();
        List<ScalarOperator> derivedFromPlain = plain.size() == conjuncts.size() ? derived : preimage.apply(plain);
        List<ScalarOperator> estimated = new ArrayList<>();
        for (ScalarOperator conjunct : conjuncts) {
            List<ScalarOperator> pieces = plain.contains(conjunct)
                    ? replacement(preimage, plain, conjunct, derivedFromPlain) : List.of();
            if (pieces.isEmpty()) {
                addIfAbsent(estimated, conjunct);
            } else {
                pieces.forEach(piece -> addIfAbsent(estimated, piece));
            }
        }
        return Utils.compoundAnd(estimated);
    }

    // What `conjunct` is estimated as: its own preimage, or, for one that has none alone (month(c) = 3), the preimage
    // it derives together with others (year(c) = 2024: the March range, which is exactly the two of them); empty to
    // keep it as it is.
    private static List<ScalarOperator> replacement(Function<List<ScalarOperator>, List<ScalarOperator>> preimage,
                                                    List<ScalarOperator> conjuncts, ScalarOperator conjunct,
                                                    List<ScalarOperator> derived) {
        if (conjunct.getChildren().isEmpty() || !(conjunct.getChild(0) instanceof CallOperator)) {
            return List.of();
        }
        List<ScalarOperator> own = preimage.apply(List.of(conjunct));
        if (!own.isEmpty()) {
            return own;
        }
        List<ScalarOperator> others = new ArrayList<>(conjuncts);
        others.remove(conjunct);
        List<ScalarOperator> withoutIt = preimage.apply(others);
        return derived.stream().filter(piece -> !withoutIt.contains(piece)).toList();
    }

    private static void addIfAbsent(List<ScalarOperator> conjuncts, ScalarOperator conjunct) {
        if (!conjuncts.contains(conjunct)) {
            conjuncts.add(conjunct);
        }
    }

    // Whether the statistics of a scan of `table` come from a source that reports the conjuncts it counted with.
    private static boolean excludesDerivedRanges(Table table) {
        return table instanceof IcebergTable || table instanceof DeltaLakeTable || table instanceof PaimonTable
                || table instanceof HiveTable || table instanceof HudiTable || table instanceof StarRocksExternalTable;
    }

    // The preimages of conjuncts split into conjuncts, as the connector of `table` prunes with them; null for a table
    // whose statistics take the predicate as it is.
    private static Function<List<ScalarOperator>, List<ScalarOperator>> preimages(Table table) {
        try {
            if (table instanceof IcebergTable icebergTable) {
                org.apache.iceberg.Table nativeTable = icebergTable.getNativeTable();
                if (nativeTable == null) {
                    return null;
                }
                FunctionPreimage.ColumnResolver resolver =
                        ScalarOperatorToIcebergExpr.preimageResolver(nativeTable.schema().asStruct());
                return conjuncts -> ExternalScanPredicates.forFileSkipping(ExternalScanPredicates.Connector.ICEBERG,
                        conjuncts, resolver);
            }
            if (table instanceof DeltaLakeTable deltaLakeTable) {
                Metadata metadata = deltaLakeTable.getDeltaMetadata();
                if (metadata == null) {
                    return null;
                }
                return conjuncts -> DeltaLakePreimagePredicates.forFileSkipping(conjuncts, metadata.getSchema());
            }
            if (table instanceof PaimonTable paimonTable) {
                org.apache.paimon.table.Table nativeTable = paimonTable.getNativeTable();
                if (nativeTable == null) {
                    return null;
                }
                return conjuncts -> PaimonPartitionPredicates.preimages(nativeTable, conjuncts);
            }
        } catch (RuntimeException e) {
            // the table's schema could not be read: the statistics take the predicate as it is
            return null;
        }
        return null;
    }
}
