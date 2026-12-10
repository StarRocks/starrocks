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

import com.starrocks.catalog.OlapTable;
import com.starrocks.common.Pair;
import com.starrocks.connector.delta.DeltaLakeAppliedConjunctResolver;
import com.starrocks.connector.hive.HmsAppliedConjunctResolver;
import com.starrocks.connector.iceberg.IcebergAppliedConjunctResolver;
import com.starrocks.connector.paimon.PaimonAppliedConjunctResolver;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.logical.LogicalDeltaLakeScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalHiveScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalHudiScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalIcebergScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.transformation.ListPartitionPruner;
import com.starrocks.sql.optimizer.statistics.Statistics;
import org.apache.commons.lang3.StringUtils;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

/**
 * The single place that decides which conjuncts of a scan predicate the scan's row count already includes
 * (the "applied" conjuncts). The statistics calculator estimates only the rest, so a partition conjunct is never
 * applied twice. The decision is made per scan from that scan's own statistics:
 * <ul>
 *   <li>statistics from per-partition ANALYZE rows ({@link Statistics.StatsSource#ANALYZE_PARTITIONS}): the
 *       conjuncts those rows were filtered with, as they report them ({@link Statistics#getAppliedConjuncts()});</li>
 *   <li>an OLAP list-partitioned table: the row count is the sum of the selected partitions, so every prunable
 *       partition conjunct;</li>
 *   <li>statistics that report their applied conjuncts ({@link Statistics#getAppliedConjuncts()}): the prunable
 *       partition conjuncts among them, including those the row count includes as an estimate
 *       ({@link Statistics#getEstimatedConjuncts()}), whose selectivity is in the row count all the same;</li>
 *   <li>statistics from table metadata ({@link Statistics.StatsSource#TABLE_METADATA}) of an external table: the
 *       prunable partition conjuncts that the table format's {@link AppliedConjunctResolver} accepts;</li>
 *   <li>anything else (ANALYZE whole-table or default statistics): none.</li>
 * </ul>
 */
public final class ScanAppliedConjuncts {
    // Statistics from table metadata, by scan type. Each format owns its resolver.
    private static final List<Pair<Class<? extends LogicalScanOperator>, AppliedConjunctResolver>> METADATA_RESOLVERS =
            List.of(Pair.create(LogicalIcebergScanOperator.class, new IcebergAppliedConjunctResolver()),
                    Pair.create(LogicalDeltaLakeScanOperator.class, new DeltaLakeAppliedConjunctResolver()),
                    Pair.create(LogicalHiveScanOperator.class, new HmsAppliedConjunctResolver()),
                    Pair.create(LogicalHudiScanOperator.class, new HmsAppliedConjunctResolver()),
                    Pair.create(LogicalPaimonScanOperator.class, new PaimonAppliedConjunctResolver()));

    private ScanAppliedConjuncts() {
    }

    /**
     * @return the conjuncts of {@code predicate} whose selectivity the row count of {@code scanStatistics} already
     *         includes; empty when none, or when {@code operator} is not a scan
     */
    public static List<ScalarOperator> resolve(Operator operator, ScalarOperator predicate, Statistics scanStatistics,
                                               SessionVariable sessionVariable) {
        if (predicate == null || !(operator instanceof LogicalScanOperator scan)) {
            return List.of();
        }
        List<ScalarOperator> conjuncts = Utils.extractConjuncts(predicate);
        // Per-partition ANALYZE rows report the conjuncts they were filtered with, on the partition columns whose rows
        // they used; a conjunct on another partition column stays in the estimate.
        if (scanStatistics != null && scanStatistics.getStatsSource() == Statistics.StatsSource.ANALYZE_PARTITIONS) {
            List<ScalarOperator> applied = scanStatistics.getAppliedConjuncts();
            return applied == null ? List.of() : conjuncts.stream().filter(applied::contains).toList();
        }
        // A source that reports the conjuncts its row count includes is taken at its word (within the prunable
        // partition conjuncts); the format's resolver only stands in for sources that do not report them.
        Predicate<ScalarOperator> applied = scanStatistics != null && scanStatistics.getAppliedConjuncts() != null
                ? scanStatistics.getAppliedConjuncts()::contains
                : resolvePrunedPartitionConjuncts(scan, scanStatistics, sessionVariable);
        if (applied == null) {
            return List.of();
        }
        Set<String> partitionColumns = partitionColumnNames(scan);
        return conjuncts.stream()
                .filter(conjunct -> ListPartitionPruner.canPruneWithConjunct(conjunct)
                        && isPartitionColumn(conjunct.getChild(0), partitionColumns)
                        && applied.test(conjunct))
                .toList();
    }

    private static Predicate<ScalarOperator> resolvePrunedPartitionConjuncts(LogicalScanOperator scan,
                                                                             Statistics scanStatistics,
                                                                             SessionVariable sessionVariable) {
        if (scan instanceof LogicalOlapScanOperator olapScan) {
            // A list partition holds one value per partition (a range partition does not), so only the partition
            // conjuncts of a list partitioned table are fully reflected in the selected partitions' row count.
            return ((OlapTable) olapScan.getTable()).getPartitionInfo().isListPartition() ? conjunct -> true : null;
        }
        if (scanStatistics == null || scanStatistics.getStatsSource() != Statistics.StatsSource.TABLE_METADATA) {
            return null;
        }
        for (Pair<Class<? extends LogicalScanOperator>, AppliedConjunctResolver> entry : METADATA_RESOLVERS) {
            if (entry.first.isInstance(scan)) {
                return entry.second.resolve(scan, scanStatistics, sessionVariable);
            }
        }
        return null;
    }

    private static Set<String> partitionColumnNames(LogicalScanOperator scan) {
        Set<String> names = new HashSet<>();
        scan.getTable().getPartitionColumnNames().forEach(name -> names.add(StringUtils.lowerCase(name)));
        ListPartitionPruner.deduceGenerateColumns(scan).forEach(name -> names.add(StringUtils.lowerCase(name)));
        return names;
    }

    private static boolean isPartitionColumn(ScalarOperator operand, Set<String> partitionColumns) {
        if (operand.isColumnRef()) {
            return partitionColumns.contains(StringUtils.lowerCase(((ColumnRefOperator) operand).getName()));
        } else if (operand instanceof CastOperator && operand.getChild(0).isColumnRef()) {
            return partitionColumns.contains(StringUtils.lowerCase(((ColumnRefOperator) operand.getChild(0)).getName()));
        }
        return false;
    }
}
