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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.AnalysisException;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.ScanOperatorPredicates;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates;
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
 *       prunable partition conjuncts that the scan's {@link LogicalScanOperator#appliedConjunctResolver()} accepts:
 *       the table format's own resolver, the generic {@link PrunedPartitionConjunctResolver}, or none. A partition
 *       expression conjunct the scan's pruner applied exactly
 *       ({@link com.starrocks.sql.optimizer.operator.ScanOperatorPredicates#getFullyAppliedPartitionConjuncts()})
 *       counts as prunable although it is not a column-op-constant comparison, and so does a function conjunct of a
 *       Hive or Hudi scan whose preimage the pruner applied exactly ({@link #preimagePieces});</li>
 *   <li>anything else (ANALYZE whole-table or default statistics): none.</li>
 * </ul>
 */
public final class ScanAppliedConjuncts {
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
        Predicate<ScalarOperator> applied = scanStatistics != null && scanStatistics.hasReportedAppliedConjuncts()
                ? scanStatistics.getAppliedConjuncts()::contains
                : resolvePrunedPartitionConjuncts(scan, scanStatistics, sessionVariable);
        if (applied == null) {
            return List.of();
        }
        Set<String> partitionColumns = partitionColumnNames(scan);
        List<ScalarOperator> fullyApplied = fullyAppliedPartitionConjuncts(scan);
        boolean preimages = scanStatistics != null && !scanStatistics.hasReportedAppliedConjuncts()
                && scan.appliedConjunctResolver() == PrunedPartitionConjunctResolver.INSTANCE;
        return conjuncts.stream()
                .filter(conjunct -> (fullyApplied.contains(conjunct)
                        || ListPartitionPruner.canPruneWithConjunct(conjunct)
                        && isPartitionColumn(conjunct.getChild(0), partitionColumns))
                        && applied.test(conjunct)
                        || preimages && appliedThroughPreimage(scan, conjunct, applied))
                .toList();
    }

    // A function conjunct of a Hive or Hudi scan (e.g. date_trunc('month', p) IN (...)) whose preimage the pruner
    // classified with the scan's conjuncts (see OptExternalPartitionPruner#conjunctsToClassify) and evaluated exactly on
    // the partition values: the row count of the kept partitions already includes its preimage, and so the conjunct up
    // to the slack of a preimage that is a superset of it (which only overestimates). Every piece of the preimage must
    // be applied: an IN list's OR of ranges goes through here, as it is not in the column-op-constant shape above.
    private static boolean appliedThroughPreimage(LogicalScanOperator scan, ScalarOperator conjunct,
                                                  Predicate<ScalarOperator> applied) {
        List<ScalarOperator> pieces = preimagePieces(scan, conjunct);
        return !pieces.isEmpty() && pieces.stream().allMatch(applied);
    }

    /**
     * The partition-pruning preimage of {@code conjunct} split into conjuncts, as the pruner of a Hive or Hudi scan
     * classified them: {@code year(p) = 2024} gives {@code p >= 2024-01-01} and {@code p < 2025-01-01}, an IN list the
     * OR of its ranges. Empty for another scan, with function pruning off, or when the conjunct has no preimage on the
     * scan's partition columns.
     */
    public static List<ScalarOperator> preimagePieces(Operator operator, ScalarOperator conjunct) {
        if (!hasPreimagePieces(operator)) {
            return List.of();
        }
        LogicalScanOperator scan = (LogicalScanOperator) operator;
        Set<ColumnRefOperator> partitionColumns = new HashSet<>();
        for (Column column : scan.getTable().getPartitionColumns()) {
            ColumnRefOperator ref = scan.getColumnReference(column);
            if (ref != null) {
                partitionColumns.add(ref);
            }
        }
        if (partitionColumns.isEmpty()) {
            return List.of();
        }
        List<ScalarOperator> pieces = ExternalScanPredicates.forPartitionPruning(ExternalScanPredicates.Connector.HIVE,
                List.of(conjunct), ExternalScanPredicates.scanTemporalColumns(scan.getColRefToColumnMetaMap()),
                partitionColumns);
        // only preimages on partition columns prune partitions; one on a data column leaves the conjunct estimated
        return pieces.stream().allMatch(piece -> partitionColumns.containsAll(Utils.extractColumnRef(piece)))
                ? pieces : List.of();
    }

    // Whether operator is a scan whose conjuncts may be applied through their preimages: a Hive or Hudi logical scan.
    static boolean hasPreimagePieces(Operator operator) {
        return operator instanceof LogicalScanOperator scan
                && scan.appliedConjunctResolver() == PrunedPartitionConjunctResolver.INSTANCE;
    }

    // The partition expression conjuncts (e.g. p * 2 IN (2, 4)) the scan's pruner applied exactly; they are not in the
    // column-op-constant shape the check above accepts, but the kept partitions hold exactly their rows all the same.
    static List<ScalarOperator> fullyAppliedPartitionConjuncts(Operator operator) {
        if (!(operator instanceof LogicalScanOperator scan) || scan instanceof LogicalOlapScanOperator) {
            return List.of();
        }
        return fullyAppliedPartitionConjuncts(scan);
    }

    private static List<ScalarOperator> fullyAppliedPartitionConjuncts(LogicalScanOperator scan) {
        if (scan instanceof LogicalOlapScanOperator) {
            return List.of();
        }
        try {
            ScanOperatorPredicates predicates = scan.getScanOperatorPredicates();
            return predicates == null ? List.of() : predicates.getFullyAppliedPartitionConjuncts();
        } catch (AnalysisException e) {
            return List.of();
        }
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
        AppliedConjunctResolver resolver = scan.appliedConjunctResolver();
        return resolver == null ? null : resolver.resolve(scan, scanStatistics, sessionVariable);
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
