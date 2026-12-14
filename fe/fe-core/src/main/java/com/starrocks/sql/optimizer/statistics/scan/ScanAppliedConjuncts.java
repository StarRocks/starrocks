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
import com.starrocks.connector.statistics.AnalyzedPartitionAppliedConjunctResolver;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.ScanOperatorPredicates;
import com.starrocks.sql.optimizer.operator.logical.LogicalHiveScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalHudiScanOperator;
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
 * applied twice. The source that counted the rows says which ones it counted with; nothing here derives that from
 * the predicate afterwards, as the derivation could not follow the source's own counting rules:
 * <ul>
 *   <li>statistics from per-partition ANALYZE rows ({@link Statistics.StatsSource#ANALYZE_PARTITIONS}): the
<<<<<<< HEAD
 *       conjuncts those rows were filtered with;</li>
=======
 *       conjuncts those rows were filtered with, as they report them ({@link Statistics#getAppliedConjuncts()});</li>
 *   <li>statistics that report their applied conjuncts ({@link Statistics#getAppliedConjuncts()}): those, including
 *       the ones the row count includes as an estimate ({@link Statistics#getEstimatedConjuncts()}), whose
 *       selectivity is in the row count all the same. A source reports only a conjunct it counted with whole: one it
 *       used only in part (an OR missing a branch, an AND missing a side) or only to skip files by their min/max is
 *       not in its row count. The metadata statistics of a Hive or Hudi scan report through {@link #prunedPartitions};
 *       </li>
>>>>>>> f18c631 ([BugFix] Report the conjuncts an external row count includes from the counter, and estimate function predicates by their preimages (#86937))
 *   <li>an OLAP list-partitioned table: the row count is the sum of the selected partitions, so every prunable
 *       partition conjunct;</li>
 *   <li>anything else (ANALYZE whole-table or default statistics, a source that does not report): none.</li>
 * </ul>
 */
public final class ScanAppliedConjuncts {
    private static final AppliedConjunctResolver ANALYZED_PARTITIONS = new AnalyzedPartitionAppliedConjunctResolver();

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
<<<<<<< HEAD
        if (scanStatistics != null && scanStatistics.getStatsSource() == Statistics.StatsSource.ANALYZE_PARTITIONS) {
            Predicate<ScalarOperator> applied = ANALYZED_PARTITIONS.resolve(scan, scanStatistics, sessionVariable);
            return applied == null ? List.of() : conjuncts.stream().filter(applied).toList();
=======
        // A source that reports the conjuncts its row count includes is taken at its word. Per-partition ANALYZE rows
        // report the conjuncts they were filtered with, on the partition columns whose rows they used; a conjunct on
        // another partition column stays in the estimate.
        if (scanStatistics != null && scanStatistics.hasReportedAppliedConjuncts()) {
            List<ScalarOperator> applied = scanStatistics.getAppliedConjuncts();
            return conjuncts.stream().filter(applied::contains).toList();
>>>>>>> f18c631 ([BugFix] Report the conjuncts an external row count includes from the counter, and estimate function predicates by their preimages (#86937))
        }
        if (scanStatistics != null && scanStatistics.getStatsSource() == Statistics.StatsSource.ANALYZE_PARTITIONS) {
            return List.of();
        }
        // A list partition holds one value per partition (a range partition does not), so only the partition
        // conjuncts of a list partitioned table are fully reflected in the selected partitions' row count.
        if (scan instanceof LogicalOlapScanOperator olapScan
                && ((OlapTable) olapScan.getTable()).getPartitionInfo().isListPartition()) {
            Set<String> partitionColumns = partitionColumnNames(scan);
            return conjuncts.stream()
                    .filter(conjunct -> ListPartitionPruner.canPruneWithConjunct(conjunct)
                            && isPartitionColumn(conjunct.getChild(0), partitionColumns))
                    .toList();
        }
        return List.of();
    }

    /**
     * The conjuncts of {@code predicate} that the metadata statistics of a Hive or Hudi scan include: those statistics
     * count the rows of the partitions the scan keeps, when they are given those partitions' keys. A partition
     * conjunct the pruner evaluated on the partition values is then in the row count:
     * <ul>
     *   <li>a column-op-constant comparison on a partition column, unless the pruner could not evaluate it
     *       (noEvalPartitionConjuncts);</li>
     *   <li>a partition expression conjunct the pruner applied exactly (fullyAppliedPartitionConjuncts, e.g.
     *       {@code p * 2 IN (2, 4)}): the backend still evaluates it, but the kept partitions hold exactly its rows;
     *       </li>
     *   <li>a function conjunct whose preimage the pruner applied exactly ({@link #appliedThroughPreimage}).</li>
     * </ul>
     * Empty when the scan was not partition-pruned: the statistics then count every partition.
     */
    public static List<ScalarOperator> prunedPartitions(LogicalScanOperator scan, ScalarOperator predicate) {
        if (predicate == null || !hasPreimagePieces(scan)) {
            return List.of();
        }
        ScanOperatorPredicates predicates;
        try {
            predicates = scan.getScanOperatorPredicates();
        } catch (AnalysisException e) {
            return List.of();
        }
        if (predicates == null || !predicates.hasPrunedPartition()) {
            return List.of();
        }
        List<ScalarOperator> partitionConjuncts = predicates.getPartitionConjuncts();
        List<ScalarOperator> noEvalConjuncts = predicates.getNoEvalPartitionConjuncts();
        List<ScalarOperator> fullyApplied = predicates.getFullyAppliedPartitionConjuncts();
        Predicate<ScalarOperator> applied = conjunct -> partitionConjuncts.contains(conjunct)
                && (!noEvalConjuncts.contains(conjunct) || fullyApplied.contains(conjunct));
        Set<String> partitionColumns = partitionColumnNames(scan);
        return Utils.extractConjuncts(predicate).stream()
                .filter(conjunct -> (fullyApplied.contains(conjunct)
                        || ListPartitionPruner.canPruneWithConjunct(conjunct)
                        && isPartitionColumn(conjunct.getChild(0), partitionColumns))
                        && applied.test(conjunct)
                        || appliedThroughPreimage(scan, conjunct, applied))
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
        return operator instanceof LogicalHiveScanOperator || operator instanceof LogicalHudiScanOperator;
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
