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
import com.starrocks.sql.optimizer.operator.physical.PhysicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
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
 *       conjuncts those rows were filtered with ({@link AnalyzedPartitionAppliedConjunctResolver});</li>
 *   <li>statistics that report their applied conjuncts ({@link Statistics#getAppliedConjuncts()}): those, including
 *       the ones the row count includes as an estimate ({@link Statistics#getEstimatedConjuncts()}), whose
 *       selectivity is in the row count all the same. A source reports only a conjunct it counted with whole: one it
 *       used only in part (an OR missing a branch, an AND missing a side) or only to skip files by their min/max is
 *       not in its row count. The metadata statistics of a Hive or Hudi scan report through {@link #prunedPartitions},
 *       and count every partition when the partitions the scan keeps are not exactly those of what they accept;</li>
 *   <li>an OLAP list-partitioned table: the row count is the sum of the selected partitions, so every prunable
 *       partition conjunct;</li>
 *   <li>anything else (ANALYZE whole-table or default statistics, a source that does not report, a physical OLAP
 *       scan): none.</li>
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
        if (predicate == null
                || !(operator instanceof LogicalScanOperator || operator instanceof PhysicalScanOperator)) {
            return List.of();
        }
        List<ScalarOperator> conjuncts = Utils.extractConjuncts(predicate);
        // A source that reports the conjuncts its row count includes is taken at its word, for a logical and a
        // physical scan alike: the report comes with the row count, whichever scan it was computed for. Per-partition
        // ANALYZE rows report the conjuncts they were filtered with, on the partition columns whose rows they used; a
        // conjunct on another partition column stays in the estimate.
        if (scanStatistics != null && scanStatistics.hasReportedAppliedConjuncts()) {
            List<ScalarOperator> applied = scanStatistics.getAppliedConjuncts();
            return conjuncts.stream().filter(applied::contains).toList();
        }
        if (scanStatistics != null && scanStatistics.getStatsSource() == Statistics.StatsSource.ANALYZE_PARTITIONS) {
            // The per-partition ANALYZE rows of this branch do not report their applied conjuncts.
            if (!(operator instanceof LogicalScanOperator scan)) {
                return List.of();
            }
            Predicate<ScalarOperator> applied = ANALYZED_PARTITIONS.resolve(scan, scanStatistics, sessionVariable);
            return applied == null ? List.of() : conjuncts.stream().filter(applied).toList();
        }
        // A list partition holds one value per partition (a range partition does not), so only the partition
        // conjuncts of a list partitioned table are fully reflected in the selected partitions' row count.
        if (operator instanceof LogicalOlapScanOperator olapScan
                && ((OlapTable) olapScan.getTable()).getPartitionInfo().isListPartition()) {
            Set<String> partitionColumns = partitionColumnNames(olapScan);
            return conjuncts.stream()
                    .filter(conjunct -> ListPartitionPruner.canPruneWithConjunct(conjunct)
                            && (isPartitionColumn(conjunct.getChild(0), partitionColumns)
                            || isCompoundOnPartitionColumns(conjunct, olapScan.getTable().getPartitionColumnNames())))
                    .toList();
        }
        return List.of();
    }

    // An AND / OR of prunable comparisons of the partition columns themselves (p < 2 OR p > 8), which the list pruner
    // evaluates exactly. Not of a column a generated partition column derives from: a compound deduces nothing there.
    private static boolean isCompoundOnPartitionColumns(ScalarOperator conjunct, List<String> partitionColumns) {
        if (!(conjunct instanceof CompoundPredicateOperator compound) || compound.isNot()) {
            return false;
        }
        return compound.getChildren().stream().allMatch(child -> child instanceof CompoundPredicateOperator
                ? isCompoundOnPartitionColumns(child, partitionColumns)
                : child.getChild(0) instanceof ColumnRefOperator column
                && partitionColumns.stream().anyMatch(column.getName()::equalsIgnoreCase));
    }

    /**
     * The conjuncts of {@code predicate} that the metadata statistics of a Hive or Hudi scan accept when they count the
     * rows of the partitions the scan keeps, or null when those partitions are not exactly the ones the accepted
     * conjuncts keep: the statistics must then count every partition and accept none.
     * <p>
     * The pruner evaluates the partition conjuncts on the partition values. A conjunct it applied exactly keeps exactly
     * the partitions whose rows satisfy it, so it is accepted:
     * <ul>
     *   <li>a conjunct the pruner evaluated without leaving any part of it undecided (not in noEvalPartitionConjuncts,
     *       nor an inexact one, see below): a comparison, IN, IS NULL on a partition column, or an AND / OR of them;</li>
     *   <li>a partition expression conjunct the pruner applied exactly (fullyAppliedPartitionConjuncts, e.g.
     *       {@code p * 2 IN (2, 4)}): the backend still evaluates it, but the kept partitions hold exactly its rows;
     *       </li>
     *   <li>a function conjunct whose preimage the pruner applied exactly ({@link #appliedThroughPreimage});</li>
     *   <li>the function conjuncts a preimage comes from together ({@code year(p) = 2024 AND month(p) = 3}), as a
     *       group, when the pruner applied every piece of that preimage exactly.</li>
     * </ul>
     * The kept partitions are those of the accepted conjuncts only when no other conjunct narrowed them: every
     * conjunct the pruner applied exactly must be accepted (a piece of a preimage whose other piece it could not
     * evaluate, or a conjunct the pruner deduced, is not), and one it applied only in part
     * (inexactPruningPartitionConjuncts, e.g. an OR with a branch it could not evaluate) or a range the optimizer
     * derived only to prune (never accepted, as it is not in the statistics predicate) must have removed no partition
     * the exact ones keep (partitionsKeptByExactConjuncts). Empty when the scan was not partition-pruned: the statistics then
     * count every partition.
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
        List<ScalarOperator> inexact = predicates.getInexactPruningPartitionConjuncts();
        Predicate<ScalarOperator> applied = conjunct -> partitionConjuncts.contains(conjunct)
                && !inexact.contains(conjunct)
                && (!noEvalConjuncts.contains(conjunct) || fullyApplied.contains(conjunct));
        // a range derived only to prune is not in the statistics predicate (ScanStatisticsPredicates#estimated)
        List<ScalarOperator> conjuncts = Utils.extractConjuncts(predicate).stream()
                .filter(conjunct -> !conjunct.isFromPredicateRangeDerive())
                .toList();
        Set<ScalarOperator> acceptedSet = new HashSet<>();
        Set<ScalarOperator> covered = new HashSet<>();
        for (ScalarOperator conjunct : conjuncts) {
            if (applied.test(conjunct) || appliedThroughPreimage(scan, conjunct, applied)) {
                acceptedSet.add(conjunct);
                covered.add(conjunct);
                covered.addAll(preimagePieces(scan, conjunct));
            }
        }
        // The conjuncts a preimage comes from together (year(p) = 2024 and month(p) = 3 give the March range) are
        // accepted as a group when the pruner applied every piece of it exactly: the kept partitions are those of their
        // conjunction. Accepting one of them alone would count the March partitions for year(p) = 2024.
        for (ExternalScanPredicates.JointPreimage joint : jointPreimagePieces(scan, conjuncts)) {
            if (conjuncts.containsAll(joint.inputs()) && joint.pieces().stream().allMatch(applied)) {
                for (ScalarOperator input : joint.inputs()) {
                    acceptedSet.add(input);
                    covered.add(input);
                    covered.addAll(preimagePieces(scan, input));
                }
                covered.addAll(joint.pieces());
            }
        }
        List<ScalarOperator> accepted = conjuncts.stream().filter(acceptedSet::contains).toList();
        // An exact conjunct must be accepted (or a piece of an accepted one's preimage). Another conjunct (an inexact
        // one, or a range derived only to prune) blocks the kept partitions only if it removed some the exact ones keep.
        boolean keptByExact = predicates.isPartitionsKeptByExactConjuncts();
        boolean keptByAcceptedOnly = partitionConjuncts.stream().allMatch(conjunct -> {
            if (covered.contains(conjunct)) {
                // accepted, or a piece of an accepted preimage: the kept partitions are within it
                return true;
            }
            if (applied.test(conjunct) && !conjunct.isFromPredicateRangeDerive()) {
                return false;
            }
            return keptByExact || (!inexact.contains(conjunct) && !applied.test(conjunct));
        });
        return keptByAcceptedOnly ? accepted : null;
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
        Set<ColumnRefOperator> partitionColumns = partitionColumnRefs(scan);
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

    // The partition-pruning preimages of a Hive or Hudi scan that come from several of `conjuncts` together, with the
    // conjuncts they come from, as the pruner classified them with the scan's conjuncts; only those on partition
    // columns, which prune partitions.
    static List<ExternalScanPredicates.JointPreimage> jointPreimagePieces(Operator operator,
                                                                          List<ScalarOperator> conjuncts) {
        if (!hasPreimagePieces(operator)) {
            return List.of();
        }
        LogicalScanOperator scan = (LogicalScanOperator) operator;
        Set<ColumnRefOperator> partitionColumns = partitionColumnRefs(scan);
        if (partitionColumns.isEmpty()) {
            return List.of();
        }
        return ExternalScanPredicates.jointForPartitionPruning(ExternalScanPredicates.Connector.HIVE, conjuncts,
                        ExternalScanPredicates.scanTemporalColumns(scan.getColRefToColumnMetaMap()), partitionColumns)
                .stream()
                .filter(joint -> joint.pieces().stream()
                        .allMatch(piece -> partitionColumns.containsAll(Utils.extractColumnRef(piece))))
                .toList();
    }

    private static Set<ColumnRefOperator> partitionColumnRefs(LogicalScanOperator scan) {
        Set<ColumnRefOperator> partitionColumns = new HashSet<>();
        for (Column column : scan.getTable().getPartitionColumns()) {
            ColumnRefOperator ref = scan.getColumnReference(column);
            if (ref != null) {
                partitionColumns.add(ref);
            }
        }
        return partitionColumns;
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
